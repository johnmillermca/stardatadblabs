"""
CDC API — metrics router.

The monitor writes to cdc_app.metric every 30 s.
This router exposes the cached values so the console never hits Flink, MongoDB or Doris on page load.

Endpoints:
  GET /api/cdc/metrics              — latest metric per source
  GET /api/cdc/metrics/{source_id}  — latest metric for one source
  GET /api/cdc/metrics/{source_id}/lag-history  — lag last 24 h (1 point per hour)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Optional

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Metric

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/metrics", tags=["metrics"])


@router.get("")
async def all_metrics(session: AsyncSession = Depends(get_session)):
    # Latest metric row per pipeline
    subq = (
        select(func.max(Metric.id).label("max_id"))
        .group_by(Metric.pipeline_id)
        .subquery()
    )
    rows = (await session.execute(
        select(Metric).join(subq, Metric.id == subq.c.max_id)
    )).scalars().all()
    return [_fmt(r) for r in rows]


@router.get("/{source_id}")
async def source_metric(source_id: int, session: AsyncSession = Depends(get_session)):
    row = (await session.execute(
        select(Metric)
        .where(Metric.pipeline_id == source_id)
        .order_by(Metric.recorded_at.desc())
        .limit(1)
    )).scalar_one_or_none()
    if not row:
        return {"pipeline_id": source_id, "lag_ms": None, "changes_per_sec": None}
    return _fmt(row)


@router.get("/{source_id}/lag-history")
async def lag_history(source_id: int, session: AsyncSession = Depends(get_session)):
    since = datetime.utcnow() - timedelta(hours=24)
    rows = (await session.execute(
        select(
            func.date_trunc("hour", Metric.recorded_at).label("hour"),
            func.max(Metric.lag_ms).label("max_lag_ms"),
        )
        .where(Metric.pipeline_id == source_id, Metric.recorded_at >= since)
        .group_by(func.date_trunc("hour", Metric.recorded_at))
        .order_by(func.date_trunc("hour", Metric.recorded_at))
    )).all()
    return [{"hour": r.hour.isoformat(), "max_lag_ms": r.max_lag_ms} for r in rows]


def _fmt(r: Metric) -> dict:
    return {
        "pipeline_id":     r.pipeline_id,
        "source_database": r.source_database,
        "collection_name": r.collection_name,
        "lag_ms":          r.lag_ms,
        "changes_per_sec": r.changes_per_sec,
        "changes_today":   r.changes_today,
        "oplog_hours":     r.oplog_hours,
        "checkpoint_age_s": r.checkpoint_age_s,
        "collection_state": r.collection_state,
        "recorded_at":     r.recorded_at.isoformat(),
    }
