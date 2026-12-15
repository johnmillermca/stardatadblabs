"""
CDC API — metrics router.

The monitor writes to cdc_app.metric every 30 s.
This router exposes the cached values so the console never hits Flink, MongoDB or Doris on page load.

Endpoints:
  GET /api/cdc/metrics                   — latest metric per source
  GET /api/cdc/metrics/dashboard         — 4 KPI dashboard cards (alerts, worst lag, changes today, source logs)
  GET /api/cdc/metrics/{source_id}       — latest metric for one source
  GET /api/cdc/metrics/{source_id}/lag-history  — lag last 24 h (1 point per hour)
  GET /api/cdc/metrics/{source_id}/changes-history — changes/s last 24 h
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Optional

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Alert, Metric, Pipeline, PipelineLog

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/metrics", tags=["metrics"])


@router.get("/dashboard")
async def dashboard_kpis(session: AsyncSession = Depends(get_session)):
    """
    4 KPI cards for the sources home screen:
      - alerts:        open alert count
      - worst_lag_s:   highest current lag across all running sources (seconds)
      - changes_today: total rows applied to Doris today across all sources
      - source_logs:   recent log activity summary (last capture/routing/apply message)

    This is the data for the top-row metric cards shown in the screenshot.
    """
    # Open alert count
    alert_count = (await session.execute(
        select(func.count()).select_from(Alert).where(Alert.status == "open")
    )).scalar_one_or_none() or 0

    # Latest metric per pipeline → worst lag
    subq = (
        select(func.max(Metric.id).label("max_id"))
        .group_by(Metric.pipeline_id)
        .subquery()
    )
    latest_metrics = (await session.execute(
        select(Metric).join(subq, Metric.id == subq.c.max_id)
    )).scalars().all()

    running_lags = [m.lag_ms for m in latest_metrics if m.lag_ms is not None and m.collection_state == "RUNNING"]
    worst_lag_ms = max(running_lags) if running_lags else None
    worst_lag_s  = round(worst_lag_ms / 1000.0, 1) if worst_lag_ms else None
    running_sources = len([m for m in latest_metrics if m.collection_state == "RUNNING"])

    # Changes today (sum of changes_today across all sources today)
    today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    changes_today_rows = (await session.execute(
        select(func.sum(Metric.changes_today))
        .where(Metric.recorded_at >= today_start)
    )).scalar_one_or_none() or 0

    # Source log summary — last log entry per active source
    total_sources = (await session.execute(
        select(func.count()).select_from(Pipeline).where(
            Pipeline.status.not_in(["deleted", "draft"])
        )
    )).scalar_one_or_none() or 0

    # Latest capture log message across all pipelines (for "Source logs" card)
    latest_log = (await session.execute(
        select(PipelineLog)
        .where(PipelineLog.phase == "capture")
        .order_by(PipelineLog.created_at.desc())
        .limit(1)
    )).scalar_one_or_none()

    source_log_summary = None
    if latest_log:
        source_log_summary = {
            "pipeline_id": latest_log.pipeline_id,
            "message": latest_log.message[:120],
            "level": latest_log.level,
            "phase": latest_log.phase,
            "created_at": latest_log.created_at.isoformat(),
        }

    return {
        "alerts":           int(alert_count),
        "worst_lag_s":      worst_lag_s,
        "worst_lag_ms":     worst_lag_ms,
        "running_sources":  running_sources,
        "changes_today":    int(changes_today_rows),
        "total_sources":    int(total_sources),
        "source_log_latest": source_log_summary,
        "as_of":            datetime.utcnow().isoformat(),
    }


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
    trunc_expr = func.date_trunc("hour", Metric.recorded_at)
    rows = (await session.execute(
        select(
            trunc_expr.label("hour"),
            func.max(Metric.lag_ms).label("max_lag_ms"),
        )
        .where(Metric.pipeline_id == source_id, Metric.recorded_at >= since)
        .group_by(trunc_expr)
        .order_by(trunc_expr)
    )).all()
    return [{"hour": r.hour.isoformat(), "max_lag_ms": r.max_lag_ms} for r in rows]


@router.get("/{source_id}/changes-history")
async def changes_history(source_id: int, session: AsyncSession = Depends(get_session)):
    """Changes per second over the last 24 h, 1 point per hour."""
    since = datetime.utcnow() - timedelta(hours=24)
    trunc_expr = func.date_trunc("hour", Metric.recorded_at)
    rows = (await session.execute(
        select(
            trunc_expr.label("hour"),
            func.avg(Metric.changes_per_sec).label("avg_changes_per_sec"),
            func.sum(Metric.changes_today).label("total_changes"),
        )
        .where(Metric.pipeline_id == source_id, Metric.recorded_at >= since)
        .group_by(trunc_expr)
        .order_by(trunc_expr)
    )).all()
    return [
        {
            "hour": r.hour.isoformat(),
            "avg_changes_per_sec": round(float(r.avg_changes_per_sec or 0), 2),
            "total_changes": int(r.total_changes or 0),
        }
        for r in rows
    ]


def _fmt(r: Metric) -> dict:
    return {
        "pipeline_id":      r.pipeline_id,
        "source_database":  r.source_database,
        "collection_name":  r.collection_name,
        "lag_ms":           r.lag_ms,
        "changes_per_sec":  r.changes_per_sec,
        "changes_today":    r.changes_today,
        "oplog_hours":      r.oplog_hours,
        "checkpoint_age_s": r.checkpoint_age_s,
        "collection_state": r.collection_state,
        "recorded_at":      r.recorded_at.isoformat(),
    }
