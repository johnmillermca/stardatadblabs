"""
CDC API — alerts router (screen 4).

Endpoints:
  GET  /api/cdc/alerts                — list open alerts for the user
  GET  /api/cdc/alerts/{id}           — alert detail
  POST /api/cdc/alerts/{id}/apply     — apply decision (mask/exclude/replicate)
  POST /api/cdc/alerts/{id}/snooze    — snooze 1 day
  POST /api/cdc/alerts/{id}/close     — close an alert
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Alert

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/alerts", tags=["alerts"])


class AlertApplyIn(BaseModel):
    decision:  str           # mask_hash | mask_last4 | mask_redact | exclude | replicate
    also_resync: bool = False


@router.get("")
async def list_alerts(
    pipeline_id: Optional[int] = None,
    kind: Optional[str] = None,
    status: str = "open",
    session: AsyncSession = Depends(get_session),
):
    q = select(Alert).where(Alert.status == status)
    if pipeline_id:
        q = q.where(Alert.pipeline_id == pipeline_id)
    if kind:
        q = q.where(Alert.kind == kind)
    q = q.order_by(Alert.due_at.asc().nullsfirst(), Alert.created_at.asc())
    rows = (await session.execute(q)).scalars().all()
    return [
        {
            "id":         r.id,
            "pipeline_id": r.pipeline_id,
            "kind":       r.kind,
            "title":      r.title,
            "body":       r.body,
            "object_key": r.object_key,
            "status":     r.status,
            "due_at":     r.due_at.isoformat() if r.due_at else None,
            "created_at": r.created_at.isoformat(),
        }
        for r in rows
    ]


@router.get("/counts")
async def alert_counts(
    pipeline_id: Optional[int] = None,
    session: AsyncSession = Depends(get_session),
):
    """Alert counts per kind — for the filter chips on screen 4."""
    q = select(Alert.kind, func.count().label("n")).where(Alert.status == "open")
    if pipeline_id:
        q = q.where(Alert.pipeline_id == pipeline_id)
    q = q.group_by(Alert.kind)
    rows = (await session.execute(q)).all()
    return {r.kind: r.n for r in rows}


@router.get("/{alert_id}")
async def get_alert(alert_id: int, session: AsyncSession = Depends(get_session)):
    a = await session.get(Alert, alert_id)
    if not a:
        raise HTTPException(404, "Alert not found")
    return {
        "id":         a.id,
        "pipeline_id": a.pipeline_id,
        "kind":       a.kind,
        "title":      a.title,
        "body":       a.body,
        "object_key": a.object_key,
        "status":     a.status,
        "due_at":     a.due_at.isoformat() if a.due_at else None,
        "created_at": a.created_at.isoformat(),
    }


@router.post("/{alert_id}/apply")
async def apply_alert(
    alert_id: int,
    body: AlertApplyIn,
    session: AsyncSession = Depends(get_session),
):
    """Apply decision for a new-field alert."""
    a = await session.get(Alert, alert_id)
    if not a:
        raise HTTPException(404, "Alert not found")
    if a.kind != "new_field":
        raise HTTPException(400, "apply is only for new_field alerts")

    # Close this alert
    a.status    = "closed"
    a.closed_at = datetime.utcnow()
    await session.commit()
    return {"ok": True, "decision": body.decision, "also_resync": body.also_resync}


@router.post("/{alert_id}/snooze")
async def snooze_alert(alert_id: int, session: AsyncSession = Depends(get_session)):
    a = await session.get(Alert, alert_id)
    if not a:
        raise HTTPException(404, "Alert not found")
    if a.due_at:
        a.due_at = a.due_at + timedelta(days=1)
    else:
        a.due_at = datetime.utcnow() + timedelta(days=1)
    await session.commit()
    return {"ok": True, "due_at": a.due_at.isoformat()}


@router.post("/{alert_id}/close")
async def close_alert(alert_id: int, session: AsyncSession = Depends(get_session)):
    a = await session.get(Alert, alert_id)
    if not a:
        raise HTTPException(404, "Alert not found")
    a.status    = "closed"
    a.closed_at = datetime.utcnow()
    await session.commit()
    return {"ok": True}
