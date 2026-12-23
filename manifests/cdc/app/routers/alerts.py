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
from app.models import Alert, Connection, FieldMap, Pipeline, PipelineTable
from app.process_engine import _write_log, reconfigure_table

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/alerts", tags=["alerts"])


class AlertApplyIn(BaseModel):
    decision:  str           # replicate (own column) | extra | json_column | mask_hash | mask_last4 | exclude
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
    """Apply the decision for a new-field alert: the column's rule is stored, and a running
    table is restarted so the rule takes effect (also_resync=true re-reads the table so the
    new column is also filled for rows that already exist)."""
    a = await session.get(Alert, alert_id)
    if not a:
        raise HTTPException(404, "Alert not found")
    if a.kind != "new_field":
        raise HTTPException(400, "apply is only for new_field alerts")
    rule = {"replicate": "column"}.get(body.decision, body.decision)
    if rule not in ("column", "extra", "json_column", "mask_hash", "mask_last4", "exclude"):
        raise HTTPException(422, "decision must be one of replicate, extra, json_column, "
                                 "mask_hash, mask_last4, exclude")
    # object_key = "<pipeline_id>:<source_database>.<collection>:<column>"
    try:
        pid, where, col = (a.object_key or "").split(":", 2)
        pid = int(pid)
    except ValueError:
        raise HTTPException(422, f"alert has no usable object_key: {a.object_key!r}")
    tbl = next((t for t in (await session.execute(
        select(PipelineTable).where(PipelineTable.pipeline_id == pid))).scalars().all()
        if f"{t.source_database}.{t.collection_name}" == where), None)
    if not tbl:
        raise HTTPException(404, f"table {where} is no longer part of the pipeline")
    fm = (await session.execute(select(FieldMap).where(
        FieldMap.pipeline_id == pid, FieldMap.source_database == tbl.source_database,
        FieldMap.collection_name == tbl.collection_name, FieldMap.field_name == col))).scalars().first()
    if fm:
        fm.lands_as = rule
    else:
        session.add(FieldMap(pipeline_id=pid, source_database=tbl.source_database,
                             collection_name=tbl.collection_name, field_name=col, lands_as=rule))
    a.status    = "closed"
    a.closed_at = datetime.utcnow()
    await session.commit()
    await _write_log(session, pid, "capture", "INFO",
        f"[NEW FIELD] {where}.{col}: decision '{body.decision}' → rule {rule}")
    p = await session.get(Pipeline, pid)
    conn = await session.get(Connection, p.connection_id)
    try:
        applied = await reconfigure_table(session, p, conn, tbl,
                                          start_mode="initial" if body.also_resync else None)
    except Exception as e:
        raise HTTPException(500, f"Decision saved, but applying it to the running table failed: {e}")
    return {"ok": True, "decision": body.decision, "rule": rule, "also_resync": body.also_resync,
            "applied": applied}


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
