"""
CDC API — sources (pipelines) router.

Each source = one row in cdc_app.pipeline (unique on tenant+connection).
Corresponds to screens 1 (home) and 2 (source detail) in the design guide.

Endpoints:
  GET  /api/cdc/sources               — list sources (screen 1)
  POST /api/cdc/sources               — create source (+ Add source)
  GET  /api/cdc/sources/{id}          — source detail (screen 2)
  PUT  /api/cdc/sources/{id}          — update source
  DELETE /api/cdc/sources/{id}        — delete source
  GET  /api/cdc/sources/summary       — 4 KPI cards for screen 1
  GET  /api/cdc/sources/search        — search sources / databases / collections
"""
from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Alert, Metric, Pipeline, PipelineTable, Run, SourceDatabase

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/sources", tags=["sources"])


class SourceIn(BaseModel):
    name:          str
    connection_id: int
    source_type:   str   # mongodb | postgresql | oracle
    tenant_id:     int = 1


class SourceOut(BaseModel):
    id:            int
    name:          str
    connection_id: int
    source_type:   str
    status:        str
    flink_job_id:  Optional[str]
    error_msg:     Optional[str]

    class Config:
        from_attributes = True


@router.get("/summary")
async def summary(session: AsyncSession = Depends(get_session)):
    """4 KPI cards for the sources home screen."""
    # Needs-you alert count
    alert_count = (await session.execute(
        select(func.count()).select_from(Alert).where(Alert.status == "open")
    )).scalar_one_or_none() or 0

    # Worst lag (ms → formatted)
    worst_lag = (await session.execute(
        select(func.max(Metric.lag_ms))
    )).scalar_one_or_none() or 0
    lag_s = worst_lag / 1000.0 if worst_lag else 0

    # Changes today
    changes_today = (await session.execute(
        select(func.sum(Metric.changes_today))
    )).scalar_one_or_none() or 0

    # Minimum oplog window (hours)
    min_oplog = (await session.execute(
        select(func.min(Metric.oplog_hours))
    )).scalar_one_or_none()

    return {
        "alerts":        int(alert_count),
        "worst_lag_s":   round(lag_s, 1),
        "changes_today": int(changes_today),
        "min_oplog_h":   round(min_oplog, 1) if min_oplog else None,
    }


@router.get("/search")
async def search(
    q: str = Query(""),
    session: AsyncSession = Depends(get_session),
):
    """Search sources, databases and collections by name (ILIKE)."""
    term = f"%{q.strip().lower()}%"
    # Sources
    src_rows = (await session.execute(
        select(Pipeline).where(func.lower(Pipeline.name).like(term)).limit(20)
    )).scalars().all()
    # Databases
    db_rows = (await session.execute(
        select(SourceDatabase).where(func.lower(SourceDatabase.db_name).like(term)).limit(20)
    )).scalars().all()
    # Collections
    col_rows = (await session.execute(
        select(PipelineTable).where(func.lower(PipelineTable.collection_name).like(term)).limit(20)
    )).scalars().all()

    return {
        "sources":     [{"id": r.id, "name": r.name, "type": "source"} for r in src_rows],
        "databases":   [{"id": r.id, "name": r.db_name, "pipeline_id": r.pipeline_id, "type": "database"} for r in db_rows],
        "collections": [{"id": r.id, "name": r.collection_name, "pipeline_id": r.pipeline_id, "type": "collection"} for r in col_rows],
    }


@router.get("", response_model=list[SourceOut])
async def list_sources(
    status: Optional[str] = None,
    page: int = 1,
    session: AsyncSession = Depends(get_session),
):
    q = select(Pipeline).where(Pipeline.status != "deleted")
    if status:
        q = q.where(Pipeline.status == status)
    q = q.offset((page - 1) * 50).limit(50)
    rows = (await session.execute(q)).scalars().all()
    return rows


@router.post("", response_model=SourceOut, status_code=201)
async def create_source(body: SourceIn, session: AsyncSession = Depends(get_session)):
    # Enforce unique (tenant, connection)
    existing = (await session.execute(
        select(Pipeline).where(
            Pipeline.tenant_id == body.tenant_id,
            Pipeline.connection_id == body.connection_id,
            Pipeline.status != "deleted",
        )
    )).scalar_one_or_none()
    if existing:
        raise HTTPException(409, f"A source for this connection already exists: {existing.name}")

    pipeline = Pipeline(**body.model_dump())
    session.add(pipeline)
    await session.commit()
    await session.refresh(pipeline)
    return pipeline


@router.get("/{source_id}", response_model=SourceOut)
async def get_source(source_id: int, session: AsyncSession = Depends(get_session)):
    p = await session.get(Pipeline, source_id)
    if not p or p.status == "deleted":
        raise HTTPException(404, "Source not found")
    return p


@router.put("/{source_id}", response_model=SourceOut)
async def update_source(
    source_id: int,
    body: SourceIn,
    session: AsyncSession = Depends(get_session),
):
    p = await session.get(Pipeline, source_id)
    if not p:
        raise HTTPException(404, "Source not found")
    for k, v in body.model_dump(exclude_unset=True).items():
        setattr(p, k, v)
    await session.commit()
    await session.refresh(p)
    return p


@router.delete("/{source_id}", status_code=204)
async def delete_source(source_id: int, session: AsyncSession = Depends(get_session)):
    p = await session.get(Pipeline, source_id)
    if not p:
        raise HTTPException(404, "Source not found")
    p.status = "deleted"
    await session.commit()


@router.get("/{source_id}/databases")
async def source_databases(source_id: int, session: AsyncSession = Depends(get_session)):
    rows = (await session.execute(
        select(SourceDatabase).where(SourceDatabase.pipeline_id == source_id)
    )).scalars().all()
    return [{"id": r.id, "db_name": r.db_name, "doris_db": r.doris_db} for r in rows]


@router.get("/{source_id}/activity")
async def source_activity(source_id: int, session: AsyncSession = Depends(get_session)):
    from app.models import Event
    rows = (await session.execute(
        select(Event)
        .where(Event.pipeline_id == source_id)
        .order_by(Event.created_at.desc())
        .limit(100)
    )).scalars().all()
    return [{"kind": r.kind, "actor": r.actor, "description": r.description,
             "created_at": r.created_at.isoformat()} for r in rows]


@router.get("/{source_id}/runs")
async def source_runs(source_id: int, session: AsyncSession = Depends(get_session)):
    rows = (await session.execute(
        select(Run)
        .where(Run.pipeline_id == source_id)
        .order_by(Run.started_at.desc())
        .limit(50)
    )).scalars().all()
    return [{"id": r.id, "status": r.status, "flink_job_id": r.flink_job_id,
             "start_mode": r.start_mode, "error_msg": r.error_msg,
             "started_at": r.started_at.isoformat()} for r in rows]
