"""
CDC API — Flink job control router (controller module).

Implements: start, pause (savepoint), resume, resync, status.

The controller now fully submits CDC jobs to Flink via the job_generator:
  • start  — builds Flink SQL, submits to Flink REST, records job_id
  • pause  — triggers Flink savepoint, records savepoint path
  • resume — submits from last savepoint
  • resync — cancels current job, resets incremental snapshot, re-submits

State machine (Pipeline.status):
  draft / approved → starting → snapshotting → running
                                             → paused
                                             → failed / error

Endpoints:
  POST /api/cdc/jobs/{source_id}/start    — start the CDC job
  POST /api/cdc/jobs/{source_id}/pause    — pause with savepoint
  POST /api/cdc/jobs/{source_id}/resume   — resume from last savepoint
  POST /api/cdc/jobs/{source_id}/resync   — resync one or all collections
  GET  /api/cdc/jobs/{source_id}/status   — live Flink job status
  GET  /api/cdc/jobs/{source_id}/sql      — preview generated Flink SQL
"""
from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import Optional

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Connection, Event, Pipeline, PipelineLog, PipelineTable, Run, Savepoint
from app.job_generator import (
    _get_settings,
    _write_log,
    build_job_sql,
    submit_flink_sql_job,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/jobs", tags=["jobs"])

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
SAVEPOINT_DIR = os.getenv("CDC_SAVEPOINT_DIR", "file:///opt/flink/savepoints")


async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


async def _flink_post(path: str, body: dict) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        r = await client.post(f"{FLINK_REST}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _load_pipeline_and_conn(
    source_id: int,
    session: AsyncSession,
) -> tuple[Pipeline, Connection, list[PipelineTable]]:
    """Load pipeline, its connection, and all active tables."""
    p = await session.get(Pipeline, source_id)
    if not p:
        raise HTTPException(404, "Source not found")
    conn = await session.get(Connection, p.connection_id)
    if not conn:
        raise HTTPException(422, f"Connection {p.connection_id} not found for pipeline {source_id}")
    tables = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.paused == False,
        )
    )).scalars().all()
    return p, conn, list(tables)


class StartIn(BaseModel):
    start_mode:     str = "continue"      # continue | initial | timestamp
    from_savepoint: Optional[str] = None
    settings_json:  Optional[str] = None


class ResyncIn(BaseModel):
    collections: list[str] = []         # empty = all
    truncate_first: bool = False


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}/status
# ─────────────────────────────────────────────────────────────────────────────

def _primary_job_id(raw: Optional[str]) -> Optional[str]:
    """Extract the primary (capture) job ID from the composite flink_job_id field."""
    if not raw or raw in ("pending", "unreachable", "unknown", "error"):
        return None
    if ":" in raw:
        # "capture:abc123,apply:def456" → "abc123"
        for token in raw.split(","):
            token = token.strip()
            if token.startswith("capture:"):
                return token.split(":", 1)[1]
        # If no capture: prefix, take first token's value
        first = raw.split(",")[0].strip()
        if ":" in first:
            return first.split(":", 1)[1]
    return raw


@router.get("/{source_id}/status")
async def job_status(source_id: int, session: AsyncSession = Depends(get_session)):
    p = await session.get(Pipeline, source_id)
    if not p:
        raise HTTPException(404, "Source not found")

    primary_jid = _primary_job_id(p.flink_job_id)
    if not primary_jid:
        return {
            "source_id":    source_id,
            "status":       p.status,
            "flink_state":  None,
            "flink_job_id": p.flink_job_id,
        }

    try:
        js = await _flink_get(f"/jobs/{primary_jid}")
        flink_state = js.get("state")
        status_map = {
            "RUNNING":   "running",
            "FINISHED":  "stopped",
            "CANCELED":  "stopped",
            "FAILED":    "error",
            "RESTARTING":"starting",
        }
        new_status = status_map.get(flink_state, p.status)
        if new_status != p.status:
            p.status = new_status
            if new_status == "error":
                p.error_msg = js.get("failures", [{}])[0].get("exception", "Flink FAILED") if js.get("failures") else "Flink FAILED"
            await session.commit()
        return {
            "source_id":    source_id,
            "status":       p.status,
            "flink_state":  flink_state,
            "flink_job_id": primary_jid,
            "all_job_ids":  p.flink_job_id,
            "duration_ms":  js.get("duration"),
            "start_time":   js.get("start-time"),
        }
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            if p.status not in ("error", "stopped", "failed"):
                p.status = "stopped"
                await session.commit()
        return {"source_id": source_id, "status": p.status, "flink_state": "GONE", "error": str(e)}
    except Exception as e:
        return {"source_id": source_id, "status": p.status, "flink_state": "UNREACHABLE", "error": str(e)}


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}/sql  — preview generated SQL
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/sql")
async def preview_sql(source_id: int, session: AsyncSession = Depends(get_session)):
    """Return the Flink SQL that would be submitted for this pipeline."""
    p, conn, tables = await _load_pipeline_and_conn(source_id, session)
    s = await _get_settings(session, source_id)
    if not tables:
        return {"sql": "-- No tables configured yet", "table_count": 0}
    sql = await build_job_sql(session, p, conn, tables, s)
    return {"sql": sql, "table_count": len(tables), "settings": s}


# ─────────────────────────────────────────────────────────────────────────────
# POST /{source_id}/start
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/start")
async def start_job(
    source_id: int,
    body: StartIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Start the CDC pipeline.

    State requirements: draft | approved | stopped | error | paused
    (running → 400, snapshotting → 400).

    1. Validate state.
    2. Find tables — must have at least one.
    3. Find savepoint if mode=continue.
    4. Submit Flink SQL job.
    5. Record Run + Event, update Pipeline.status = "starting".
    """
    p, conn, tables = await _load_pipeline_and_conn(source_id, session)

    if p.status in ("running", "snapshotting", "starting"):
        raise HTTPException(400, f"Source is already {p.status}")

    if not tables:
        raise HTTPException(422,
            "No tables configured for this source. Add tables in Edit Setup before starting.")

    # Find savepoint for 'continue' mode
    savepoint_path = body.from_savepoint
    if body.start_mode == "continue" and not savepoint_path:
        sp = (await session.execute(
            select(Savepoint)
            .where(Savepoint.pipeline_id == source_id)
            .order_by(Savepoint.created_at.desc())
            .limit(1)
        )).scalar_one_or_none()
        if sp:
            savepoint_path = sp.path

    # Mark as starting immediately so the UI shows activity
    p.status = "starting"
    p.error_msg = None
    run = Run(
        pipeline_id=source_id,
        flink_job_id="pending",
        status="starting",
        start_mode=body.start_mode,
        started_at=datetime.utcnow(),
    )
    session.add(run)
    session.add(Event(
        pipeline_id=source_id,
        kind="start",
        description=f"CDC job start requested (mode={body.start_mode}, tables={len(tables)})",
    ))
    await _write_log(session, source_id, "capture", "INFO",
                     f"Starting CDC pipeline '{p.name}' ({p.source_type}) with {len(tables)} table(s), "
                     f"mode={body.start_mode}")
    await session.commit()

    # Submit to Flink
    flink_job_id: str
    try:
        flink_job_id = await submit_flink_sql_job(
            session=session,
            pipeline=p,
            conn=conn,
            tables=tables,
            savepoint_path=savepoint_path,
        )
        p.flink_job_id = flink_job_id
        run.flink_job_id = flink_job_id
        run.status = "running"
        p.status = "snapshotting"   # starts with snapshot then becomes running
        session.add(Event(
            pipeline_id=source_id,
            kind="start",
            description=f"Flink job submitted: {flink_job_id}",
        ))
        await _write_log(session, source_id, "capture", "INFO",
                         f"Flink CDC job {flink_job_id} submitted — beginning snapshot phase",
                         flink_job_id=flink_job_id)
    except Exception as e:
        log.error("Failed to submit Flink job for pipeline %d: %s", source_id, e)
        p.status = "error"
        p.error_msg = str(e)
        run.status = "error"
        run.error_msg = str(e)
        run.finished_at = datetime.utcnow()
        flink_job_id = "error"
        session.add(Event(
            pipeline_id=source_id,
            kind="error",
            description=f"Flink job submission failed: {e}",
        ))
        await _write_log(session, source_id, "capture", "ERROR",
                         f"Flink job submission failed: {e}")

    await session.commit()

    return {
        "ok":           p.status != "error",
        "flink_job_id": flink_job_id,
        "start_mode":   body.start_mode,
        "status":       p.status,
        "error":        p.error_msg if p.status == "error" else None,
    }


# ─────────────────────────────────────────────────────────────────────────────
# POST /{source_id}/pause
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/pause")
async def pause_job(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Pause the pipeline by triggering a Flink savepoint, then stopping the job.
    The savepoint path is persisted so resume can restart from exactly where
    the log reader left off (Oracle redo log position / PostgreSQL LSN / MongoDB oplog ts).
    """
    p = await session.get(Pipeline, source_id)
    if not p:
        raise HTTPException(404, "Source not found")
    if p.status not in ("running", "snapshotting"):
        raise HTTPException(400, f"Source is not running (status={p.status})")

    savepoint_path = f"{SAVEPOINT_DIR}/{source_id}/pause-{int(datetime.utcnow().timestamp())}"
    sp_success = False

    primary_jid = _primary_job_id(p.flink_job_id)
    try:
        if primary_jid:
            # Trigger savepoint + stop
            resp = await _flink_post(
                f"/jobs/{primary_jid}/stop",
                {"drain": False, "targetDirectory": savepoint_path},
            )
            trigger_id = resp.get("request-id")
            if trigger_id:
                import asyncio
                for _ in range(6):
                    await asyncio.sleep(5)
                    sp_status = await _flink_get(
                        f"/jobs/{primary_jid}/savepoints/{trigger_id}"
                    )
                    if sp_status.get("status", {}).get("id") == "COMPLETED":
                        actual_path = sp_status.get("operation", {}).get("location")
                        if actual_path:
                            savepoint_path = actual_path
                        sp_success = True
                        break
            else:
                sp_success = True
            log.info("Savepoint triggered for job %s → %s", primary_jid, savepoint_path)
    except Exception as e:
        log.warning("Flink savepoint failed for pipeline %d: %s — marking paused with recorded path", source_id, e)
        await _write_log(session, source_id, "capture", "WARN",
                         f"Savepoint trigger failed (will use approximate path): {e}")

    # Record savepoint regardless (we'll try to use it on resume)
    session.add(Savepoint(pipeline_id=source_id, sp_type="pause", path=savepoint_path))
    p.status = "paused"
    p.flink_job_id = p.flink_job_id  # keep it so resume knows what to restart

    session.add(Event(
        pipeline_id=source_id,
        kind="pause",
        description=f"Paused with savepoint at {savepoint_path}",
    ))
    await _write_log(session, source_id, "capture", "INFO",
                     f"Pipeline paused. Savepoint: {savepoint_path} (confirmed={sp_success})")
    await session.commit()
    return {"ok": True, "savepoint_path": savepoint_path, "savepoint_confirmed": sp_success}


# ─────────────────────────────────────────────────────────────────────────────
# POST /{source_id}/resume
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/resume")
async def resume_job(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Resume from last savepoint.
    Re-submits the Flink SQL job with savepointPath set so the Oracle log reader
    picks up from exactly the same redo log SCN / LSN / oplog timestamp.
    """
    p, conn, tables = await _load_pipeline_and_conn(source_id, session)
    if p.status != "paused":
        raise HTTPException(400, f"Source is not paused (status={p.status})")

    # Find latest savepoint
    sp = (await session.execute(
        select(Savepoint)
        .where(Savepoint.pipeline_id == source_id)
        .order_by(Savepoint.created_at.desc())
        .limit(1)
    )).scalar_one_or_none()
    savepoint_path = sp.path if sp else None

    p.status = "starting"
    p.error_msg = None
    run = Run(
        pipeline_id=source_id,
        flink_job_id="pending",
        status="starting",
        start_mode="continue",
        started_at=datetime.utcnow(),
    )
    session.add(run)
    session.add(Event(
        pipeline_id=source_id,
        kind="resume",
        description=f"Resuming from savepoint: {savepoint_path}",
    ))
    await _write_log(session, source_id, "capture", "INFO",
                     f"Resuming CDC pipeline from savepoint: {savepoint_path}")
    await session.commit()

    try:
        flink_job_id = await submit_flink_sql_job(
            session=session,
            pipeline=p,
            conn=conn,
            tables=tables,
            savepoint_path=savepoint_path,
        )
        p.flink_job_id = flink_job_id
        run.flink_job_id = flink_job_id
        run.status = "running"
        p.status = "running"
        session.add(Event(
            pipeline_id=source_id,
            kind="resume",
            description=f"Resumed — Flink job {flink_job_id}",
        ))
        await _write_log(session, source_id, "capture", "INFO",
                         f"Resumed CDC job {flink_job_id} from savepoint",
                         flink_job_id=flink_job_id)
    except Exception as e:
        p.status = "error"
        p.error_msg = str(e)
        run.status = "error"
        run.error_msg = str(e)
        run.finished_at = datetime.utcnow()
        await _write_log(session, source_id, "capture", "ERROR",
                         f"Resume failed: {e}")

    await session.commit()
    return {
        "ok":             p.status != "error",
        "from_savepoint": savepoint_path,
        "flink_job_id":   p.flink_job_id,
        "status":         p.status,
    }


# ─────────────────────────────────────────────────────────────────────────────
# POST /{source_id}/resync
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/resync")
async def resync_job(
    source_id: int,
    body: ResyncIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Resync — stop the current job (no savepoint) and re-submit with start_mode=initial.
    This forces a full snapshot for the given collections (or all if empty).

    Equivalent to Fivetran's "Re-sync" or GoldenGate's re-instantiation.
    """
    p, conn, tables = await _load_pipeline_and_conn(source_id, session)

    # Narrow tables to requested collections
    if body.collections:
        tables = [t for t in tables if t.collection_name in body.collections]
    if not tables:
        raise HTTPException(422, "No matching tables found for resync")

    # Cancel current Flink job if running
    primary_jid = _primary_job_id(p.flink_job_id)
    if primary_jid:
        try:
            await _flink_post(f"/jobs/{primary_jid}/cancel", {})
        except Exception as e:
            log.warning("Could not cancel Flink job %s during resync: %s", primary_jid, e)

    desc = f"Resync requested for: {body.collections or 'all tables'}"
    if body.truncate_first:
        desc += " (truncate_first=true)"
    session.add(Event(pipeline_id=source_id, kind="resync", description=desc))
    await _write_log(session, source_id, "capture", "INFO",
                     f"Resync: cancelling current job and re-submitting with initial snapshot. {desc}")
    p.status = "starting"
    p.error_msg = None
    await session.commit()

    # Re-submit with initial start mode (no savepoint — full re-snapshot)
    try:
        flink_job_id = await submit_flink_sql_job(
            session=session,
            pipeline=p,
            conn=conn,
            tables=tables,
            savepoint_path=None,
        )
        p.flink_job_id = flink_job_id
        p.status = "snapshotting"
        session.add(Event(pipeline_id=source_id, kind="resync",
                          description=f"Resync job submitted: {flink_job_id}"))
        await _write_log(session, source_id, "capture", "INFO",
                         f"Resync Flink job {flink_job_id} submitted",
                         flink_job_id=flink_job_id)
    except Exception as e:
        p.status = "error"
        p.error_msg = str(e)
        await _write_log(session, source_id, "capture", "ERROR",
                         f"Resync submission failed: {e}")

    await session.commit()
    return {
        "ok":          p.status != "error",
        "collections": body.collections,
        "truncate_first": body.truncate_first,
        "flink_job_id": p.flink_job_id,
        "status":       p.status,
    }
