"""
CDC API — pipeline logs router.

Exposes structured CDC logs (capture / routing / apply phases) stored in
cdc_app.pipeline_log by the monitor and job controller.

This is the equivalent of GoldenGate's capture/pump/replicat process logs,
Fivetran's connector logs, or Debezium's connector task logs — but surfaced
directly in the StarData console.

For Oracle, capture logs include:
  - Which redo / archive log file is being read
  - The SCN (System Change Number) range
  - LogMiner session activity

For the routing phase:
  - Flink job topology changes
  - Checkpoint completions
  - Table routing decisions

For the apply phase:
  - Doris StreamLoad batch commits
  - Rows applied per flush
  - Retry events

Endpoints:
  GET  /api/cdc/logs/{source_id}            — paginated logs (all phases)
  GET  /api/cdc/logs/{source_id}/capture    — capture phase only (redo log reader)
  GET  /api/cdc/logs/{source_id}/routing    — Flink routing phase
  GET  /api/cdc/logs/{source_id}/apply      — Doris apply phase
  GET  /api/cdc/logs/{source_id}/redo       — Oracle redo/archive log activity
  POST /api/cdc/logs/{source_id}/refresh    — force a log refresh from Flink
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from typing import Optional

import httpx
from fastapi import APIRouter, Depends, Query
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Pipeline, PipelineLog

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/logs", tags=["logs"])

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")


def _fmt_log(r: PipelineLog) -> dict:
    return {
        "id":               r.id,
        "pipeline_id":      r.pipeline_id,
        "phase":            r.phase,
        "level":            r.level,
        "message":          r.message,
        "redo_log_name":    r.redo_log_name,
        "redo_log_seq":     r.redo_log_seq,
        "redo_log_scn_low": r.redo_log_scn_low,
        "redo_log_scn_high":r.redo_log_scn_high,
        "flink_job_id":     r.flink_job_id,
        "flink_checkpoint": r.flink_checkpoint,
        "table_name":       r.table_name,
        "rows_applied":     r.rows_applied,
        "created_at":       r.created_at.isoformat(),
    }


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}  — all phases
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}")
async def get_logs(
    source_id: int,
    phase: Optional[str] = Query(None, description="capture|routing|apply|warnings|errors"),
    level: Optional[str] = Query(None, description="INFO|WARN|ERROR"),
    since_minutes: int = Query(1440, description="Return logs from the last N minutes"),
    limit: int = Query(500, le=2000),
    session: AsyncSession = Depends(get_session),
):
    """
    Return pipeline logs, newest first.
    By default excludes high-frequency 'routing' checkpoint noise so that
    capture [START]/[STOP] action entries are visible in the default All view.
    Pass phase=routing explicitly to see routing-only logs.
    """
    since = datetime.utcnow() - timedelta(minutes=since_minutes)
    q = (
        select(PipelineLog)
        .where(
            PipelineLog.pipeline_id == source_id,
            PipelineLog.created_at >= since,
        )
        .order_by(desc(PipelineLog.created_at))
        .limit(limit)
    )

    if phase == "warnings":
        # Special virtual filter: WARN + ERROR across all phases
        q = q.where(PipelineLog.level.in_(["WARN", "ERROR"]))
    elif phase == "errors":
        q = q.where(PipelineLog.level == "ERROR")
    elif phase:
        # Explicit phase requested
        q = q.where(PipelineLog.phase == phase)
    else:
        # Default "All" view: exclude high-frequency routing checkpoint noise.
        # The user wants to see capture/apply actions, not every 10-second checkpoint ping.
        q = q.where(PipelineLog.phase != "routing")

    if level:
        q = q.where(PipelineLog.level == level)

    rows = (await session.execute(q)).scalars().all()
    return {
        "source_id": source_id,
        "count": len(rows),
        "since_minutes": since_minutes,
        "logs": [_fmt_log(r) for r in rows],
    }


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}/capture  — capture phase (log reader)
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/capture")
async def capture_logs(
    source_id: int,
    since_minutes: int = Query(1440),
    limit: int = Query(200, le=1000),
    session: AsyncSession = Depends(get_session),
):
    """
    Capture-phase logs: Oracle LogMiner redo log activity, PostgreSQL WAL reader,
    MongoDB oplog reader.  For Oracle, includes redo/archive log file names and SCN ranges.
    """
    since = datetime.utcnow() - timedelta(minutes=since_minutes)
    rows = (await session.execute(
        select(PipelineLog)
        .where(
            PipelineLog.pipeline_id == source_id,
            PipelineLog.phase == "capture",
            PipelineLog.created_at >= since,
        )
        .order_by(desc(PipelineLog.created_at))
        .limit(limit)
    )).scalars().all()

    # Also pull Oracle redo log entries from Flink metrics if the job is running
    p = await session.get(Pipeline, source_id)
    oracle_redo: list[dict] = []
    if p and p.source_type == "oracle" and p.flink_job_id and \
            p.flink_job_id not in ("pending", "unreachable", "unknown", "error"):
        try:
            oracle_redo = await _fetch_oracle_redo_metrics(p.flink_job_id)
        except Exception as e:
            log.debug("Could not fetch Oracle redo metrics: %s", e)

    return {
        "source_id": source_id,
        "phase": "capture",
        "source_type": p.source_type if p else "unknown",
        "count": len(rows),
        "oracle_redo_logs": oracle_redo,
        "logs": [_fmt_log(r) for r in rows],
    }


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}/routing  — routing phase (Flink topology)
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/routing")
async def routing_logs(
    source_id: int,
    since_minutes: int = Query(1440),
    limit: int = Query(200, le=1000),
    session: AsyncSession = Depends(get_session),
):
    """
    Routing-phase logs: Flink job topology, checkpoint completions,
    operator backpressure, watermark progress.
    """
    since = datetime.utcnow() - timedelta(minutes=since_minutes)
    rows = (await session.execute(
        select(PipelineLog)
        .where(
            PipelineLog.pipeline_id == source_id,
            PipelineLog.phase == "routing",
            PipelineLog.created_at >= since,
        )
        .order_by(desc(PipelineLog.created_at))
        .limit(limit)
    )).scalars().all()

    # Enrich with live Flink checkpoint / vertex info
    p = await session.get(Pipeline, source_id)
    flink_routing: dict = {}
    if p and p.flink_job_id and p.flink_job_id not in ("pending", "unreachable", "unknown", "error"):
        try:
            flink_routing = await _fetch_flink_routing_detail(p.flink_job_id)
        except Exception as e:
            log.debug("Could not fetch Flink routing detail: %s", e)

    return {
        "source_id": source_id,
        "phase": "routing",
        "flink_detail": flink_routing,
        "count": len(rows),
        "logs": [_fmt_log(r) for r in rows],
    }


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}/apply  — apply phase (Doris sink)
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/apply")
async def apply_logs(
    source_id: int,
    since_minutes: int = Query(1440),
    limit: int = Query(200, le=1000),
    session: AsyncSession = Depends(get_session),
):
    """
    Apply-phase logs: Doris StreamLoad batches, rows committed per table,
    retry events, sink errors.
    """
    since = datetime.utcnow() - timedelta(minutes=since_minutes)
    rows = (await session.execute(
        select(PipelineLog)
        .where(
            PipelineLog.pipeline_id == source_id,
            PipelineLog.phase == "apply",
            PipelineLog.created_at >= since,
        )
        .order_by(desc(PipelineLog.created_at))
        .limit(limit)
    )).scalars().all()

    return {
        "source_id": source_id,
        "phase": "apply",
        "count": len(rows),
        "logs": [_fmt_log(r) for r in rows],
    }


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}/redo  — Oracle redo/archive log details
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/redo")
async def redo_log_details(
    source_id: int,
    session: AsyncSession = Depends(get_session),
):
    """
    Oracle-specific: return which redo / archive log files are currently being
    mined by the LogMiner session.  Fetches directly from Flink metrics and
    supplemented by stored log rows.

    For non-Oracle sources, returns an empty list with a note.
    """
    p = await session.get(Pipeline, source_id)
    if not p:
        return {"source_id": source_id, "oracle_redo": [], "note": "Source not found"}

    if p.source_type != "oracle":
        return {
            "source_id": source_id,
            "source_type": p.source_type,
            "oracle_redo": [],
            "note": f"Redo log details are Oracle-specific. This source is {p.source_type}.",
        }

    # Pull redo entries from stored logs (most recent 50)
    db_rows = (await session.execute(
        select(PipelineLog)
        .where(
            PipelineLog.pipeline_id == source_id,
            PipelineLog.phase == "capture",
            PipelineLog.redo_log_name.isnot(None),
        )
        .order_by(desc(PipelineLog.created_at))
        .limit(50)
    )).scalars().all()

    # Also try to get live data from Flink
    live_redo: list[dict] = []
    if p.flink_job_id and p.flink_job_id not in ("pending", "unreachable", "unknown", "error"):
        try:
            live_redo = await _fetch_oracle_redo_metrics(p.flink_job_id)
        except Exception as e:
            log.debug("Could not fetch Oracle live redo metrics: %s", e)

    return {
        "source_id": source_id,
        "source_type": "oracle",
        "flink_job_id": p.flink_job_id,
        "live_redo_logs": live_redo,
        "stored_redo_logs": [
            {
                "log_name":  r.redo_log_name,
                "sequence":  r.redo_log_seq,
                "scn_low":   r.redo_log_scn_low,
                "scn_high":  r.redo_log_scn_high,
                "recorded_at": r.created_at.isoformat(),
                "message":   r.message,
            }
            for r in db_rows
        ],
    }


# ─────────────────────────────────────────────────────────────────────────────
# POST /{source_id}/refresh  — force log refresh from Flink
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/refresh")
async def refresh_logs(
    source_id: int,
    session: AsyncSession = Depends(get_session),
):
    """
    Force an immediate log collection from the Flink job (without waiting for
    the 30-second monitor cycle).  Writes new PipelineLog rows.
    """
    p = await session.get(Pipeline, source_id)
    if not p:
        return {"ok": False, "message": "Source not found"}
    if not p.flink_job_id or p.flink_job_id in ("pending", "unreachable", "unknown", "error"):
        return {"ok": False, "message": f"No active Flink job (job_id={p.flink_job_id})"}

    logs_written = 0
    try:
        # Checkpoint status → routing log
        chk = await _flink_get(f"/jobs/{p.flink_job_id}/checkpoints")
        latest = chk.get("latest", {}).get("completed", {})
        if latest:
            session.add(PipelineLog(
                pipeline_id=source_id,
                phase="routing",
                level="INFO",
                message=f"Checkpoint #{latest.get('id')} completed. "
                        f"Duration: {latest.get('end_to_end_duration', '?')} ms. "
                        f"State size: {latest.get('state_size', '?')} bytes.",
                flink_job_id=p.flink_job_id,
                flink_checkpoint=latest.get("id"),
            ))
            logs_written += 1

        # Source vertex metrics → capture log + redo log info
        vertices = await _flink_get(f"/jobs/{p.flink_job_id}/vertices")
        for v in vertices.get("vertices", []):
            vname = v.get("name", "")
            if "source" in vname.lower() or "logminer" in vname.lower() or "debezium" in vname.lower():
                try:
                    metrics = await _flink_get(
                        f"/jobs/{p.flink_job_id}/vertices/{v['id']}/metrics"
                        "?get=currentEmitEventTimeLag,numRecordsOutPerSecond,"
                        "debezium.log_mining_session_count,debezium.current_scn,"
                        "debezium.min_scn,debezium.redo_log_name"
                    )
                    metric_map = {m["id"]: m.get("value") for m in metrics}

                    lag_ms   = metric_map.get("currentEmitEventTimeLag")
                    rps      = metric_map.get("numRecordsOutPerSecond")
                    cur_scn  = metric_map.get("debezium.current_scn")
                    min_scn  = metric_map.get("debezium.min_scn")
                    redo_nm  = metric_map.get("debezium.redo_log_name")

                    msg = f"Source vertex '{vname}': lag={lag_ms}ms, records/s={rps}"
                    if cur_scn:
                        msg += f", current_scn={cur_scn}"
                    if redo_nm:
                        msg += f", redo_log={redo_nm}"

                    session.add(PipelineLog(
                        pipeline_id=source_id,
                        phase="capture",
                        level="INFO",
                        message=msg,
                        flink_job_id=p.flink_job_id,
                        redo_log_name=redo_nm,
                        redo_log_scn_low=int(min_scn) if min_scn else None,
                        redo_log_scn_high=int(cur_scn) if cur_scn else None,
                    ))
                    logs_written += 1
                except Exception as e:
                    log.debug("Could not fetch metrics for vertex %s: %s", v['id'], e)

        # Sink vertex metrics → apply log
        for v in vertices.get("vertices", []):
            vname = v.get("name", "")
            if "sink" in vname.lower() or "doris" in vname.lower():
                try:
                    metrics = await _flink_get(
                        f"/jobs/{p.flink_job_id}/vertices/{v['id']}/metrics"
                        "?get=numRecordsInPerSecond,numRecordsIn"
                    )
                    metric_map = {m["id"]: m.get("value") for m in metrics}
                    rps      = metric_map.get("numRecordsInPerSecond")
                    total    = metric_map.get("numRecordsIn")
                    session.add(PipelineLog(
                        pipeline_id=source_id,
                        phase="apply",
                        level="INFO",
                        message=f"Doris sink '{vname}': {rps} rows/s, {total} total rows applied",
                        flink_job_id=p.flink_job_id,
                        rows_applied=int(float(total)) if total else None,
                    ))
                    logs_written += 1
                except Exception as e:
                    log.debug("Could not fetch metrics for sink vertex %s: %s", v['id'], e)

        await session.commit()
        return {"ok": True, "logs_written": logs_written}

    except Exception as e:
        log.warning("Log refresh failed for pipeline %d: %s", source_id, e)
        return {"ok": False, "message": str(e), "logs_written": logs_written}


# ─────────────────────────────────────────────────────────────────────────────
# Internal helpers
# ─────────────────────────────────────────────────────────────────────────────

async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=15) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


async def _fetch_oracle_redo_metrics(job_id: str) -> list[dict]:
    """
    Pull Debezium / LogMiner redo log metrics from the Flink job's source vertex.
    Returns a list of redo log file descriptors.
    """
    vertices = await _flink_get(f"/jobs/{job_id}/vertices")
    result: list[dict] = []
    for v in vertices.get("vertices", []):
        if "source" in v.get("name", "").lower():
            try:
                metrics = await _flink_get(
                    f"/jobs/{job_id}/vertices/{v['id']}/metrics"
                    "?get=debezium.current_scn,debezium.min_scn,debezium.redo_log_name,"
                    "debezium.log_mining_session_count,currentEmitEventTimeLag"
                )
                mmap = {m["id"]: m.get("value") for m in metrics}
                result.append({
                    "vertex": v.get("name"),
                    "current_scn": mmap.get("debezium.current_scn"),
                    "min_scn": mmap.get("debezium.min_scn"),
                    "redo_log_name": mmap.get("debezium.redo_log_name"),
                    "logminer_sessions": mmap.get("debezium.log_mining_session_count"),
                    "lag_ms": mmap.get("currentEmitEventTimeLag"),
                })
            except Exception:
                pass
    return result


async def _fetch_flink_routing_detail(job_id: str) -> dict:
    """Fetch Flink job overview + latest checkpoint for routing phase display."""
    try:
        overview = await _flink_get(f"/jobs/{job_id}")
        chk = await _flink_get(f"/jobs/{job_id}/checkpoints")
        return {
            "state": overview.get("state"),
            "duration_ms": overview.get("duration"),
            "num_tasks": overview.get("vertices", [{"parallelism": 0}])[0].get("parallelism", 0),
            "latest_checkpoint": chk.get("counts", {}),
            "checkpoint_latest_id": chk.get("latest", {}).get("completed", {}).get("id"),
        }
    except Exception as e:
        return {"error": str(e)}
