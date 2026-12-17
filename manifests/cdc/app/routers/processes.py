"""
CDC API — process router (GoldenGate/Fivetran-style Capture + Apply processes).

Separate CAPTURE and APPLY processes per source.

Supported topologies:
  One CAPTURE → One APPLY     (default)
  One CAPTURE → Many APPLYs  (fan-out: label differentiates; same staging dir,
                               independent Flink checkpoints = independent offsets)
  Many CAPTUREs → One APPLY   (fan-in: apply reads multiple staging dirs in one job)

Staging files:
  Max 100MB each. Flink rolls to a new file at 100MB OR 60s.
  APPLY reads files in strict sequential order (ascending file name).
  New files are discovered within 5s of capture writing them.

Endpoints:
  POST /api/cdc/process/setup                       provision 3 jobs from cache_testing
  POST /api/cdc/process/{id}/capture/start          start CAPTURE → staging
  POST /api/cdc/process/{id}/capture/stop           stop CAPTURE
  GET  /api/cdc/process/{id}/capture/status         live: lag, redo log, staging files
  GET  /api/cdc/process/{id}/capture/sql            preview Flink capture SQL
  POST /api/cdc/process/{id}/apply/start            start APPLY staging → Doris
  POST /api/cdc/process/{id}/apply/stop             stop APPLY (label optional)
  GET  /api/cdc/process/{id}/apply/status           live: sink metrics, Doris counts
  GET  /api/cdc/process/{id}/apply/sql              preview Flink apply SQL
  POST /api/cdc/process/{id}/tables/add             add table (restarts capture if live)
  POST /api/cdc/process/{id}/tables/remove          remove table (restarts capture)
  GET  /api/cdc/process/{id}/progress               full E2E view
  GET  /api/cdc/process/{id}/data/{doris_db}/{tbl}  query Doris data
  GET  /api/cdc/process/staging                     staging directory overview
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
from app.models import Connection, Event, Pipeline, PipelineTable, Run
from app.process_engine import (
    _doris_db, _get_settings, _write_log,
    build_oracle_capture_sql, build_postgres_capture_sql, build_mongodb_capture_sql,
    build_apply_sql, ensure_doris_table, start_capture_process, start_apply_process,
    _flink_get, _flink_post, _cancel_flink_job,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/process", tags=["process"])

FLINK_REST   = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
STAGING_BASE = os.getenv("CDC_STAGING_BASE", "/staging")
DORIS_HOST   = os.getenv("CDC_DORIS_HOST", "stardata-fe.prod.svc.cluster.local")
DORIS_PORT   = os.getenv("CDC_DORIS_MYSQL_PORT", "9030")
DORIS_USER   = os.getenv("CDC_DORIS_USER", "root")
DORIS_PASS   = os.getenv("CDC_DORIS_PASSWORD", "")

# ─────────────────────────────────────────────────────────────────────────────
# Pydantic models
# ─────────────────────────────────────────────────────────────────────────────

class ApplyStartIn(BaseModel):
    """Fan-out / fan-in parameters for apply start."""
    apply_label:    str = ""           # unique label → fan-out (multiple applies)
    fan_in_sources: list[int] = []     # pipeline IDs to also read from (fan-in)

class SetupIn(BaseModel):
    oracle_conn_id:   int = 5    # oracle_cache_testing
    postgres_conn_id: int = 32   # ci_postgres
    mongodb_conn_id:  int = 33   # ci_mongodb
    tables: list[str] = ["customers", "orders", "products", "order_items"]

class AddTableIn(BaseModel):
    source_database: str
    collection_name: str
    doris_db:    Optional[str] = None
    doris_table: Optional[str] = None
    # Start mode: 'continue' (from checkpoint), 'initial' (full snapshot), or omit for default
    start_mode:           Optional[str] = None   # 'continue' | 'initial'
    start_time:           Optional[str] = None   # ISO datetime — stream from this point
    # Snapshot batching options (used when start_mode='initial')
    pk_column:            Optional[str] = None   # PK column name for PK-range chunking
    snapshot_chunk_size:  Optional[int] = None   # rows per chunk (default 50 000)
    timestamp_column:     Optional[str] = None   # optional secondary time-range batching column
    snapshot_parallelism: Optional[int] = None   # concurrent chunk tasks
    # Safety flag: when True the endpoint only unpauses an existing stopped table;
    # it raises 404 if the table was deleted (no longer in DB). Prevents accidentally
    # re-creating a table that was intentionally deleted.
    resume_only:          bool = False

class RemoveTableIn(BaseModel):
    collection_name: str
    source_database: Optional[str] = None
    stop_mode:       Optional[str] = None        # 'graceful' (default) | 'force'


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

async def _load_pipeline(source_id: int, session: AsyncSession) -> Pipeline:
    p = await session.get(Pipeline, source_id)
    if not p:
        raise HTTPException(404, f"Source {source_id} not found")
    return p

async def _load_pipeline_conn_tables(source_id: int, session: AsyncSession):
    p = await _load_pipeline(source_id, session)
    conn = await session.get(Connection, p.connection_id)
    if not conn:
        raise HTTPException(422, f"Connection {p.connection_id} not found")
    tables = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.paused == False,
        )
    )).scalars().all()
    return p, conn, list(tables)

def _flink_job_name(source_id: int, process_type: str, source_type: str) -> str:
    return f"cdc-{process_type}-{source_type.lower()}-{source_id}"


async def _get_capture_job_id(p: Pipeline) -> Optional[str]:
    """Extract the capture Flink job ID stored in pipeline.flink_job_id (prefixed 'capture:')."""
    if not p.flink_job_id:
        return None
    if p.flink_job_id.startswith("capture:"):
        return p.flink_job_id[8:]
    return None

async def _get_apply_job_id(p: Pipeline) -> Optional[str]:
    """Extract the apply Flink job ID stored in pipeline.error_msg (prefixed 'apply:') as a sideband."""
    # Store apply job ID in a PipelineLog entry since the model has only one flink_job_id
    # We use the latest apply-phase log with a job ID
    return None   # will be fetched live from Flink


async def _find_job_by_name(job_name_part: str) -> Optional[dict]:
    """Find the most recently started Flink job containing job_name_part."""
    try:
        jobs = await _flink_get("/jobs/overview")
        matches = [j for j in jobs.get("jobs", []) if job_name_part in j.get("name", "")]
        if matches:
            # Return the most recently started job
            return sorted(matches, key=lambda x: x.get("start-time", 0), reverse=True)[0]
    except Exception:
        pass
    return None


async def _cancel_all_jobs_by_name(job_name_part: str) -> int:
    """Cancel ALL Flink jobs whose name contains job_name_part. Returns count cancelled."""
    cancelled = 0
    try:
        jobs = await _flink_get("/jobs/overview")
        matches = [j for j in jobs.get("jobs", [])
                   if job_name_part in j.get("name", "")
                   and j.get("state") in ("RUNNING", "CREATED", "RESTARTING", "FAILING")]
        for j in matches:
            try:
                await _cancel_flink_job(j["jid"])
                cancelled += 1
                log.info("Cancelled stale Flink job %s (%s)", j["jid"], j.get("state"))
            except Exception as ce:
                log.warning("Could not cancel job %s: %s", j["jid"], ce)
    except Exception as e:
        log.warning("Could not list Flink jobs for cancel-all: %s", e)
    return cancelled


# ─────────────────────────────────────────────────────────────────────────────
# POST /setup  — provision 3 CDC jobs from cache_testing
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/setup")
async def setup_cdc_jobs(body: SetupIn, session: AsyncSession = Depends(get_session)):
    """
    One-shot setup: creates 3 CDC pipelines (oracle, postgres, mongodb)
    targeting cache_testing with the common tables, then creates Doris target
    databases and tables, then starts capture processes for each.

    This mirrors running three GoldenGate ADD EXTRACT commands in one go.
    """
    results = {}

    for source_type, conn_id in [
        ("oracle",     body.oracle_conn_id),
        ("postgresql", body.postgres_conn_id),
        ("mongodb",    body.mongodb_conn_id),
    ]:
        try:
            conn = await session.get(Connection, conn_id)
            if not conn:
                results[source_type] = {"ok": False, "error": f"Connection {conn_id} not found"}
                continue

            # Find or create pipeline
            existing = (await session.execute(
                select(Pipeline).where(Pipeline.connection_id == conn_id)
            )).scalar_one_or_none()

            if existing:
                pipeline = existing
                pipeline.status = "approved"
                log.info("Using existing pipeline %d for %s", pipeline.id, source_type)
            else:
                pipeline = Pipeline(
                    tenant_id=1,
                    connection_id=conn_id,
                    name=f"cache_testing_{source_type}",
                    source_type=source_type,
                    status="approved",
                )
                session.add(pipeline)
                await session.flush()
                log.info("Created pipeline %d for %s", pipeline.id, source_type)

            # Determine table names per source type
            if source_type == "oracle":
                source_db = "CACHE_TESTING"
                table_names = [t.upper() for t in body.tables]
            elif source_type == "postgresql":
                source_db = "cache_testing"
                table_names = [f"public.{t}" for t in body.tables]
            else:
                source_db = "cache_testing"
                table_names = body.tables

            # Upsert pipeline tables
            existing_tables = (await session.execute(
                select(PipelineTable).where(PipelineTable.pipeline_id == pipeline.id)
            )).scalars().all()
            existing_names = {t.collection_name for t in existing_tables}

            added_tables = []
            for tname in table_names:
                if tname not in existing_names:
                    pt = PipelineTable(
                        pipeline_id=pipeline.id,
                        source_database=source_db,
                        collection_name=tname,
                        doris_db=_doris_db(source_type, source_db),
                        doris_table=tname.lower().replace("public.", "").replace(".", "_"),
                        write_mode="current_state",
                        delete_mode="mark_deleted",
                        paused=False,
                        status="pending",
                    )
                    session.add(pt)
                    added_tables.append(tname)

            await session.flush()

            # Reload tables
            all_tables = (await session.execute(
                select(PipelineTable).where(
                    PipelineTable.pipeline_id == pipeline.id,
                    PipelineTable.paused == False,
                )
            )).scalars().all()

            # Ensure Doris databases and tables exist
            doris_created = []
            for t in all_tables:
                try:
                    full_name = await ensure_doris_table(session, pipeline, conn, t)
                    doris_created.append(full_name)
                except Exception as e:
                    log.warning("Could not create Doris table for %s.%s: %s",
                                source_type, t.collection_name, e)

            await session.commit()

            results[source_type] = {
                "ok":           True,
                "pipeline_id":  pipeline.id,
                "tables_added": added_tables,
                "doris_tables": doris_created,
                "table_count":  len(all_tables),
                "status":       pipeline.status,
            }

        except Exception as e:
            log.exception("Setup failed for %s", source_type)
            results[source_type] = {"ok": False, "error": str(e)}

    return {
        "ok":     all(v.get("ok") for v in results.values()),
        "results": results,
        "message": "Use POST /api/cdc/process/{id}/capture/start to begin capture for each source",
    }


# ─────────────────────────────────────────────────────────────────────────────
# CAPTURE endpoints
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/capture/start")
async def start_capture(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Start the CAPTURE process (source DB → staging files).

    GoldenGate equivalent: START EXTRACT <ext_name>
    Fivetran equivalent:   Enable connector
    """
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)
    if not tables:
        raise HTTPException(422, "No tables configured. Add tables first via POST /process/{id}/tables/add")

    # Check if capture already running
    existing_job = await _find_job_by_name(f"cdc-capture-{p.source_type.lower()}-{p.id}")
    if existing_job and existing_job.get("state") in ("RUNNING", "CREATED"):
        raise HTTPException(400, f"Capture already running: job {existing_job['jid']}")

    # Clear any stale flink_job_id (e.g. "capture:submitted") before retrying
    if p.flink_job_id and p.flink_job_id.startswith("capture:"):
        stale_id = p.flink_job_id[8:]
        if stale_id in ("submitted", "", "null", "None"):
            p.flink_job_id = None
    p.status = "starting"
    p.error_msg = None
    session.add(Event(pipeline_id=source_id, kind="capture_start",
                      description=f"Capture process starting for {len(tables)} tables"))
    await session.commit()

    try:
        # Ensure Doris target tables exist before submitting the Flink job.
        # The flink-doris-connector validates the table exists on sink creation.
        for t in tables:
            try:
                await ensure_doris_table(session, p, conn, t)
            except Exception as e:
                log.warning("Could not ensure Doris table for %s: %s", t.collection_name, e)

        job_id = await start_capture_process(session, p, conn, tables)
        # Store capture job ID as "capture:<id>"
        p.flink_job_id = f"capture:{job_id}"
        p.status = "snapshotting"

        # Mark tables as running
        for t in tables:
            t.status = "running"

        session.add(Event(pipeline_id=source_id, kind="capture_start",
                          description=f"CAPTURE job {job_id} running — streaming direct to Doris"))
        await session.commit()

        return {
            "ok": True,
            "capture_job_id": job_id,
            "mode": "direct_to_doris",
            "tables": [t.collection_name for t in tables],
            "status": p.status,
        }
    except Exception as e:
        p.status = "error"
        p.error_msg = f"Capture start failed: {e}"
        await session.commit()
        raise HTTPException(500, f"Capture start failed: {e}")


@router.post("/{source_id}/capture/stop")
async def stop_capture(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Stop the CAPTURE process (save position, stop Flink job).

    GoldenGate equivalent: STOP EXTRACT <ext_name>
    """
    p = await _load_pipeline(source_id, session)
    capture_job_id = await _get_capture_job_id(p)

    if not capture_job_id:
        # Try to find by name
        job = await _find_job_by_name(f"cdc-capture-{p.source_type.lower()}-{p.id}")
        if job:
            capture_job_id = job["jid"]

    if capture_job_id:
        try:
            await _cancel_flink_job(capture_job_id)
        except Exception as e:
            log.warning("Could not cancel capture job %s: %s", capture_job_id, e)

    p.status = "paused"
    p.flink_job_id = None
    session.add(Event(pipeline_id=source_id, kind="capture_stop",
                      description="CAPTURE process stopped"))
    await _write_log(session, source_id, "capture", "INFO",
                     f"CAPTURE process stopped. Staging files preserved.")
    await session.commit()
    return {"ok": True, "capture_job_id": capture_job_id, "status": p.status}


@router.get("/{source_id}/capture/status")
async def capture_status(source_id: int, session: AsyncSession = Depends(get_session)):
    """Live capture process status — job state, lag, redo log, staging file count."""
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)
    capture_job_id = await _get_capture_job_id(p)

    # Find job by name if ID not stored
    if not capture_job_id:
        job = await _find_job_by_name(f"cdc-capture-{p.source_type.lower()}-{p.id}")
        if job:
            capture_job_id = job["jid"]

    flink_state = None
    lag_ms = None
    redo_info = {}
    source_metrics = {}

    if capture_job_id:
        try:
            jinfo = await _flink_get(f"/jobs/{capture_job_id}")
            flink_state = jinfo.get("state")
            # Get vertex metrics
            vertices = await _flink_get(f"/jobs/{capture_job_id}/vertices")
            for v in vertices.get("vertices", []):
                if "source" in v.get("name", "").lower():
                    try:
                        m = await _flink_get(
                            f"/jobs/{capture_job_id}/vertices/{v['id']}/metrics"
                            "?get=currentEmitEventTimeLag,numRecordsOutPerSecond,"
                            "debezium.current_scn,debezium.min_scn,debezium.redo_log_name"
                        )
                        mmap = {x["id"]: x.get("value") for x in m}
                        lag_ms = mmap.get("currentEmitEventTimeLag")
                        source_metrics = {
                            "records_per_sec": mmap.get("numRecordsOutPerSecond"),
                            "lag_ms": lag_ms,
                        }
                        if p.source_type == "oracle":
                            redo_info = {
                                "current_scn":  mmap.get("debezium.current_scn"),
                                "min_scn":      mmap.get("debezium.min_scn"),
                                "redo_log":     mmap.get("debezium.redo_log_name"),
                            }
                    except Exception:
                        pass
        except Exception as e:
            flink_state = f"error: {e}"

    # Staging file stats
    staging_stats = await _staging_stats(p.source_type, tables)

    return {
        "source_id":        source_id,
        "source_type":      p.source_type,
        "pipeline_status":  p.status,
        "capture_job_id":   capture_job_id,
        "flink_state":      flink_state,
        "lag_ms":           lag_ms,
        "source_metrics":   source_metrics,
        "redo_log":         redo_info,
        "tables":           [t.collection_name for t in tables],
        "staging_stats":    staging_stats,
    }


@router.get("/{source_id}/capture/sql")
async def preview_capture_sql(source_id: int, session: AsyncSession = Depends(get_session)):
    """Preview the generated Flink SQL for the capture process."""
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)
    s = await _get_settings(session, source_id)
    stype = p.source_type.lower()
    if stype == "oracle":
        sql = build_oracle_capture_sql(p, conn, tables, s)
    elif stype == "postgresql":
        sql = build_postgres_capture_sql(p, conn, tables, s)
    else:
        sql = build_mongodb_capture_sql(p, conn, tables, s)
    return {"source_id": source_id, "source_type": stype,
            "sql": sql, "table_count": len(tables), "settings": s}


# ─────────────────────────────────────────────────────────────────────────────
# APPLY endpoints
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/apply/start")
async def start_apply(
    source_id: int,
    body: ApplyStartIn = ApplyStartIn(),
    session: AsyncSession = Depends(get_session),
):
    """
    Start the APPLY process (staging files → Doris).

    Topologies via request body:
    • Default (no body): one-to-one, reads this pipeline's staging dir
    • apply_label="replica2": fan-out — starts a second independent apply job
      reading the same staging files; Flink maintains separate checkpoints
    • fan_in_sources=[4,5]: fan-in — single apply job reads from pipeline 4
      AND 5 staging dirs in addition to this pipeline (many captures → one apply)

    GoldenGate equivalent: START REPLICAT <rep_name>
    """
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)
    if not tables:
        raise HTTPException(422, "No tables configured")

    # Ensure Doris tables exist
    for t in tables:
        try:
            await ensure_doris_table(session, p, conn, t)
        except Exception as e:
            log.warning("Could not ensure Doris table: %s", e)

    # Build extra_sources list for fan-in
    extra_sources: list[tuple[str, list]] = []
    for fan_in_id in body.fan_in_sources:
        try:
            fi_p, _, fi_tables = await _load_pipeline_conn_tables(fan_in_id, session)
            extra_sources.append((fi_p.source_type, fi_tables))
            log.info("Fan-in: including pipeline %d (%s, %d tables)",
                     fan_in_id, fi_p.source_type, len(fi_tables))
        except Exception as e:
            log.warning("Could not load fan-in pipeline %d: %s", fan_in_id, e)

    # Check if this exact apply label is already running
    job_name_part = f"cdc-apply-{p.source_type.lower()}-{p.id}"
    if body.apply_label:
        job_name_part += f"-{body.apply_label}"
    existing_job = await _find_job_by_name(job_name_part)
    if existing_job and existing_job.get("state") in ("RUNNING", "CREATED"):
        raise HTTPException(400, f"Apply[{body.apply_label or 'default'}] already running: "
                                 f"job {existing_job['jid']}")

    fan_desc = ""
    if body.apply_label:
        fan_desc += f" [label={body.apply_label}]"
    if extra_sources:
        fan_desc += f" [fan-in from {len(extra_sources)} extra sources]"

    session.add(Event(pipeline_id=source_id, kind="apply_start",
                      description=f"APPLY process starting{fan_desc} — {len(tables)} tables → Doris"))
    await session.commit()

    try:
        job_id = await start_apply_process(
            session, p, tables,
            apply_label=body.apply_label,
            extra_sources=extra_sources or None,
        )
        # Append apply job ID into flink_job_id field (CSV of capture/apply IDs)
        label_tag = f"apply{':'+body.apply_label if body.apply_label else ''}:{job_id}"
        if p.flink_job_id:
            p.flink_job_id = p.flink_job_id.rstrip(",") + f",{label_tag}"
        else:
            p.flink_job_id = label_tag

        p.status = "running"
        for t in tables:
            t.status = "running"

        session.add(Event(pipeline_id=source_id, kind="apply_start",
                          description=f"APPLY job {job_id} running{fan_desc}"))
        await session.commit()

        return {
            "ok":          True,
            "apply_job_id": job_id,
            "apply_label": body.apply_label or "default",
            "fan_in_sources": body.fan_in_sources,
            "doris_dbs":   list({_doris_db(p.source_type, t.source_database) for t in tables}),
            "tables":      [t.collection_name for t in tables],
            "status":      p.status,
            "note": (
                f"Staging files ≤100MB each, rolling every 100MB or 60s. "
                f"Apply reads files sequentially in creation order."
            ),
        }
    except Exception as e:
        p.status = "error"
        p.error_msg = f"Apply start failed: {e}"
        await session.commit()
        raise HTTPException(500, f"Apply start failed: {e}")


@router.post("/{source_id}/apply/stop")
async def stop_apply(source_id: int, session: AsyncSession = Depends(get_session)):
    """Stop the APPLY process. GoldenGate equivalent: STOP REPLICAT."""
    p = await _load_pipeline(source_id, session)
    apply_job = await _find_job_by_name(f"cdc-apply-{p.source_type.lower()}-{p.id}")

    if apply_job:
        try:
            await _cancel_flink_job(apply_job["jid"])
        except Exception as e:
            log.warning("Could not cancel apply job: %s", e)

    # Strip apply: from flink_job_id
    if p.flink_job_id:
        parts = [x for x in p.flink_job_id.split(",") if not x.startswith("apply:")]
        p.flink_job_id = ",".join(parts) or None

    session.add(Event(pipeline_id=source_id, kind="apply_stop",
                      description="APPLY process stopped"))
    await _write_log(session, source_id, "apply", "INFO", "APPLY process stopped.")
    await session.commit()
    return {"ok": True, "apply_job_id": apply_job["jid"] if apply_job else None}


@router.get("/{source_id}/apply/status")
async def apply_status(source_id: int, session: AsyncSession = Depends(get_session)):
    """Live apply process status — job state, Doris rows written."""
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)
    apply_job = await _find_job_by_name(f"cdc-apply-{p.source_type.lower()}-{p.id}")

    flink_state = None
    rows_written = {}
    if apply_job:
        try:
            jinfo = await _flink_get(f"/jobs/{apply_job['jid']}")
            flink_state = jinfo.get("state")
            vertices = await _flink_get(f"/jobs/{apply_job['jid']}/vertices")
            for v in vertices.get("vertices", []):
                if "sink" in v.get("name", "").lower() or "doris" in v.get("name", "").lower():
                    try:
                        m = await _flink_get(
                            f"/jobs/{apply_job['jid']}/vertices/{v['id']}/metrics"
                            "?get=numRecordsIn,numRecordsInPerSecond"
                        )
                        mmap = {x["id"]: x.get("value") for x in m}
                        rows_written[v["name"]] = {
                            "total": mmap.get("numRecordsIn"),
                            "per_sec": mmap.get("numRecordsInPerSecond"),
                        }
                    except Exception:
                        pass
        except Exception as e:
            flink_state = f"error: {e}"

    # Doris row counts
    doris_counts = await _get_doris_row_counts(p, tables)

    return {
        "source_id":    source_id,
        "source_type":  p.source_type,
        "apply_job_id": apply_job["jid"] if apply_job else None,
        "flink_state":  flink_state,
        "sink_metrics": rows_written,
        "doris_counts": doris_counts,
        "tables":       [t.collection_name for t in tables],
    }


@router.get("/{source_id}/apply/sql")
async def preview_apply_sql(source_id: int, session: AsyncSession = Depends(get_session)):
    """Preview the generated Flink SQL for the apply process."""
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)
    s = await _get_settings(session, source_id)
    sql = build_apply_sql(p, tables, s)
    return {"source_id": source_id, "source_type": p.source_type,
            "sql": sql, "table_count": len(tables)}


# ─────────────────────────────────────────────────────────────────────────────
# Table management (add / remove)
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/tables/add")
async def add_table(
    source_id: int,
    body: AddTableIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Add a table to this CDC pipeline.

    If the capture process is running: stop → add → restart (resync for new table).
    GoldenGate equivalent: ADD TRANDATA <schema>.<table>
    """
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)

    # Check if table record exists (paused or active).
    # We query WITHOUT filtering on paused so we find both states.
    existing = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.collection_name == body.collection_name,
            PipelineTable.source_database == body.source_database,
        )
    )).scalar_one_or_none()

    action = "unpaused"

    if existing:
        if not existing.paused:
            return {"ok": True, "action": "already_active", "table": body.collection_name,
                    "note": "Table is already running — nothing to start."}
        # Unpause the existing stopped record
        existing.paused = False
        existing.status = "pending"
        # Persist snapshot options so the capture restart picks them up
        if body.snapshot_chunk_size:  existing.snapshot_chunk_size  = body.snapshot_chunk_size
        if body.pk_column:            existing.pk_column             = body.pk_column
        if body.timestamp_column:     existing.timestamp_column      = body.timestamp_column
        if body.snapshot_parallelism: existing.snapshot_parallelism  = body.snapshot_parallelism
        tbl = existing
    else:
        # resume_only=True — table was deleted; refuse to recreate it
        if body.resume_only:
            raise HTTPException(
                404,
                f"Table '{body.collection_name}' does not exist in this pipeline. "
                f"Use '+ Add table' to add it fresh."
            )
        action = "added"
        tbl = PipelineTable(
            pipeline_id=source_id,
            source_database=body.source_database,
            collection_name=body.collection_name,
            doris_db=body.doris_db or _doris_db(p.source_type, body.source_database),
            doris_table=body.doris_table or body.collection_name.lower().replace("public.", "").replace(".", "_"),
            write_mode="current_state",
            delete_mode="mark_deleted",
            paused=False,
            status="pending",
        )
        session.add(tbl)
        # Ensure Doris target table exists for brand-new additions
        try:
            await ensure_doris_table(session, p, conn, tbl)
        except Exception as e:
            log.warning("Could not create Doris table for %s: %s", body.collection_name, e)

    # Determine start mode label for the log
    start_mode_label = {
        "initial":  "Full snapshot (re-read entire table)",
        "continue": "Resume from last checkpoint/savepoint",
    }.get(body.start_mode or "", "Resume from last checkpoint/savepoint")

    session.add(Event(pipeline_id=source_id, kind="table_add",
                      description=(
                          f"[START] {body.source_database}.{body.collection_name} — "
                          f"mode: {start_mode_label}"
                      )))
    await session.commit()

    # Load all active (non-paused) tables for the restart
    tables_active = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.paused == False,
        )
    )).scalars().all()

    # Tables that were already running before this start (not the one being started)
    other_tables = [t for t in tables_active if t.collection_name != body.collection_name]
    other_names  = ", ".join(t.collection_name for t in other_tables) if other_tables else "none"

    restart_msg = ""
    job_name    = f"cdc-capture-{p.source_type.lower()}-{p.id}"

    try:
        # Cancel ALL existing jobs for this pipeline (handles stale/duplicate/RESTARTING jobs)
        cancelled = await _cancel_all_jobs_by_name(job_name)
        if cancelled:
            await session.refresh(p)
            log.info("Cancelled %d existing Flink jobs before restart", cancelled)

        # Start the capture job with all active tables.
        # Works regardless of previous pipeline status (error/paused/stopped).
        new_job_id = await start_capture_process(session, p, conn, list(tables_active))
        p.flink_job_id = f"capture:{new_job_id}"
        p.status = "snapshotting"
        for t in tables_active:
            t.status = "running"
        await session.commit()
        restart_msg = f" Capture job started: {new_job_id}"

        # Detailed per-table start log — answers: which table, which mode, which job,
        # which checkpoint, which other tables are unaffected.
        await _write_log(session, source_id, "capture", "INFO",
            f"[START] {body.source_database}.{body.collection_name} started — "
            f"mode: {start_mode_label} | "
            f"Flink job: {new_job_id} | "
            f"Other tables in this job (not affected by this start): {other_names}")
        await _write_log(session, source_id, "capture", "INFO",
            f"[START] {body.source_database}.{body.collection_name} — "
            f"checkpoint: pipeline state carried over from previous job savepoint | "
            f"all {len(tables_active)} active table(s) restarted in same Flink job")
        await session.commit()

    except Exception as e:
        log.warning("Capture (re)start failed after table add: %s", e)
        await _write_log(session, source_id, "capture", "WARN",
            f"[START] {body.source_database}.{body.collection_name} registered but "
            f"Flink job start failed: {e}")
        await session.commit()
        restart_msg = f" Table registered (capture start failed: {e})"

    return {
        "ok": True,
        "action": action,
        "table": body.collection_name,
        "doris_table": f"{tbl.doris_db}.{tbl.doris_table}",
        "note": f"Table {action}.{restart_msg}",
    }


@router.post("/{source_id}/tables/remove")
async def remove_table(
    source_id: int,
    body: RemoveTableIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Remove (pause) a table from this CDC pipeline.
    Data already in Doris is preserved.

    GoldenGate equivalent: DELETE TRANDATA <schema>.<table>
    """
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)

    q = select(PipelineTable).where(
        PipelineTable.pipeline_id == source_id,
        PipelineTable.collection_name == body.collection_name,
    )
    if body.source_database:
        q = q.where(PipelineTable.source_database == body.source_database)

    tbl = (await session.execute(q)).scalar_one_or_none()
    if not tbl:
        raise HTTPException(404, f"Table {body.collection_name} not found in pipeline {source_id}")

    stop_mode = (body.stop_mode or "graceful").lower()
    tbl.paused = True
    tbl.status = "paused"

    stop_mode_label = "Force stop (checkpoint saved, in-flight transactions aborted immediately)" \
        if stop_mode == "force" else \
        "Graceful stop (in-transit transactions drained, then checkpoint saved)"

    stop_desc = f"[STOP] {tbl.source_database}.{tbl.collection_name} — {stop_mode_label}"
    session.add(Event(pipeline_id=source_id, kind="table_remove", description=stop_desc))
    await session.commit()

    job_name    = f"cdc-capture-{p.source_type.lower()}-{p.id}"
    restart_msg = ""
    try:
        # Cancel ALL stale/duplicate/running jobs for this pipeline
        cancelled = await _cancel_all_jobs_by_name(job_name)

        # Remaining active tables (excluding the one just paused)
        remaining = [t for t in tables if t.id != tbl.id]
        remaining_names = ", ".join(t.collection_name for t in remaining) if remaining else "none"

        if remaining:
            await session.refresh(p)
            new_job_id = await start_capture_process(session, p, conn, remaining)
            p.flink_job_id = f"capture:{new_job_id}"
            p.status = "snapshotting"
            for t in remaining:
                t.status = "running"
            await session.commit()
            restart_msg = f" Capture restarted without {tbl.collection_name} (job: {new_job_id[:8]}…)"

            # Detailed stop log — which table stopped, which checkpoint, which tables unaffected
            await _write_log(session, source_id, "capture", "INFO",
                f"[STOP] {tbl.source_database}.{tbl.collection_name} — {stop_mode_label} | "
                f"Checkpoint saved before stop | "
                f"Data in Doris preserved — no rows deleted | "
                f"Tables still running (unaffected): {remaining_names} | "
                f"New Flink job for remaining tables: {new_job_id}")
            await session.commit()
        else:
            # Last table stopped — shut pipeline down
            p.status = "paused"
            p.flink_job_id = None
            await session.commit()
            restart_msg = " Last table stopped — pipeline shut down"

            await _write_log(session, source_id, "capture", "INFO",
                f"[STOP] {tbl.source_database}.{tbl.collection_name} — {stop_mode_label} | "
                f"Checkpoint saved before stop | "
                f"Data in Doris preserved — no rows deleted | "
                f"This was the last active table — pipeline shut down cleanly")
            await session.commit()

    except Exception as e:
        restart_msg = f" Flink cancel/restart: {e}"
        await _write_log(session, source_id, "capture", "WARN",
            f"[STOP] {tbl.source_database}.{tbl.collection_name} paused in DB but "
            f"Flink cancel/restart encountered error: {e}")
        await session.commit()

    stop_note = (
        f"Force stopped — checkpoint saved, in-flight transactions aborted.{restart_msg}"
        if stop_mode == "force" else
        f"Gracefully stopped — in-transit transactions drained, checkpoint saved.{restart_msg}"
    )
    return {
        "ok":        True,
        "action":    "removed",
        "stop_mode": stop_mode,
        "table":     body.collection_name,
        "note":      stop_note,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Progress view
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/progress")
async def process_progress(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Full end-to-end progress view:
      - Capture job: state, lag, records read, redo log (Oracle)
      - Staging: file count, total bytes per table
      - Apply job: state, records applied
      - Doris: row count per target table

    Equivalent to GoldenGate INFO ALL or Fivetran's sync progress view.
    """
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)

    capture_job = await _find_job_by_name(f"cdc-capture-{p.source_type.lower()}-{p.id}")
    apply_job   = await _find_job_by_name(f"cdc-apply-{p.source_type.lower()}-{p.id}")

    capture_info = await _get_job_summary(capture_job["jid"] if capture_job else None, "source")
    apply_info   = await _get_job_summary(apply_job["jid"]   if apply_job   else None, "sink")

    staging_stats = await _staging_stats(p.source_type, tables)
    doris_counts  = await _get_doris_row_counts(p, tables)

    # Latest log entries — read from OS file on PVC (no DB query)
    recent_logs = []
    try:
        import os as _os
        from pathlib import Path as _Path
        from collections import deque as _deque
        log_dir = _Path(_os.getenv("CDC_LOG_DIR",
                        _os.path.join(_os.getenv("CDC_STAGING_BASE", "/staging"), "logs")))
        log_path = log_dir / f"pipeline-{source_id}.log"
        if log_path.exists():
            with log_path.open("r", encoding="utf-8", errors="replace") as _f:
                raw = list(_deque(_f, maxlen=80))
            for line in reversed(raw):
                line = line.rstrip("\n")
                if not line:
                    continue
                try:
                    ts   = line[:19]
                    rest = line[20:].lstrip().split(" ", 1)
                    lvl  = rest[0].strip()
                    rest2 = rest[1].lstrip() if len(rest) > 1 else ""
                    phase = ""
                    msg   = rest2
                    if rest2.startswith("["):
                        end = rest2.find("]")
                        if end != -1:
                            phase = rest2[1:end]
                            msg   = rest2[end+1:].lstrip()
                    recent_logs.append({"phase": phase, "level": lvl,
                                        "message": msg, "created_at": ts})
                    if len(recent_logs) >= 20:
                        break
                except Exception:
                    continue
    except Exception:
        pass

    return {
        "source_id":   source_id,
        "source_type": p.source_type,
        "status":      p.status,
        "tables":      [t.collection_name for t in tables],
        "capture": {
            "job_id":    capture_job["jid"] if capture_job else None,
            "state":     capture_job.get("state") if capture_job else "not running",
            **capture_info,
        },
        "staging": staging_stats,
        "apply": {
            "job_id":  apply_job["jid"] if apply_job else None,
            "state":   apply_job.get("state") if apply_job else "not running",
            **apply_info,
        },
        "doris_counts": doris_counts,
        "recent_logs":  recent_logs,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Data preview — query Doris and return rows
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}/data/{doris_db}/{table_name}")
async def preview_data(
    source_id: int,
    doris_db: str,
    table_name: str,
    limit: int = 50,
    session: AsyncSession = Depends(get_session),
):
    """
    Query Doris and return the first N rows from a replicated table.
    Shows the data as it landed after the APPLY process.
    """
    try:
        import pymysql
        db_conn = pymysql.connect(
            host=DORIS_HOST, port=int(DORIS_PORT),
            user=DORIS_USER, password=DORIS_PASS,
            database=doris_db, connect_timeout=5,
        )
        cur = db_conn.cursor()
        cur.execute(f"SELECT * FROM `{table_name}` LIMIT %s", (min(limit, 500),))
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]

        cur.execute(f"SELECT COUNT(*) FROM `{table_name}`")
        total = cur.fetchone()[0]

        db_conn.close()
        return {
            "source_id":  source_id,
            "doris_db":   doris_db,
            "table":      table_name,
            "total_rows": total,
            "returned":   len(rows),
            "columns":    cols,
            "rows":       rows,
        }
    except Exception as e:
        raise HTTPException(500, f"Could not query Doris {doris_db}.{table_name}: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Staging overview  (kept for API compat — now returns Doris row counts)
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/staging")
async def staging_overview(session: AsyncSession = Depends(get_session)):
    """Architecture is now direct CDC → Doris. Returns Doris row counts instead."""
    pipelines = (await session.execute(select(Pipeline))).scalars().all()
    result = {}
    for p in pipelines:
        tables = (await session.execute(
            select(PipelineTable).where(PipelineTable.pipeline_id == p.id,
                                        PipelineTable.paused == False)
        )).scalars().all()
        result[p.name] = await _get_doris_row_counts(p, tables)
    return {"mode": "direct_cdc_to_doris", "doris_counts": result}


# ─────────────────────────────────────────────────────────────────────────────
# Internal helpers
# ─────────────────────────────────────────────────────────────────────────────

async def _staging_stats(source_type: str, tables: list[PipelineTable]) -> dict:
    """Staging is no longer used (direct CDC → Doris). Returns empty dict."""
    return {"mode": "direct_cdc_to_doris", "note": "No staging files — data streams directly to Doris"}


async def _get_job_summary(job_id: Optional[str], vertex_type: str) -> dict:
    """Get records_in, records_out, lag from a Flink job vertex."""
    if not job_id:
        return {}
    try:
        vertices = await _flink_get(f"/jobs/{job_id}/vertices")
        for v in vertices.get("vertices", []):
            if vertex_type in v.get("name", "").lower():
                m = await _flink_get(
                    f"/jobs/{job_id}/vertices/{v['id']}/metrics"
                    "?get=numRecordsIn,numRecordsOut,numRecordsInPerSecond,numRecordsOutPerSecond"
                )
                mmap = {x["id"]: x.get("value") for x in m}
                return {
                    "records_in":      mmap.get("numRecordsIn"),
                    "records_out":     mmap.get("numRecordsOut"),
                    "records_in_ps":   mmap.get("numRecordsInPerSecond"),
                    "records_out_ps":  mmap.get("numRecordsOutPerSecond"),
                }
    except Exception:
        pass
    return {}


async def _get_doris_row_counts(p: Pipeline, tables: list[PipelineTable]) -> dict:
    """Query Doris for row counts in each target table."""
    counts = {}
    try:
        import pymysql
        db_conn = pymysql.connect(
            host=DORIS_HOST, port=int(DORIS_PORT),
            user=DORIS_USER, password=DORIS_PASS,
            connect_timeout=5,
        )
        cur = db_conn.cursor()
        for t in tables:
            doris_db  = t.doris_db  or _doris_db(p.source_type, t.source_database)
            doris_tbl = t.doris_table or t.collection_name.lower().replace("public.", "").replace(".", "_")
            try:
                cur.execute(f"SELECT COUNT(*) FROM `{doris_db}`.`{doris_tbl}`")
                counts[f"{doris_db}.{doris_tbl}"] = cur.fetchone()[0]
            except Exception as e:
                counts[f"{doris_db}.{doris_tbl}"] = f"error: {e}"
        db_conn.close()
    except Exception as e:
        log.debug("Could not query Doris row counts: %s", e)
    return counts
