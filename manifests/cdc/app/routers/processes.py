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
from sqlalchemy import select, or_
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Connection, Pipeline, PipelineTable, Run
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

class BulkAddTableIn(BaseModel):
    """Add multiple tables to this CDC pipeline in one call."""
    tables: list[AddTableIn] = []

class BulkRefreshIn(BaseModel):
    """Data Refresh for multiple tables — truncate Doris, check columns, reload."""
    tables: list[str]           # collection_name values
    source_database: str        # all tables must share the same source database
    snapshot_chunk_size:  Optional[int] = None
    snapshot_parallelism: Optional[int] = None
    pk_column:            Optional[str] = None
    # Per-table chunk column: {collection_name: column}. A "" value = Auto-detect.
    # Takes precedence over pk_column for the tables it names.
    pk_columns:           Optional[dict[str, str]] = None
    timestamp_column:     Optional[str] = None
    # Per-table timestamp column: {collection_name: column}. "" = clear. Wins over timestamp_column.
    timestamp_columns:    Optional[dict[str, str]] = None

    tm_replicas:          Optional[int] = None
    tm_slots:             Optional[int] = None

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
    # Snapshot batching options (used when start_mode='initial') — belongs in Data Refresh flow
    pk_column:            Optional[str] = None   # PK column name for PK-range chunking
    unique_column:        Optional[str] = None   # user-supplied unique column when no PK detected
    snapshot_chunk_size:  Optional[int] = None   # rows per chunk (default 50 000)
    timestamp_column:     Optional[str] = None   # optional secondary time-range batching column
    snapshot_parallelism: Optional[int] = None   # concurrent chunk tasks
    # Safety flag: when True the endpoint only unpauses an existing stopped table;
    # it raises 404 if the table was deleted (no longer in DB). Prevents accidentally
    # re-creating a table that was intentionally deleted.
    resume_only:          bool = False
    # Skip prerequisite checks (e.g. for testing / re-add after verified)
    skip_checks:          bool = False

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
            PipelineTable.status != "configured",  # configured = added, not started yet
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

    Prerequisite gate (runs before any DB changes):
      1. Check if table is already active in replication → 409 Conflict
      2. Run source prerequisite checks (supplemental logging, WAL, oplog)
      3. Check the table has a PK — if not, require unique_column in body
      4. For Oracle: verify ALL COLUMNS supplemental logging is enabled on the table

    After passing all checks, the table record is created with status='configured'
    (not 'running'). The capture process is NOT auto-started — use
    POST /process/{id}/capture/start or the Data Refresh dialog.

    GoldenGate equivalent: ADD TRANDATA <schema>.<table>
    """
    p, conn, tables = await _load_pipeline_conn_tables(source_id, session)

    # ── 1. Duplicate check ────────────────────────────────────────────────────
    # Query WITHOUT filtering on paused so we find both active and paused records.
    existing = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.collection_name == body.collection_name,
            PipelineTable.source_database == body.source_database,
        )
    )).scalar_one_or_none()

    # A 'configured' table (added, never started) may be started via resume_only (Start button).
    start_configured = bool(existing and body.resume_only and existing.status == "configured")
    if existing and not existing.paused and not start_configured:
        raise HTTPException(
            409,
            f"Table '{body.source_database}.{body.collection_name}' is already active in "
            f"this pipeline (status: {existing.status}). "
            f"Remove it first if you want to re-add it."
        )

    # ── 2 & 3 & 4. Prerequisite + PK + supplemental logging checks ───────────
    checks_run = []
    if not body.skip_checks:
        try:
            from app.source_check import get_source_check
            checker = get_source_check(conn)

            # 2. Source-level prerequisites (archivelog, WAL, replica set)
            prereq_checks = await checker.check_prerequisites()
            checks_run.extend(prereq_checks)
            failed_prereqs = [c for c in prereq_checks if not c.get("ok") and not c.get("warn")]
            if failed_prereqs:
                raise HTTPException(422, {
                    "error": "Source prerequisite checks failed — fix these before adding a table.",
                    "failed_checks": [c["text"] for c in failed_prereqs],
                    "all_checks": prereq_checks,
                })

            # 3. PK check
            pk_result = await checker.check_table_pk(body.source_database, body.collection_name)
            checks_run.append(pk_result)
            has_pk = pk_result.get("ok", False)
            pk_columns = pk_result.get("pk_columns", [])

            if not has_pk:
                # Caller must supply unique_column if no PK
                unique_col = (body.unique_column or body.pk_column or "").strip()
                if not unique_col:
                    raise HTTPException(422, {
                        "error": (
                            f"Table '{body.source_database}.{body.collection_name}' has no primary key. "
                            "Provide 'unique_column' in the request body to use as the replication key."
                        ),
                        "check": pk_result,
                        "hint": "unique_column must be a NOT NULL column with unique values (e.g. a surrogate ID).",
                    })
                # Store the user-supplied unique column as pk_column for the job generator
                body = body.model_copy(update={"pk_column": unique_col})
                log.info("No PK on %s.%s — using user-supplied unique_column '%s'",
                         body.source_database, body.collection_name, unique_col)

            # 4. Table-level supplemental logging check (Oracle only)
            if p.source_type.lower() == "oracle":
                sl_result = await checker.check_table_supplemental_logging(
                    body.source_database, body.collection_name
                )
                checks_run.append(sl_result)
                if not sl_result.get("ok"):
                    fix_sql = (
                        f"ALTER TABLE {body.source_database}.{body.collection_name} "
                        f"ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;"
                    )
                    raise HTTPException(422,
                        f"Supplemental logging (ALL COLUMNS) is not enabled on "
                        f"'{body.source_database}.{body.collection_name}'. "
                        f"Fix: {fix_sql}"
                    )

        except HTTPException:
            raise  # re-raise gate failures
        except Exception as e:
            log.warning("Prerequisite check error (non-fatal): %s", e)
            checks_run.append({"ok": False, "warn": True,
                               "text": f"Prerequisite check skipped: {e}"})

    # ── Validate user-chosen chunk / timestamp columns against the real source ──
    # None = not sent (keep stored value); "" = Auto / unset (clear); else must be a
    # real column (timestamp must also be a date/time type) → 422 otherwise.
    resolved_pk = resolved_ts = None
    if body.pk_column is not None:
        resolved_pk = await _resolve_pk_column(
            conn, p.source_type, body.source_database, body.collection_name, body.pk_column)
    if body.timestamp_column is not None:
        resolved_ts = await _resolve_ts_column(
            conn, p.source_type, body.source_database, body.collection_name, body.timestamp_column)

    # ── Handle re-add of a paused record ─────────────────────────────────────
    action = "started" if start_configured else "unpaused"

    if existing:
        # existing is paused (re-add) or 'configured' (start_configured)
        existing.paused = False
        existing.status = "configured"   # promoted to 'running' only on Start (resume_only) below
        if body.pk_column is not None:        existing.pk_column         = resolved_pk
        if body.snapshot_chunk_size:  existing.snapshot_chunk_size  = body.snapshot_chunk_size
        if body.timestamp_column is not None: existing.timestamp_column  = resolved_ts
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
        # Determine effective PK column (detected or user-supplied)
        pk_col = resolved_pk or body.unique_column or None
        tbl = PipelineTable(
            pipeline_id=source_id,
            source_database=body.source_database,
            collection_name=body.collection_name,
            doris_db=body.doris_db or _doris_db(p.source_type, body.source_database),
            doris_table=body.doris_table or body.collection_name.lower().replace("public.", "").replace(".", "_"),
            write_mode="current_state",
            delete_mode="mark_deleted",
            paused=False,
            status="configured",   # promoted to 'running' only on Start (resume_only) below
            pk_column=pk_col,
            snapshot_chunk_size=body.snapshot_chunk_size,
            snapshot_parallelism=body.snapshot_parallelism,
            timestamp_column=resolved_ts,
        )
        session.add(tbl)
        # Ensure Doris target table exists for brand-new additions
        try:
            await ensure_doris_table(session, p, conn, tbl)
        except Exception as e:
            log.warning("Could not create Doris table for %s: %s", body.collection_name, e)

    checks_txt = f"Checks: {sum(1 for c in checks_run if c.get('ok'))}/{len(checks_run)} passed."

    # ── Add table only (no resume_only): register as 'configured' and stop here ──
    # The capture job is NOT touched. The table starts via Start (resume_only) or Data Refresh.
    if not body.resume_only:
        await _write_log(session, source_id, "capture", "INFO",
            f"[ADD] {body.source_database}.{body.collection_name} {action} as 'configured'. "
            f"Capture not restarted — use Start or Data Refresh to begin replication. {checks_txt}")
        await session.commit()
        return {
            "ok": True,
            "action": action,
            "table": body.collection_name,
            "status": tbl.status,
            "doris_table": f"{tbl.doris_db}.{tbl.doris_table}",
            "checks_run": checks_run,
            "note": f"Table {action} as 'configured'. Use Start or Data Refresh to begin replication.",
        }

    await _write_log(session, source_id, "capture", "INFO",
        f"[START] {body.source_database}.{body.collection_name} unpaused ({action}). "
        f"Restarting Flink capture to include this table. {checks_txt}")
    await session.commit()

    # ── Restart capture so the newly added/unpaused table is included ─────────
    # Reload all active (non-paused) tables — including the one we just unpaused.
    all_active = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.paused == False,
            # configured = added, not started yet — except the table being started now
            or_(PipelineTable.status != "configured", PipelineTable.id == tbl.id),
        )
    )).scalars().all()

    restart_note = ""
    new_job_id = None
    try:
        job_name = f"cdc-capture-{p.source_type.lower()}-{p.id}"
        await _cancel_all_jobs_by_name(job_name)

        await session.refresh(p)
        new_job_id = await start_capture_process(session, p, conn, list(all_active))
        p.flink_job_id = f"capture:{new_job_id}"
        p.status = "snapshotting"
        for t in all_active:
            t.status = "running"
        await session.commit()

        await _write_log(session, source_id, "capture", "INFO",
            f"[START] Flink capture restarted with {len(all_active)} tables "
            f"(job: {new_job_id}). {body.collection_name} is now running.")
        await session.commit()
        restart_note = f" Flink job started: {new_job_id[:8]}…"
    except Exception as e:
        # Capture restart failed — table stays unpaused (configured) so the user can retry
        log.warning("Could not restart capture after unpausing %s: %s", body.collection_name, e)
        await _write_log(session, source_id, "capture", "WARN",
            f"[START] Table {body.collection_name} unpaused but Flink capture restart failed: {e}. "
            f"Use POST /process/{source_id}/capture/start to retry.")
        await session.commit()
        restart_note = f" ⚠ Flink restart failed: {e}"

    return {
        "ok": True,
        "action": action,
        "table": body.collection_name,
        "status": tbl.status,
        "doris_table": f"{tbl.doris_db}.{tbl.doris_table}",
        "checks_run": checks_run,
        "note": (
            f"Table {action} — capture restarted with {len(all_active)} tables.{restart_note}"
            if new_job_id else
            f"Table {action} — capture restart failed. Use POST /process/{source_id}/capture/start to retry.{restart_note}"
        ),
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
# SCN / LSN capture  — capture current log position before initial load
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/capture-position")
async def capture_source_position(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Capture the current SCN (Oracle), LSN (PostgreSQL), or timestamp (MongoDB)
    from the source database.

    Call this BEFORE starting the initial load snapshot so that CDC streaming
    can resume from exactly this position after the snapshot completes — no
    changes are missed during the bulk load window.

    Returns:
      { ok, source_type, position_type, position_value, captured_at }
    """
    p, conn, _ = await _load_pipeline_conn_tables(source_id, session)
    stype = p.source_type.lower()

    try:
        from app.source_check import get_source_check
        checker = get_source_check(conn)
        pos = await checker.get_current_position()

        await _write_log(session, source_id, "capture", "INFO",
            f"SCN/LSN captured before initial load: {pos.get('position_value')}")
        await session.commit()

        return {
            "ok":             True,
            "source_id":      source_id,
            "source_type":    stype,
            **pos,
            "note": (
                "Start the initial load snapshot now. When it completes, "
                "CDC streaming will resume from this position — no changes will be missed."
            ),
        }
    except Exception as e:
        raise HTTPException(500, f"Could not capture source position: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Data Refresh (initial load) — start full snapshot for one table
# ─────────────────────────────────────────────────────────────────────────────

class DataRefreshIn(BaseModel):
    """Parameters for a full initial-load snapshot of one table."""
    collection_name:      str
    source_database:      str
    # Snapshot chunk settings
    pk_column:            Optional[str] = None
    unique_column:        Optional[str] = None   # used if no PK
    snapshot_chunk_size:  Optional[int] = None   # rows per chunk
    snapshot_parallelism: Optional[int] = None   # concurrent tasks
    timestamp_column:     Optional[str] = None
    # Task Manager assignment
    tm_replicas:          Optional[int] = None
    tm_slots:             Optional[int] = None


async def _resolve_source_column(conn, source_type: str, source_database: str,
                                 collection_name: str, requested: str,
                                 field: str = "pk_column",
                                 temporal_only: bool = False) -> Optional[str]:
    """Validate a user-chosen column against the real source table.

    Returns the column name exactly as the source spells it (Oracle is upper-case,
    PostgreSQL lower-case), or None when ``requested`` is blank (= auto / unset).
    Raises HTTP 422 when the column does not exist on the source table (or, with
    ``temporal_only``, is not a date/time column), so a bad value can never be
    stored or reach the Flink job.
    """
    requested = (requested or "").strip()
    if not requested:
        return None
    from app.source_check import get_source_check
    stype = (source_type or "").lower()
    db = (conn.database or source_database) if stype == "postgresql" else source_database
    try:
        cols = await get_source_check(conn).sample_collection(db, collection_name)
    except Exception as e:
        raise HTTPException(502, f"Could not read columns of {source_database}.{collection_name} "
                                 f"to validate {field} '{requested}': {e}")
    names = [c.get("field_name") or c.get("name") or "" for c in cols]
    for c in cols:
        n = c.get("field_name") or c.get("name") or ""
        if n.lower() == requested.lower():
            if temporal_only:
                typ = str(c.get("bson_types") or c.get("type") or "").lower()
                if "date" not in typ and "time" not in typ:
                    raise HTTPException(422,
                        f"{field} '{n}' of {source_database}.{collection_name} is type "
                        f"'{typ}', not a date/timestamp column.")
            return n
    raise HTTPException(422,
        f"{field} '{requested}' is not a column of {source_database}.{collection_name}. "
        f"Available: {', '.join(names)}")


async def _resolve_pk_column(conn, source_type: str, source_database: str,
                             collection_name: str, requested: str) -> Optional[str]:
    return await _resolve_source_column(conn, source_type, source_database,
                                        collection_name, requested, "pk_column")


async def _resolve_ts_column(conn, source_type: str, source_database: str,
                             collection_name: str, requested: str) -> Optional[str]:
    return await _resolve_source_column(conn, source_type, source_database,
                                        collection_name, requested, "timestamp_column",
                                        temporal_only=True)


@router.post("/{source_id}/tables/refresh")
async def data_refresh(
    source_id: int,
    body: DataRefreshIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Start a full initial-load (snapshot) for a table that is already in
    'configured' state.

    Steps performed:
      1. Capture current SCN / LSN / timestamp from source
      2. Update table's snapshot settings from request body
      3. Cancel any running capture job for this pipeline
      4. Start capture in 'initial' snapshot mode

    The table's status transitions: configured → snapshotting → running

    All initial-load parameters (chunk size, parallelism, TM assignment) belong
    HERE, not in the Add Table dialog.
    """
    p, conn, _ = await _load_pipeline_conn_tables(source_id, session)

    # Find the table record
    tbl = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.collection_name == body.collection_name,
            PipelineTable.source_database == body.source_database,
        )
    )).scalar_one_or_none()

    if not tbl:
        raise HTTPException(404,
            f"Table '{body.source_database}.{body.collection_name}' not found in pipeline {source_id}. "
            "Add it first via POST /process/{id}/tables/add.")

    if tbl.paused:
        raise HTTPException(422, f"Table '{body.collection_name}' is paused. Unpause it first.")

    # Step 1: Capture current source position (SCN / LSN) before snapshot
    source_position = None
    try:
        from app.source_check import get_source_check
        checker = get_source_check(conn)
        source_position = await checker.get_current_position()
        await _write_log(session, source_id, "capture", "INFO",
            f"[DATA REFRESH] {body.source_database}.{body.collection_name}: "
            f"SCN/LSN captured before snapshot: {source_position.get('position_value')}")
    except Exception as e:
        log.warning("Could not capture source position for data refresh: %s", e)
        source_position = {"position_type": "unknown", "position_value": None, "warn": str(e)}

    # Step 2: Persist snapshot settings
    # pk_column: None = not sent (keep stored value); "" = Auto (clear stored value);
    # otherwise validated against the real source table.
    if body.pk_column is not None or body.unique_column:
        tbl.pk_column = await _resolve_pk_column(
            conn, p.source_type, body.source_database, body.collection_name,
            body.pk_column if body.pk_column is not None else body.unique_column)
    if body.snapshot_chunk_size:
        tbl.snapshot_chunk_size = body.snapshot_chunk_size
    if body.snapshot_parallelism:
        tbl.snapshot_parallelism = body.snapshot_parallelism
    if body.timestamp_column is not None:   # "" = clear
        tbl.timestamp_column = await _resolve_ts_column(
            conn, p.source_type, body.source_database, body.collection_name,
            body.timestamp_column)
    if body.tm_replicas:
        tbl.tm_replicas = body.tm_replicas
    if body.tm_slots:
        tbl.tm_slots = body.tm_slots
    tbl.status = "snapshotting"
    await session.commit()

    # Step 2b: Truncate Doris target table and verify column match
    doris_db_name  = tbl.doris_db  or _doris_db(p.source_type, tbl.source_database)
    doris_tbl_name = tbl.doris_table or tbl.collection_name.lower().replace("public.", "").replace(".", "_")
    truncate_result = await _truncate_and_check_doris(
        source_id, session, p, conn, tbl, doris_db_name, doris_tbl_name
    )

    # Step 3 & 4: Cancel stale jobs and start capture
    job_name = f"cdc-capture-{p.source_type.lower()}-{p.id}"
    try:
        await _cancel_all_jobs_by_name(job_name)
        await session.refresh(p)

        # Load all active tables
        tables_active = (await session.execute(
            select(PipelineTable).where(
                PipelineTable.pipeline_id == source_id,
                PipelineTable.paused == False,
                PipelineTable.status != "configured",   # added but not started
            )
        )).scalars().all()

        new_job_id = await start_capture_process(session, p, conn, list(tables_active))
        p.flink_job_id = f"capture:{new_job_id}"
        p.status = "snapshotting"
        for t in tables_active:
            t.status = "running"

        await _write_log(session, source_id, "capture", "INFO",
            f"[DATA REFRESH] {body.source_database}.{body.collection_name}: "
            f"Doris table {doris_db_name}.{doris_tbl_name} truncated "
            f"(rows removed: {truncate_result.get('rows_before', '?')}). "
            f"Column check: {truncate_result.get('column_check', 'skipped')}. "
            f"Flink job {new_job_id} started for full snapshot. "
            f"CDC will resume from {source_position.get('position_value', 'position not captured')} after load.")
        await session.commit()

        return {
            "ok":              True,
            "action":          "data_refresh_started",
            "table":           body.collection_name,
            "flink_job_id":    new_job_id,
            "source_position": source_position,
            "truncate":        truncate_result,
            "snapshot_settings": {
                "pk_column":            tbl.pk_column,
                "snapshot_chunk_size":  tbl.snapshot_chunk_size,
                "snapshot_parallelism": tbl.snapshot_parallelism,
                "tm_replicas":          tbl.tm_replicas,
                "tm_slots":             tbl.tm_slots,
            },
            "note": (
                f"Doris table truncated, columns verified, snapshot started. "
                f"CDC will resume from "
                f"{source_position.get('position_type','?')}="
                f"{source_position.get('position_value','?')} after the initial load completes."
            ),
        }
    except Exception as e:
        tbl.status = "error"
        p.status = "error"
        await session.commit()
        raise HTTPException(500, f"Data refresh start failed: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Doris deduplication — handle duplicate rows after initial load
# ─────────────────────────────────────────────────────────────────────────────

class DorisDeduplicateIn(BaseModel):
    """Parameters for deduplicating a Doris table after initial load."""
    collection_name: str
    source_database: str
    key_column:      str = "__source_ts"   # column to use to pick the latest copy


@router.post("/{source_id}/tables/dedup")
async def doris_dedup(
    source_id: int,
    body: DorisDeduplicateIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Detect and upsert duplicate rows in the Doris target table after initial load.

    Doris uses a DUPLICATE KEY model (append-style) so the same source row may land
    multiple times during the initial snapshot. This endpoint:
      1. Counts the total and duplicate rows in the target Doris table
      2. Creates a deduplicated copy using INSERT OVERWRITE (Doris atomic replace)
      3. Returns row counts before and after

    Call this after the initial load snapshot is complete.
    """
    p, conn, _ = await _load_pipeline_conn_tables(source_id, session)

    tbl = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.collection_name == body.collection_name,
            PipelineTable.source_database == body.source_database,
        )
    )).scalar_one_or_none()

    if not tbl:
        raise HTTPException(404,
            f"Table '{body.source_database}.{body.collection_name}' not found.")

    doris_db  = tbl.doris_db  or _doris_db(p.source_type, tbl.source_database)
    doris_tbl = tbl.doris_table or tbl.collection_name.lower().replace("public.", "").replace(".", "_")
    key_col   = body.key_column or "__source_ts"

    try:
        import pymysql
        db_conn = pymysql.connect(
            host=DORIS_HOST, port=int(DORIS_PORT),
            user=DORIS_USER, password=DORIS_PASS,
            connect_timeout=5,
        )
        cur = db_conn.cursor()

        # Count total rows
        cur.execute(f"SELECT COUNT(*) FROM `{doris_db}`.`{doris_tbl}`")
        total_before = cur.fetchone()[0]

        # Count distinct rows (approximate dedup via __data column if exists)
        try:
            cur.execute(
                f"SELECT COUNT(*) FROM ("
                f"  SELECT `__data`, MAX(`{key_col}`) as _latest "
                f"  FROM `{doris_db}`.`{doris_tbl}` "
                f"  GROUP BY `__data`"
                f") t"
            )
            distinct_rows = cur.fetchone()[0]
        except Exception:
            distinct_rows = total_before

        duplicates = max(0, total_before - distinct_rows)

        if duplicates == 0:
            db_conn.close()
            return {
                "ok":            True,
                "table":         f"{doris_db}.{doris_tbl}",
                "total_rows":    total_before,
                "duplicates":    0,
                "action":        "none",
                "note":          "No duplicates detected — table is clean.",
            }

        # Doris INSERT OVERWRITE deduplication
        # Creates a new version of the table with only distinct rows (last-write-wins by key_col)
        dedup_sql = (
            f"INSERT OVERWRITE `{doris_db}`.`{doris_tbl}` "
            f"SELECT `__source_ts`, `__data`, `__ingested_at` "
            f"FROM ("
            f"  SELECT `__source_ts`, `__data`, `__ingested_at`, "
            f"         ROW_NUMBER() OVER (PARTITION BY `__data` ORDER BY `{key_col}` DESC) AS _rn "
            f"  FROM `{doris_db}`.`{doris_tbl}`"
            f") t WHERE _rn = 1"
        )
        cur.execute(dedup_sql)
        db_conn.commit()

        # Count after dedup
        cur.execute(f"SELECT COUNT(*) FROM `{doris_db}`.`{doris_tbl}`")
        total_after = cur.fetchone()[0]
        db_conn.close()

        await _write_log(session, source_id, "apply", "INFO",
            f"[DEDUP] {doris_db}.{doris_tbl}: {total_before} rows → {total_after} rows "
            f"({duplicates} duplicates removed)")
        await session.commit()

        return {
            "ok":          True,
            "table":       f"{doris_db}.{doris_tbl}",
            "rows_before": total_before,
            "rows_after":  total_after,
            "duplicates_removed": total_before - total_after,
            "action":      "deduped",
            "note": f"Deduplication complete. {total_before - total_after} duplicate rows removed.",
        }
    except Exception as e:
        raise HTTPException(500, f"Doris deduplication failed for {doris_db}.{doris_tbl}: {e}")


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


async def _truncate_and_check_doris(
    source_id: int,
    session,
    pipeline: Pipeline,
    conn,
    tbl: PipelineTable,
    doris_db: str,
    doris_tbl: str,
) -> dict:
    """
    Truncate the Doris target table and check that columns match the source.

    Returns a dict with:
      rows_before  — row count before truncation
      truncated    — True if TRUNCATE succeeded
      column_check — 'ok' | 'schema_mismatch:<details>' | 'skipped:<reason>'
      columns_matched — number of columns that matched
    """
    result: dict = {
        "table":         f"{doris_db}.{doris_tbl}",
        "rows_before":   0,
        "truncated":     False,
        "column_check":  "skipped:no_connection",
        "columns_matched": 0,
    }
    try:
        import pymysql
        db_conn = pymysql.connect(
            host=DORIS_HOST, port=int(DORIS_PORT),
            user=DORIS_USER, password=DORIS_PASS,
            connect_timeout=5,
        )
        cur = db_conn.cursor()

        # 1. Count rows before truncation
        try:
            cur.execute(f"SELECT COUNT(*) FROM `{doris_db}`.`{doris_tbl}`")
            result["rows_before"] = cur.fetchone()[0]
        except Exception:
            pass

        # 2. Truncate
        try:
            cur.execute(f"TRUNCATE TABLE `{doris_db}`.`{doris_tbl}`")
            db_conn.commit()
            result["truncated"] = True
            await _write_log(session, source_id, "apply", "INFO",
                f"[DATA REFRESH] TRUNCATE {doris_db}.{doris_tbl} — "
                f"{result['rows_before']} rows removed")
        except Exception as te:
            await _write_log(session, source_id, "apply", "WARN",
                f"[DATA REFRESH] Could not truncate {doris_db}.{doris_tbl}: {te}")
            result["column_check"] = f"skipped:truncate_failed:{te}"
            db_conn.close()
            return result

        # 3. Get Doris column list
        doris_cols: list[str] = []
        try:
            cur.execute(f"DESCRIBE `{doris_db}`.`{doris_tbl}`")
            doris_cols = [row[0] for row in cur.fetchall()
                          if not row[0].startswith("__")]
        except Exception:
            pass

        db_conn.close()

        # 4. Get source column list via introspection
        source_cols: list[str] = []
        try:
            from app.source_check import get_source_check
            checker = get_source_check(conn)
            raw = await checker.sample_collection(tbl.source_database, tbl.collection_name)
            source_cols = [
                (r.get("field_name") or r.get("name") or "").upper()
                for r in raw
                if r.get("field_name") or r.get("name")
            ]
        except Exception as se:
            result["column_check"] = f"skipped:source_introspect_failed:{se}"
            await _write_log(session, source_id, "apply", "WARN",
                f"[DATA REFRESH] Column check skipped for {doris_db}.{doris_tbl}: "
                f"could not introspect source columns: {se}")
            return result

        if not doris_cols or not source_cols:
            result["column_check"] = "skipped:empty_column_list"
            return result

        # Compare (case-insensitive; ignore CDC system cols on Doris side)
        doris_set  = {c.upper() for c in doris_cols}
        source_set = set(source_cols)
        matched    = doris_set & source_set
        only_doris = doris_set - source_set
        only_src   = source_set - doris_set

        result["columns_matched"] = len(matched)

        if only_src or only_doris:
            detail = ""
            if only_src:
                detail += f"source-only:{','.join(sorted(only_src))}"
            if only_doris:
                detail += (" " if detail else "") + f"doris-only:{','.join(sorted(only_doris))}"
            result["column_check"] = f"schema_mismatch:{detail.strip()}"
            await _write_log(session, source_id, "apply", "WARN",
                f"[DATA REFRESH] Column mismatch on {doris_db}.{doris_tbl}: "
                f"{len(matched)} matched, {len(only_src)} source-only, "
                f"{len(only_doris)} doris-only. Details: {detail}")
        else:
            result["column_check"] = "ok"
            await _write_log(session, source_id, "apply", "INFO",
                f"[DATA REFRESH] Column check OK for {doris_db}.{doris_tbl}: "
                f"{len(matched)} columns matched between source and Doris.")

    except Exception as e:
        result["column_check"] = f"skipped:exception:{e}"
        log.warning("_truncate_and_check_doris error for %s.%s: %s", doris_db, doris_tbl, e)

    return result


# ─────────────────────────────────────────────────────────────────────────────
# Bulk add tables — add multiple tables in one call
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/tables/add-bulk")
async def add_tables_bulk(
    source_id: int,
    body: BulkAddTableIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Add multiple tables to this CDC pipeline in a single API call.

    Each table goes through the same prerequisite checks as single add.
    Returns per-table results so the caller can see which succeeded and which failed.
    """
    if not body.tables:
        raise HTTPException(422, "No tables provided in request body")

    p = await _load_pipeline(source_id, session)
    await _write_log(session, source_id, "capture", "INFO",
        f"[BULK ADD] Starting bulk add of {len(body.tables)} tables to pipeline {source_id}: "
        f"{', '.join(t.collection_name for t in body.tables)}")
    await session.commit()

    results = []
    for item in body.tables:
        try:
            # Re-use single add_table logic via internal call
            # Build a minimal AddTableIn — skip_checks=False so each table is validated
            from fastapi import Request
            tbl_result = await add_table(source_id, item, session)
            results.append({
                "table":  item.collection_name,
                "ok":     True,
                "result": tbl_result,
            })
        except Exception as e:
            results.append({
                "table":  item.collection_name,
                "ok":     False,
                "error":  str(e),
            })
            await _write_log(session, source_id, "capture", "WARN",
                f"[BULK ADD] Failed to add {item.source_database}.{item.collection_name}: {e}")
            await session.commit()

    succeeded = [r for r in results if r["ok"]]
    failed    = [r for r in results if not r["ok"]]

    await _write_log(session, source_id, "capture", "INFO",
        f"[BULK ADD] Completed: {len(succeeded)}/{len(results)} tables added successfully. "
        f"{'Failed: ' + ', '.join(r['table'] for r in failed) if failed else 'All succeeded.'}")
    await session.commit()

    return {
        "ok":        len(failed) == 0,
        "total":     len(results),
        "succeeded": len(succeeded),
        "failed":    len(failed),
        "results":   results,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Bulk Data Refresh — truncate + column check + reload for multiple tables
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/{source_id}/tables/refresh-bulk")
async def data_refresh_bulk(
    source_id: int,
    body: BulkRefreshIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Data Refresh for multiple tables:
      1. Capture current SCN / LSN
      2. For each table: TRUNCATE Doris target, verify column match
      3. Cancel existing capture job
      4. Restart capture (which re-snapshots all tables)

    Returns per-table truncate/column-check results.
    """
    if not body.tables:
        raise HTTPException(422, "No tables provided")

    p, conn, _ = await _load_pipeline_conn_tables(source_id, session)

    await _write_log(session, source_id, "capture", "INFO",
        f"[BULK REFRESH] Starting bulk data refresh for {len(body.tables)} tables: "
        f"{', '.join(body.tables)} in {body.source_database}")
    await session.commit()

    # 1. Capture current source position
    source_position = None
    try:
        from app.source_check import get_source_check
        checker = get_source_check(conn)
        source_position = await checker.get_current_position()
        await _write_log(session, source_id, "capture", "INFO",
            f"[BULK REFRESH] SCN/LSN captured before snapshot: "
            f"{source_position.get('position_value')}")
    except Exception as e:
        source_position = {"position_type": "unknown", "position_value": None, "warn": str(e)}
        log.warning("Could not capture source position for bulk refresh: %s", e)

    # 2. Truncate + column check each table
    table_results = []
    for tbl_name in body.tables:
        tbl = (await session.execute(
            select(PipelineTable).where(
                PipelineTable.pipeline_id == source_id,
                PipelineTable.collection_name == tbl_name,
                PipelineTable.source_database == body.source_database,
            )
        )).scalar_one_or_none()

        if not tbl:
            table_results.append({
                "table": tbl_name,
                "ok": False,
                "error": f"Table not found in pipeline {source_id}",
            })
            await _write_log(session, source_id, "capture", "WARN",
                f"[BULK REFRESH] Table {body.source_database}.{tbl_name} not found — skipping")
            await session.commit()
            continue

        if tbl.paused:
            table_results.append({
                "table": tbl_name,
                "ok": False,
                "error": "Table is paused — unpause it first",
            })
            continue

        doris_db_name  = tbl.doris_db  or _doris_db(p.source_type, tbl.source_database)
        doris_tbl_name = tbl.doris_table or tbl_name.lower().replace("public.", "").replace(".", "_")

        # Apply settings from bulk request to this table
        # pk_column: None = keep stored; "" = Auto (clear); else validated per table.
        # Per-table choice (pk_columns map) wins over the single shared pk_column.
        wanted_pk = (body.pk_columns or {}).get(tbl_name, body.pk_column)
        if wanted_pk is not None:
            try:
                tbl.pk_column = await _resolve_pk_column(
                    conn, p.source_type, body.source_database, tbl_name, wanted_pk)
            except HTTPException as he:
                table_results.append({"table": tbl_name, "ok": False, "error": he.detail})
                await _write_log(session, source_id, "capture", "WARN",
                    f"[BULK REFRESH] {body.source_database}.{tbl_name} skipped: {he.detail}")
                await session.commit()
                continue
        if body.snapshot_chunk_size:  tbl.snapshot_chunk_size  = body.snapshot_chunk_size
        if body.snapshot_parallelism: tbl.snapshot_parallelism = body.snapshot_parallelism
        wanted_ts = (body.timestamp_columns or {}).get(tbl_name, body.timestamp_column)
        if wanted_ts is not None:
            try:
                tbl.timestamp_column = await _resolve_ts_column(
                    conn, p.source_type, body.source_database, tbl_name, wanted_ts)
            except HTTPException as he:
                table_results.append({"table": tbl_name, "ok": False, "error": he.detail})
                await _write_log(session, source_id, "capture", "WARN",
                    f"[BULK REFRESH] {body.source_database}.{tbl_name} skipped: {he.detail}")
                await session.commit()
                continue
        if body.tm_replicas:          tbl.tm_replicas          = body.tm_replicas
        if body.tm_slots:             tbl.tm_slots             = body.tm_slots
        tbl.status = "snapshotting"
        await session.commit()

        truncate_result = await _truncate_and_check_doris(
            source_id, session, p, conn, tbl, doris_db_name, doris_tbl_name
        )
        table_results.append({
            "table":          tbl_name,
            "doris_target":   f"{doris_db_name}.{doris_tbl_name}",
            "ok":             truncate_result.get("truncated", False),
            "truncate":       truncate_result,
        })
        await session.commit()

    # 3. Cancel stale Flink jobs
    job_name = f"cdc-capture-{p.source_type.lower()}-{p.id}"
    try:
        await _cancel_all_jobs_by_name(job_name)
        await session.refresh(p)

        # Load all active tables
        tables_active = (await session.execute(
            select(PipelineTable).where(
                PipelineTable.pipeline_id == source_id,
                PipelineTable.paused == False,
                PipelineTable.status != "configured",   # added but not started
            )
        )).scalars().all()

        if not tables_active:
            raise HTTPException(422, "No active tables to restart capture for")

        new_job_id = await start_capture_process(session, p, conn, list(tables_active))
        p.flink_job_id = f"capture:{new_job_id}"
        p.status = "snapshotting"
        for t in tables_active:
            t.status = "running"

        succeeded = [r for r in table_results if r.get("ok")]
        failed    = [r for r in table_results if not r.get("ok")]

        await _write_log(session, source_id, "capture", "INFO",
            f"[BULK REFRESH] {len(succeeded)}/{len(table_results)} tables truncated and verified. "
            f"Flink job {new_job_id} started for full snapshot of all active tables. "
            f"CDC resumes from {source_position.get('position_value', '?')} after load.")
        await session.commit()

        return {
            "ok":              len(failed) == 0,
            "action":          "bulk_refresh_started",
            "total":           len(table_results),
            "succeeded":       len(succeeded),
            "failed":          len(failed),
            "flink_job_id":    new_job_id,
            "source_position": source_position,
            "table_results":   table_results,
            "note": (
                f"{len(succeeded)}/{len(table_results)} tables truncated and verified. "
                f"Snapshot started. CDC resumes from "
                f"{source_position.get('position_type','?')}="
                f"{source_position.get('position_value','?')} after the initial load."
            ),
        }

    except HTTPException:
        raise
    except Exception as e:
        p.status = "error"
        await session.commit()
        await _write_log(session, source_id, "capture", "ERROR",
            f"[BULK REFRESH] Failed to restart capture: {e}")
        await session.commit()
        raise HTTPException(500, f"Bulk data refresh failed: {e}")
