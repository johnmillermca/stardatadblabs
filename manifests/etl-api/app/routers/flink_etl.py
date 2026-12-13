"""
Flink ETL canvas job router.

POST   /api/etl/flink/jobs              create job + generate SQL
GET    /api/etl/flink/jobs              list all with live Flink status
GET    /api/etl/flink/jobs/{id}         detail
PUT    /api/etl/flink/jobs/{id}         update canvas nodes
GET    /api/etl/flink/jobs/{id}/sql     return generated SQL
POST   /api/etl/flink/jobs/{id}/start   submit to Flink SQL Gateway
POST   /api/etl/flink/jobs/{id}/stop    cancel Flink job
DELETE /api/etl/flink/jobs/{id}         cancel + delete
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
from datetime import datetime
from typing import AsyncGenerator

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import doris_client as dc, flink_client as fc
from app.database import get_session
from app.models import FlinkJob, SourceConnection
from app.routers.connections import _conn_to_meta
from app.schemas import FlinkJobCreate, FlinkJobOut, FlinkJobStart, FlinkJobStop, FlinkJobUpdate
from app.sql_generator import generate_canvas_sql

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/flink", tags=["flink-etl"])


# ─── helpers ─────────────────────────────────────────────────

def _job_out(j: FlinkJob) -> FlinkJobOut:
    return FlinkJobOut(
        id=j.id,
        name=j.name,
        src_type=j.src_type,
        src_table=j.src_table,
        target_table=j.target_table,
        target_db=j.target_db,
        table_type=j.table_type,
        canvas_nodes=json.loads(j.canvas_nodes_json or "[]"),
        canvas_edges=json.loads(j.canvas_edges_json or "[]"),
        generated_sql=j.generated_sql,
        flink_job_id=j.flink_job_id,
        savepoint_path=j.savepoint_path,
        status=j.status,
        throughput=j.throughput,
        error_msg=j.error_msg,
        created_at=j.created_at,
        updated_at=j.updated_at,
        src_pks=json.loads(j.src_pks_json or '["id"]'),
    )


async def _get_or_404(session: AsyncSession, job_id: int) -> FlinkJob:
    j = await session.get(FlinkJob, job_id)
    if not j:
        raise HTTPException(404, f"Flink job {job_id} not found")
    return j


async def _resolve_src_columns(
    src_table: str,
    connection: SourceConnection,
) -> tuple[list[dict], list[str]]:
    """
    Introspect columns and PKs for the source table using the catalog/schema
    from the given source connection.  Requires a valid SourceConnection.
    """
    meta = _conn_to_meta(connection)
    try:
        cols = await dc.describe_table(meta["catalog"], meta["schema"], src_table)
        pks = [c["name"] for c in cols if c.get("key")] or ([cols[0]["name"]] if cols else ["id"])
        return cols, pks
    except Exception as exc:
        log.warning("Column introspection failed for %s via %s: %s", src_table, connection.name, exc)
        return [
            {"name": "id", "type": "BIGINT", "nullable": False, "key": True},
            {"name": "created_at", "type": "TIMESTAMP", "nullable": True, "key": False},
        ], ["id"]


def _build_sql(j: FlinkJob, conn=None) -> str:
    """Regenerate Flink SQL from stored canvas state."""
    nodes = json.loads(j.canvas_nodes_json or "[]")
    edges = json.loads(j.canvas_edges_json or "[]")
    cols = json.loads(j.src_columns_json or "[]")
    pks = json.loads(j.src_pks_json or '["id"]')
    return generate_canvas_sql(
        job_name=j.name,
        nodes=nodes,
        edges=edges,
        target_table=j.target_table,
        table_type=j.table_type,
        src_columns=cols,
        src_pks=pks,
        conn=conn,
    )


async def _try_resolve_unknown_job_id(j: FlinkJob, session: AsyncSession) -> None:
    """
    Self-healing: when flink_job_id is 'unknown' but status is 'running',
    search /jobs/overview for a job whose name contains the target table name
    and persist the real ID.  Also updates throughput if the job is RUNNING.

    Called from get_job() and list_jobs() on every detail fetch so any job
    that ended up with 'unknown' (e.g. because Oracle CDC took >15 s to init)
    is automatically repaired on the next UI poll without a manual restart.
    """
    if j.flink_job_id != "unknown" or j.status != "running":
        return
    try:
        all_jobs = await fc.list_jobs()
        target = j.target_table.lower()
        candidates = [
            jj for jj in all_jobs
            if jj.get("state") in ("RUNNING", "INITIALIZING", "CREATED")
            and target in jj.get("name", "").lower()
        ]
        if not candidates:
            return
        candidates.sort(key=lambda jj: jj.get("start-time", 0), reverse=True)
        real_id = candidates[0].get("jid", "")
        if real_id and real_id != "unknown":
            log.info(
                "Self-healed flink_job_id for job %d: 'unknown' → %s (target=%s)",
                j.id, real_id, j.target_table,
            )
            j.flink_job_id = real_id
            j.updated_at = datetime.utcnow()
            # Also refresh throughput if already RUNNING
            if candidates[0].get("state") == "RUNNING":
                try:
                    metrics = await fc.get_job_metrics(real_id)
                    rps = metrics.get("records_per_second", 0)
                    j.throughput = f"{rps:.0f} rows/s" if rps else "< 1 row/s"
                except Exception:
                    pass
            await session.commit()
    except Exception as exc:
        log.debug("_try_resolve_unknown_job_id for job %d failed: %s", j.id, exc)


# ─────────────────────────────────────────────────────────────
# CREATE
# ─────────────────────────────────────────────────────────────

@router.post("/jobs", response_model=FlinkJobOut, status_code=201)
async def create_job(
    body: FlinkJobCreate,
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    """
    Create a Flink ETL job:
    1. Introspect source columns
    2. Build initial canvas nodes from src_type + src_table + target_table
    3. Generate Flink SQL
    4. Persist to PostgreSQL
    """
    # 1. Load and validate connection record (required)
    if not body.connection_id:
        raise HTTPException(422, "connection_id is required — select a source connection from ETL Studio")
    conn_record = await session.get(SourceConnection, body.connection_id)
    if conn_record is None:
        raise HTTPException(404, f"Source connection {body.connection_id} not found")
    if not conn_record.password:
        raise HTTPException(422, "Connection has no stored password — test it first from Source connections")

    # 2. Introspect columns via the connection
    cols, pks = await _resolve_src_columns(body.src_table, connection=conn_record)

    # Honour explicit PKs from request; fall back to introspected ones
    if body.src_pks:
        pks = body.src_pks

    # 2. Build canvas nodes
    # If the caller supplied nodes, use them — but ensure every src node carries
    # a populated `data` dict (dbtype + table) so the preview and introspect
    # paths can resolve the source without ambiguity.
    nodes = [n.model_dump() for n in body.canvas_nodes] if body.canvas_nodes else []
    edges = body.canvas_edges or []

    # Capitalise src_type to the UI label convention
    _DBTYPE_LABEL = {"oracle": "Oracle", "mongodb": "MongoDB", "postgres": "PostgreSQL"}
    dbtype_label = _DBTYPE_LABEL.get(body.src_type, body.src_type.capitalize())

    if not nodes:
        # Auto-generate minimal canvas: src → target, with full data bag
        src_id = f"src_{body.src_table.lower()}"
        tgt_id = f"tgt_{body.target_table.lower()}"
        nodes = [
            {
                "id":    src_id,
                "kind":  "src",
                "sub":   body.src_type,
                "label": f"{src_id}\n{body.src_table}",
                "x": 80, "y": 100,
                "type":  "cdc-oracle" if body.src_type == "oracle" else "catalog",
                "data": {
                    "dbtype": dbtype_label,
                    "table":  body.src_table,
                    "pk":     pks[0] if pks else "id",
                    "conn":   conn_record.name,
                },
            },
            {
                "id":    tgt_id,
                "kind":  "tgt",
                "sub":   "doris",
                "label": f"{tgt_id}\n{body.target_table}",
                "x": 420, "y": 100,
                "type":  "doris-upsert",
                "data":  {"table": body.target_table},
            },
        ]
        edges = [[src_id, tgt_id]]
    else:
        # Caller supplied nodes — backfill any src node that is missing data
        for n in nodes:
            if n.get("kind") == "src" or n.get("type") in ("cdc-oracle", "catalog"):
                d = n.setdefault("data", {})
                if not d.get("dbtype"):
                    d["dbtype"] = dbtype_label
                if not d.get("table"):
                    d["table"] = body.src_table
                if not d.get("pk"):
                    d["pk"] = pks[0] if pks else "id"
                # Ensure type field is set so JS _srcNodeFor() recognises it
                if not n.get("type"):
                    n["type"] = "cdc-oracle" if body.src_type == "oracle" else "catalog"
            elif n.get("kind") == "tgt" or n.get("type") in ("doris-upsert", "doris-append"):
                d = n.setdefault("data", {})
                if not d.get("table"):
                    d["table"] = body.target_table
                if not n.get("type"):
                    n["type"] = "doris-upsert"

    # 3. Generate SQL
    sql = generate_canvas_sql(
        job_name=body.name,
        nodes=nodes,
        edges=edges,
        target_table=body.target_table,
        table_type=body.table_type,
        src_columns=cols,
        src_pks=pks,
        conn=conn_record,
    )

    # 4. Persist
    job = FlinkJob(
        name=body.name,
        src_type=body.src_type,
        src_table=body.src_table,
        target_table=body.target_table,
        target_db=body.target_db,
        table_type=body.table_type,
        canvas_nodes_json=json.dumps(nodes),
        canvas_edges_json=json.dumps(edges),
        src_columns_json=json.dumps(cols),
        src_pks_json=json.dumps(pks),
        generated_sql=sql,
        status="draft",
        connection_id=body.connection_id,
    )
    session.add(job)
    await session.commit()
    await session.refresh(job)
    return _job_out(job)


# ─────────────────────────────────────────────────────────────
# LIST
# ─────────────────────────────────────────────────────────────

@router.get("/jobs", response_model=list[FlinkJobOut])
async def list_jobs(
    session: AsyncSession = Depends(get_session),
) -> list[FlinkJobOut]:
    result = await session.execute(select(FlinkJob).order_by(FlinkJob.created_at.desc()))
    jobs = result.scalars().all()

    out = []
    for j in jobs:
        # If the source connection was deleted, surface that immediately
        if j.connection_id is None and j.status not in ("error", "stopped", "deleted"):
            j.status = "error"
            j.error_msg = "Source connection was deleted — re-assign a connection before restarting"
            j.updated_at = datetime.utcnow()
            await session.commit()

        # Self-heal: resolve 'unknown' job IDs before enriching status
        await _try_resolve_unknown_job_id(j, session)

        # Enrich live status from Flink for running jobs
        if j.flink_job_id and j.flink_job_id != "unknown" and j.status == "running":
            try:
                js = await fc.get_job_status(j.flink_job_id)
                state = js.get("state", "UNKNOWN")
                if state == "RUNNING":
                    metrics = await fc.get_job_metrics(j.flink_job_id)
                    rps = metrics.get("records_per_second", 0)
                    j.throughput = f"{rps:.0f} rows/s" if rps else "< 1 row/s"
                elif state in ("FAILED", "NOT_FOUND"):
                    j.status = "error"
                    j.error_msg = f"Flink state: {state}"
                    j.updated_at = datetime.utcnow()
                    await session.commit()
                elif state in ("CANCELED", "FINISHED"):
                    j.status = "stopped"
                    j.updated_at = datetime.utcnow()
                    await session.commit()
            except Exception:
                pass
        out.append(_job_out(j))
    return out


# ─────────────────────────────────────────────────────────────
# GET DETAIL
# ─────────────────────────────────────────────────────────────

@router.get("/jobs/{job_id}", response_model=FlinkJobOut)
async def get_job(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    j = await _get_or_404(session, job_id)
    # Reconcile live Flink state on every detail fetch — same logic as list_jobs
    # Self-heal first: resolve 'unknown' job ID if the job is still running
    await _try_resolve_unknown_job_id(j, session)
    if j.flink_job_id and j.flink_job_id != "unknown" and j.status == "running":
        try:
            js = await fc.get_job_status(j.flink_job_id)
            state = js.get("state", "UNKNOWN")
            if state in ("FAILED", "NOT_FOUND"):
                j.status = "error"
                j.error_msg = f"Flink state: {state}"
                j.updated_at = datetime.utcnow()
                await session.commit()
            elif state in ("CANCELED", "FINISHED"):
                j.status = "stopped"
                j.updated_at = datetime.utcnow()
                await session.commit()
        except Exception:
            pass
    return _job_out(j)


# ─────────────────────────────────────────────────────────────
# UPDATE CANVAS
# ─────────────────────────────────────────────────────────────

@router.put("/jobs/{job_id}", response_model=FlinkJobOut)
async def update_job(
    job_id: int,
    body: FlinkJobUpdate,
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    """Update canvas nodes/edges and regenerate SQL."""
    j = await _get_or_404(session, job_id)

    if j.status == "running":
        raise HTTPException(400, "Cannot edit a running job — stop it first")

    if body.canvas_nodes is not None:
        j.canvas_nodes_json = json.dumps([n.model_dump() for n in body.canvas_nodes])
    if body.canvas_edges is not None:
        j.canvas_edges_json = json.dumps(body.canvas_edges)
    if body.table_type is not None:
        j.table_type = body.table_type
    if body.target_table is not None:
        j.target_table = body.target_table

    # Regenerate SQL
    j.generated_sql = _build_sql(j)
    j.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(j)
    return _job_out(j)


# ─────────────────────────────────────────────────────────────
# SQL PREVIEW
# ─────────────────────────────────────────────────────────────

@router.get("/jobs/{job_id}/sql")
async def get_sql(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """Return the current generated Flink SQL for this job."""
    j = await _get_or_404(session, job_id)
    # Regenerate fresh from current canvas state
    sql = _build_sql(j)
    # Update stored SQL
    j.generated_sql = sql
    await session.commit()
    return {"job_id": job_id, "name": j.name, "sql": sql}


# ─────────────────────────────────────────────────────────────
# STATELESS SQL PREVIEW  (no job record needed)
# ─────────────────────────────────────────────────────────────

from pydantic import BaseModel as _PreviewBase
class PreviewSqlRequest(_PreviewBase):
    job_name: str = "new_pipeline"
    nodes: list[dict] = []
    edges: list[list[str]] = []
    target_table: str = ""
    table_type: str = "native"
    startup_mode: str = "latest-offset"
    connection_id: int | None = None   # required when nodes contains a CDC source


@router.post("/preview-sql")
async def preview_sql(
    body: PreviewSqlRequest,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Generate Flink SQL from raw canvas nodes without a saved job record.
    Called by the UI's Flink SQL tab so the preview is always generated
    by the same backend logic that runs the job.
    connection_id must be provided when the canvas has a CDC source node so
    that columns can be introspected from the saved source connection.

    nodes must use the CanvasNode shape:
      { id, kind (src/trf/tgt), sub (oracle/doris/filter/…), label ("id\\ntable_name"), x, y }
    """
    # Resolve connection record for column introspection
    conn_record: SourceConnection | None = None
    if body.connection_id:
        conn_record = await session.get(SourceConnection, body.connection_id)

    # Normalise raw canvas nodes (UI format) to CanvasNode shape
    gen_nodes: list[dict] = []
    src_table = ""
    target_table = body.target_table

    for n in body.nodes:
        t = n.get("type") or n.get("kind") or ""
        d = n.get("data") or {}
        raw_table = (d.get("table") or "").split(".")[-1]

        if t in ("cdc-oracle", "catalog", "files", "testdata") or t == "src":
            if not src_table:
                src_table = raw_table
            # Determine sub-type from node type or db_type in data
            _dbtype = (d.get("dbtype") or "").lower()
            if t == "cdc-oracle" or _dbtype == "oracle":
                _sub = "oracle"
            elif _dbtype in ("postgresql", "postgres"):
                _sub = "postgres"
            elif _dbtype == "mongodb":
                _sub = "mongodb"
            else:
                _sub = "oracle"
            gen_nodes.append({
                "id": n.get("id", ""),
                "kind": "src",
                "sub": _sub,
                "label": n.get("id", "") + "\n" + raw_table,
                "x": n.get("x", 0), "y": n.get("y", 0),
            })
        elif t in ("doris-upsert", "doris-append") or t == "tgt":
            if not target_table:
                target_table = raw_table
            gen_nodes.append({
                "id": n.get("id", ""),
                "kind": "tgt",
                "sub": "doris",
                "label": n.get("id", "") + "\n" + raw_table,
                "x": n.get("x", 0), "y": n.get("y", 0),
            })
        else:
            cond = (
                d.get("condition") or
                d.get("expr") or
                d.get("sql") or
                d.get("cond") or
                d.get("key") or
                d.get("rules") or
                d.get("partBy") or
                d.get("groupBy") or
                ""
            )
            gen_nodes.append({
                "id": n.get("id", ""),
                "kind": n.get("kind", "trf"),
                "sub": t or n.get("sub", "filter"),
                "label": n.get("id", "") + "\n" + cond,
                "x": n.get("x", 0), "y": n.get("y", 0),
            })

    # Introspect columns from the saved connection (if provided and src table known)
    cols: list[dict] = []
    pks: list[str] = []
    if src_table and conn_record is not None:
        try:
            cols, pks = await _resolve_src_columns(src_table, connection=conn_record)
        except Exception:
            pass
    if not cols:
        cols = [{"name": "id", "type": "BIGINT", "nullable": False, "key": True}]
        pks = ["id"]

    if not target_table:
        target_table = body.job_name

    sql = generate_canvas_sql(
        job_name=body.job_name,
        nodes=gen_nodes,
        edges=body.edges,
        target_table=target_table,
        table_type=body.table_type,
        src_columns=cols,
        src_pks=pks,
        startup_mode=body.startup_mode,
        conn=conn_record,
    )

    return {
        "sql": sql,
        "columns": cols,
        "primary_keys": pks,
        "target_table": target_table,
        "src_table": src_table,
    }


# ─────────────────────────────────────────────────────────────
# START
# ─────────────────────────────────────────────────────────────

@router.post("/jobs/{job_id}/start", response_model=FlinkJobOut)
async def start_job(
    job_id: int,
    body: FlinkJobStart = FlinkJobStart(),
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    """
    Start or resume a Flink ETL job.

    startup_mode controls where the CDC source reads from:
      - "resume"          : restore from the savepoint recorded at last stop (default)
      - "snapshot"        : full snapshot then stream — drops+recreates the Doris target
                            table so stale data is never mixed with the fresh copy, then
                            bulk-loads all existing rows via JDBC, then starts the CDC
                            stream from the current log position (latest-offset).
      - "never"           : skip snapshot, stream from current log position only
      - "timestamp"       : stream CDC logs starting from the wall-clock time given in
                            body.start_timestamp (ISO-8601 or epoch-ms string)
      - "specific-offset" : stream CDC logs starting from the log position given in
                            body.log_position (Oracle: SCN number, Postgres: LSN string
                            "0/1A2B3C4", MongoDB: "seconds:increment" optime)

    If startup_mode=="resume" and no savepoint is stored, falls back to "never"
    to avoid the snapshot-flood bug (see reason below).

    Root cause of the bug: each start creates a NEW Flink job ID → new Kafka consumer
    group → no committed offsets → auto.offset.reset=earliest → full topic replay.
    Fix: always pass the savepoint path so Flink restores the old consumer group offsets
    from saved state instead of starting a fresh consumer group at the beginning.
    """
    j = await _get_or_404(session, job_id)

    # Refuse to start if the source connection was deleted
    if j.connection_id is None:
        raise HTTPException(
            400,
            "Source connection was deleted — go to Source connections, "
            "add or re-assign a connection, then try again.",
        )

    if j.status == "running":
        # DB says running — verify the real Flink state before blocking.
        real_state = "UNKNOWN"
        if j.flink_job_id and j.flink_job_id != "unknown":
            try:
                js = await fc.get_job_status(j.flink_job_id)
                real_state = js.get("state", "UNKNOWN")
            except Exception:
                pass
        if real_state == "RUNNING":
            raise HTTPException(400, "Job is already running")
        # Flink says it's not running — update DB and allow restart
        log.info(
            "Job %d DB status=running but Flink state=%s — allowing restart",
            job_id, real_state,
        )
        j.status = "error"
        j.error_msg = f"Previous run ended with Flink state: {real_state}"
        j.updated_at = datetime.utcnow()
        await session.commit()

    # Resolve effective startup_mode and savepoint
    startup_mode = body.startup_mode
    savepoint_path: str | None = body.savepoint_path or j.savepoint_path

    # For fresh-start modes discard any stored savepoint.  Restoring an old savepoint
    # would bring back a stale Oracle CDC SCN, causing LogMiner to fail opening archived
    # redo logs that no longer exist.  Only "resume" should restore from a savepoint —
    # timestamp and specific-offset mean "start from this position", not "restore state".
    if startup_mode != "resume":
        savepoint_path = None

    if startup_mode == "resume":
        if not savepoint_path:
            # No savepoint available — fall back to "never" to avoid snapshot replay
            log.warning(
                "Job %d: resume requested but no savepoint stored — falling back to 'never'",
                job_id,
            )
            startup_mode = "never"
            savepoint_path = None
        # else: savepoint_path is set; submit_sql_pipeline will inject it

    # Resolve timestamp (ms) for timestamp mode
    start_timestamp_ms: int | None = None
    if startup_mode == "timestamp" and body.start_timestamp:
        ts_raw = body.start_timestamp.strip()
        if ts_raw.isdigit():
            start_timestamp_ms = int(ts_raw)
        else:
            # Parse ISO-8601 string → epoch milliseconds
            from datetime import timezone
            import re as _re
            try:
                # Accept "2026-11-29T09:30" or "2026-11-29T09:30:00" or with tz offset
                dt_str = ts_raw
                if "T" not in dt_str:
                    dt_str = dt_str.replace(" ", "T")
                # Append :00 seconds if only HH:MM given
                if _re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$", dt_str):
                    dt_str += ":00"
                # Try naive then aware
                try:
                    from datetime import datetime as _dt
                    parsed = _dt.fromisoformat(dt_str)
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=timezone.utc)
                    start_timestamp_ms = int(parsed.timestamp() * 1000)
                except ValueError:
                    log.warning("Job %d: could not parse start_timestamp %r", job_id, ts_raw)
            except Exception:
                log.warning("Job %d: start_timestamp parse error for %r", job_id, ts_raw)

    # log_position for specific-offset mode
    log_position: str | None = None
    if startup_mode == "specific-offset" and body.log_position:
        raw_pos = body.log_position.strip()
        # Strip "SCN:" prefix for Oracle (connector expects a bare number)
        if raw_pos.upper().startswith("SCN:"):
            raw_pos = raw_pos[4:].strip()
        # Strip "LSN:" prefix for Postgres (connector expects "hex/hex" format)
        elif raw_pos.upper().startswith("LSN:"):
            raw_pos = raw_pos[4:].strip()
        # Strip "OPTIME:" prefix for MongoDB
        elif raw_pos.upper().startswith("OPTIME:"):
            raw_pos = raw_pos[7:].strip()
        log_position = raw_pos

    # Map UI startup_mode names to per-connector scan.startup.mode values.
    # oracle-cdc valid values : initial | snapshot | latest-offset | timestamp | specific-offset
    # postgres-cdc valid values: initial | never | latest-offset | timestamp | specific-offset
    # mongodb-cdc valid values : initial | latest-offset | timestamp | specific-offset
    # "never" is ONLY valid for postgres-cdc; use "latest-offset" for oracle/mongo.
    _src_node = next(
        (n for n in json.loads(j.canvas_nodes_json or "[]") if n.get("kind") == "src"),
        {},
    )
    _connector = _src_node.get("sub", "oracle")

    if _connector == "postgres":
        _CDC_MODE: dict[str, str] = {
            "initial":         "initial",
            "snapshot":        "initial",
            "never":           "never",
            "resume":          "never",
            "timestamp":       "timestamp",
            "specific-offset": "specific-offset",
        }
    else:
        # Oracle CDC 3.7.0 + SchemalessHistory: scan.startup.mode=initial causes
        # SCN=0 in the stream split (IncrementalSourceEnumerator creates the stream
        # split before snapshot completes and sets offset.scn=0).  The streaming
        # phase then fails: "REDO LOG files do not contain the offset scn 0."
        # Workaround: use latest-offset for Oracle snapshot (bulk-load path handles
        # the initial data copy).  timestamp and specific-offset pass through directly.
        # "initial" maps to "initial" directly — oracle-cdc 3.7+ supports initial
        # mode (full snapshot then stream) without the SchemalessHistory SCN=0 bug
        # when SchemalessHistory.storeRecord() is correctly implemented.
        _CDC_MODE = {
            "initial":         "initial",
            "snapshot":        "latest-offset",
            "never":           "latest-offset",
            "resume":          "latest-offset",
            "timestamp":       "timestamp",
            "specific-offset": "specific-offset",
        }
    cdc_startup = _CDC_MODE.get(startup_mode, "latest-offset")

    log.info("Job %d [1/5] startup_mode=%s cdc_startup=%s connector=%s ts_ms=%s log_pos=%s",
             job_id, startup_mode, cdc_startup, _connector, start_timestamp_ms, log_position)

    # 1. Ensure ODS_CACHING
    log.info("Job %d [2/5] ensuring ODS_CACHING database", job_id)
    try:
        await dc.ensure_ods_caching()
    except Exception as exc:
        log.warning("ODS_CACHING creation: %s", exc)

    # 2. Create (or drop+recreate) target table
    cols = json.loads(j.src_columns_json or "[]")
    pks = json.loads(j.src_pks_json or '["id"]')

    # For transform nodes that project a different schema (group-agg, customsql),
    # the Doris target table must match the query output columns — not source columns.
    _canvas_nodes = json.loads(j.canvas_nodes_json or "[]")
    _trf_nodes = [n for n in _canvas_nodes if n.get("kind") == "trf"]
    _ga_node = next((n for n in _trf_nodes if n.get("sub") == "group-agg"), None)
    _cs_node = next((n for n in _trf_nodes if n.get("sub") == "customsql"), None)

    target_cols = cols   # default: source columns
    target_pks  = pks

    if _ga_node:
        import re as _re
        _d = _ga_node.get("data") or {}
        _lbl = (_ga_node.get("label") or "").split("\n")
        _grp = _d.get("groupBy") or (_lbl[1].strip() if len(_lbl) > 1 else (pks[0] if pks else "id"))
        _agg = _d.get("agg") or "COUNT(*) AS cnt"
        # Doris key columns must not be STRING — use VARCHAR(255)
        _t_cols: list[dict] = [{"name": _grp, "type": "VARCHAR(255)", "nullable": False, "key": True}]
        for _part in _agg.split(","):
            _m = _re.search(r'\bAS\s+(\w+)\s*$', _part.strip(), _re.IGNORECASE)
            if _m:
                # SUM() on DECIMAL → DECIMAL(38,6) in Flink; COUNT() → BIGINT
                _is_sum = _re.match(r'\s*SUM\s*\(', _part.strip(), _re.IGNORECASE)
                _agg_type = "DECIMAL(18,6)" if _is_sum else "BIGINT"
                _t_cols.append({"name": _m.group(1), "type": _agg_type, "nullable": True, "key": False})
        target_cols = _t_cols
        target_pks  = [_grp]
    elif _cs_node:
        import re as _re
        _cs_sql = (_cs_node.get("data") or {}).get("sql") or ""
        _sel = _re.search(r'SELECT\s+(.*?)\s+FROM\b', _cs_sql, _re.IGNORECASE | _re.DOTALL)
        if _sel:
            _t_cols = []
            for _expr in _sel.group(1).split(","):
                _expr = _expr.strip()
                _alias = _re.search(r'\bAS\s+(\w+)\s*$', _expr, _re.IGNORECASE)
                _cname = _alias.group(1) if _alias else _re.sub(r'[^a-zA-Z0-9_]', '', _expr.split(".")[-1])
                if _cname:
                    _src_c = next((c for c in cols if c["name"].upper() == _cname.upper()), None)
                    _t_cols.append({
                        "name": _cname,
                        "type": _src_c["type"] if _src_c else "STRING",
                        "nullable": not (_src_c or {}).get("key", False),
                        "key": bool((_src_c or {}).get("key", False)),
                    })
            if _t_cols:
                target_cols = _t_cols
                target_pks  = [c["name"] for c in _t_cols if c.get("key")] or pks

    log.info("Job %d [3/5] ensuring target table %s (type=%s, snapshot=%s, cols=%d)",
             job_id, j.target_table, j.table_type, startup_mode == "snapshot", len(target_cols))
    try:
        if j.table_type == "iceberg":
            await dc.create_iceberg_table(j.target_table, target_cols, target_pks, namespace="ODS_CACHING")
            log.info("Iceberg target table ensured: ODS_CACHING.%s", j.target_table)
        elif startup_mode == "snapshot" or _ga_node or _cs_node:
            # For transform nodes with a derived schema (group-agg, customsql) always
            # drop+recreate so stale wide-schema tables never block the narrow insert.
            await dc.drop_and_recreate_table_native(j.target_table, target_cols, target_pks)
            log.info("Target table drop+recreated: ODS_CACHING.%s (%d cols)", j.target_table, len(target_cols))
        else:
            await dc.create_ods_table_native(j.target_table, target_cols, target_pks)
            log.info("Native target table ensured: ODS_CACHING.%s", j.target_table)
    except Exception as exc:
        log.warning("Target table creation: %s", exc)

    # 2b. Oracle / MongoDB initial snapshot via Doris JDBC bulk-load
    # For snapshot mode: existing rows are copied via the JDBC catalog so the
    # Flink CDC job only needs to stream new changes (latest-offset), avoiding
    # the Oracle CDC 3.7.0 SCN=0 bug.
    # The WHERE clause is extracted from canvas filter nodes so the bulk load
    # is consistent with what the streaming job will produce.
    if startup_mode == "snapshot" and _connector not in ("postgres",):
        filter_nodes = [
            n for n in json.loads(j.canvas_nodes_json or "[]")
            if n.get("kind") == "trf" and n.get("sub") == "filter"
        ]
        where_parts = []
        for fn in filter_nodes:
            cond = (fn.get("label") or "").split("\n")
            if len(cond) > 1 and cond[1].strip():
                where_parts.append(cond[1].strip())
        where_clause = " AND ".join(where_parts) if where_parts else ""

        log.info(
            "Job %d [3b] bulk-loading existing %s data → Doris "
            "(where=%r, table=%s)", job_id, _connector.upper(), where_clause, j.src_table,
        )
        try:
            # Use connection's oracle_schema if available, else default
            _ora_schema = "CACHE_TESTING"
            if j.connection_id:
                _conn_rec = await session.get(SourceConnection, j.connection_id)
                if _conn_rec and _conn_rec.oracle_schema:
                    _ora_schema = _conn_rec.oracle_schema
            loaded = await dc.bulk_load_from_oracle(
                src_schema=_ora_schema,
                src_table=j.src_table,
                dst_db="ODS_CACHING",
                dst_table=j.target_table,
                columns=cols,
                where_clause=where_clause,
            )
            log.info("Job %d bulk-load complete: %d rows loaded", job_id, loaded)
        except Exception as exc:
            # Non-fatal — Flink will continue streaming new changes
            log.warning("Job %d bulk-load failed (Flink CDC will still stream): %s", job_id, exc)

    # 3. Build SQL with the resolved CDC startup mode and optional offset parameters
    from app.sql_generator import generate_canvas_sql as _gen
    _conn_for_sql = await session.get(SourceConnection, j.connection_id) if j.connection_id else None
    nodes = json.loads(j.canvas_nodes_json or "[]")
    edges = json.loads(j.canvas_edges_json or "[]")
    sql = _gen(
        job_name=j.name,
        nodes=nodes,
        edges=edges,
        target_table=j.target_table,
        table_type=j.table_type,
        src_columns=cols,
        src_pks=pks,
        startup_mode=cdc_startup,
        start_timestamp_ms=start_timestamp_ms,
        start_log_position=log_position,
        conn=_conn_for_sql,
    )
    j.generated_sql = sql

    statements: list[str] = []
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if not stmt or len(stmt) <= 10:
            continue
        # Strip leading SQL comment lines (-- ...) then check if real SQL remains.
        # split(";") produces fragments that may START with comment lines when the
        # first statement is preceded by a -- header block; stripping those comments
        # would otherwise lose the entire source DDL CREATE TABLE that follows them.
        content = "\n".join(
            line for line in stmt.splitlines()
            if not line.strip().startswith("--")
        ).strip()
        if content and len(content) > 10:
            statements.append(stmt + ";")

    log.info("Job %d [4/5] built %d SQL statements — committing status=running", job_id, len(statements))
    j.status = "running"
    j.error_msg = None
    await session.commit()

    log.info("Job %d [5/5] submitting to Flink SQL Gateway (savepoint=%s)", job_id, savepoint_path or "none")
    try:
        sid, job_ids = await fc.submit_sql_pipeline(
            statements, savepoint_path=savepoint_path, job_name=j.name,
        )
        j.flink_job_id = job_ids[0] if job_ids else "unknown"
        j.flink_session_handle = sid
        j.savepoint_path = None   # consumed — cleared so a fresh stop will write a new one
        j.status = "running"
        j.throughput = "starting..."
        log.info(
            "Job %d started: flink_job_id=%s startup_mode=%s savepoint=%s",
            job_id, j.flink_job_id, startup_mode, savepoint_path or "none",
        )
    except Exception as exc:
        log.error("Flink job %d start failed: %s", job_id, exc)
        j.status = "error"
        j.error_msg = str(exc)
        j.throughput = "—"

    j.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(j)
    return _job_out(j)


# ─────────────────────────────────────────────────────────────
# STOP
# ─────────────────────────────────────────────────────────────

@router.post("/jobs/{job_id}/stop", response_model=FlinkJobOut)
async def stop_job(
    job_id: int,
    body: FlinkJobStop = FlinkJobStop(),
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    """
    Stop a running Flink job.  stop_mode selects the behaviour:

    "savepoint" (default)
        STOP WITH SAVEPOINT — saves all Flink operator state and CDC read
        positions.  The next start with startup_mode=resume will restore from
        this exact point with zero data loss.  Recommended for routine pauses.

    "drain"
        STOP WITH SAVEPOINT + drain=True — instructs every source operator to
        flush its internal buffers, complete all open windows/timers, and emit
        every pending record to Doris before the job shuts down.  Takes a final
        savepoint after the drain.  Use this before a schema change or when you
        need a clean, complete cutover with no in-flight data left in Flink.

    "cancel"
        Hard cancel (PATCH /jobs/{id}?mode=cancel) — no savepoint is written.
        The job terminates immediately.  Resume is possible only from the last
        checkpoint; some recent changes may be reprocessed.  Use when the job is
        already failed and cannot be savepointed.

    "delete"
        Cancel the Flink job (no savepoint) then DELETE the job record from the
        database entirely.  The Doris target table is kept.  This is the same as
        choosing "Stop and delete job" in the UI.

    Legacy field: with_savepoint=True maps to "savepoint", False maps to "cancel"
    when stop_mode is not supplied.
    """
    j = await _get_or_404(session, job_id)

    # Resolve effective stop mode — stop_mode takes priority; fall back to
    # the legacy with_savepoint boolean for backward compatibility.
    effective_mode = body.stop_mode
    if effective_mode == "savepoint" and not body.with_savepoint:
        # Caller used the old API with with_savepoint=False
        effective_mode = "cancel"

    if j.flink_job_id:
        if effective_mode in ("savepoint", "drain"):
            try:
                sp_path = await fc.stop_with_savepoint(
                    j.flink_job_id,
                    savepoint_dir="/opt/flink/savepoints",
                    drain=(effective_mode == "drain"),
                )
                j.savepoint_path = sp_path
                log.info("Job %d stopped (%s) with savepoint: %s", job_id, effective_mode, sp_path)
            except Exception as exc:
                log.warning(
                    "Savepoint stop (%s) failed for job %s (%s) — falling back to cancel",
                    effective_mode, j.flink_job_id, exc,
                )
                try:
                    await fc.cancel_job(j.flink_job_id)
                except Exception as exc2:
                    log.warning("Fallback cancel also failed: %s", exc2)
        else:
            # cancel or delete — both use a hard cancel with no savepoint
            try:
                await fc.cancel_job(j.flink_job_id)
            except Exception as exc:
                log.warning("Cancel job %s: %s", j.flink_job_id, exc)

    if effective_mode == "delete":
        # Remove the job record from the database entirely (Doris tables kept)
        log.info("Job %d: delete requested — removing record from database", job_id)
        await session.delete(j)
        await session.commit()
        # Return a minimal stub so callers get a 200 (not a 404) on the response
        from app.schemas import FlinkJobOut as _Out
        from datetime import datetime as _dt
        return _Out(
            id=job_id, name=j.name, src_type=j.src_type, src_table=j.src_table,
            target_table=j.target_table, target_db=j.target_db, table_type=j.table_type,
            canvas_nodes=[], canvas_edges=[], generated_sql="",
            flink_job_id=None, savepoint_path=None,
            status="deleted", throughput="—", error_msg=None,
            created_at=j.created_at, updated_at=datetime.utcnow(),
        )

    j.status = "stopped"
    j.throughput = "—"
    j.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(j)
    return _job_out(j)


# ─────────────────────────────────────────────────────────────
# REAL METRICS
# ─────────────────────────────────────────────────────────────

@router.get("/jobs/{job_id}/metrics")
async def get_job_metrics_endpoint(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Return real Flink metrics for the running job:
    records_in_per_sec, records_out_per_sec, event_delay_ms,
    last_checkpoint_id, last_checkpoint_duration_ms, last_checkpoint_size_mb,
    last_checkpoint_s (seconds ago), restarts, job_state, error_msg,
    vertex_load (list of per-operator busy% from Flink REST /vertices).

    All values are real — fetched from the Flink REST API.
    Returns nulls for any metric unavailable (job not running, etc.).
    """
    j = await _get_or_404(session, job_id)
    result: dict = {
        "job_id": job_id,
        "flink_job_id": j.flink_job_id,
        "job_state": "UNKNOWN",
        "records_in_per_sec": None,
        "records_out_per_sec": None,
        "event_delay_ms": None,
        "last_checkpoint_id": None,
        "last_checkpoint_duration_ms": None,
        "last_checkpoint_size_mb": None,
        "last_checkpoint_s": None,
        "restarts": 0,
        "error_msg": j.error_msg,
        "vertex_load": [],
    }

    if not j.flink_job_id or j.flink_job_id == "unknown":
        return result

    # Job state + restarts
    try:
        status = await fc.get_job_status(j.flink_job_id)
        result["job_state"] = status.get("state", "UNKNOWN")
        result["restarts"] = status.get("tasks", {}).get("failed", 0)
    except Exception:
        pass

    # Throughput metrics
    try:
        metrics = await fc.get_job_metrics(j.flink_job_id)
        result["records_in_per_sec"]  = metrics.get("records_per_second")
        result["records_out_per_sec"] = metrics.get("records_per_second")
        result["last_checkpoint_duration_ms"] = metrics.get("last_checkpoint_duration_ms")
        ckpt_size_bytes = metrics.get("last_checkpoint_size", 0)
        if ckpt_size_bytes:
            result["last_checkpoint_size_mb"] = round(ckpt_size_bytes / 1024 / 1024, 1)
    except Exception:
        pass

    # Checkpoint history
    try:
        checkpoints = await fc.get_job_checkpoints(j.flink_job_id)
        completed = [c for c in checkpoints if c.get("status") == "COMPLETED"]
        if completed:
            last = completed[-1]
            result["last_checkpoint_id"] = last.get("id")
            result["last_checkpoint_duration_ms"] = last.get("duration_ms")
            ts = last.get("trigger_timestamp", 0)
            if ts:
                import time
                result["last_checkpoint_s"] = int(time.time() - ts / 1000)
    except Exception:
        pass

    # Per-vertex busy% — only fetched when job is RUNNING to avoid 404s
    if result["job_state"] == "RUNNING":
        try:
            result["vertex_load"] = await fc.get_job_vertices(j.flink_job_id)
        except Exception:
            pass

    return result


# ─────────────────────────────────────────────────────────────
# LOGS  (JobManager log lines filtered to this job)
# ─────────────────────────────────────────────────────────────

@router.get("/jobs/{job_id}/logs")
async def get_job_logs_endpoint(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Return recent Flink JobManager log lines relevant to this job.
    Lines are filtered to those containing the job's flink_job_id prefix.
    Returns: {flink_job_id, lines: [{ts, level, logger, msg}]}
    """
    j = await _get_or_404(session, job_id)
    if not j.flink_job_id or j.flink_job_id == "unknown":
        return {"flink_job_id": j.flink_job_id, "lines": []}
    lines = await fc.get_job_logs(j.flink_job_id)
    return {"flink_job_id": j.flink_job_id, "lines": lines}


# ─────────────────────────────────────────────────────────────
# TASKMANAGER LOGS
# ─────────────────────────────────────────────────────────────

@router.get("/jobs/{job_id}/taskmanagers")
async def get_taskmanager_logs_endpoint(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Return recent log lines from all TaskManagers.
    Returns: {flink_job_id, taskmanagers: [{tm_id, raw}]}
    """
    j = await _get_or_404(session, job_id)
    if not j.flink_job_id or j.flink_job_id == "unknown":
        return {"flink_job_id": j.flink_job_id, "taskmanagers": []}
    lines = await fc.get_taskmanager_logs(j.flink_job_id)
    return {"flink_job_id": j.flink_job_id, "taskmanagers": lines}


# ─────────────────────────────────────────────────────────────
# EXCEPTIONS
# ─────────────────────────────────────────────────────────────

@router.get("/jobs/{job_id}/exceptions")
async def get_job_exceptions_endpoint(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Return the exception history for this Flink job.
    Returns: {flink_job_id, exceptions: [{exception, task, location, timestamp}]}
    """
    j = await _get_or_404(session, job_id)
    if not j.flink_job_id or j.flink_job_id == "unknown":
        return {"flink_job_id": j.flink_job_id, "exceptions": []}
    exceptions = await fc.get_job_exceptions(j.flink_job_id)
    return {"flink_job_id": j.flink_job_id, "exceptions": exceptions}


# ─────────────────────────────────────────────────────────────
# DELETE
# ─────────────────────────────────────────────────────────────

@router.delete("/jobs/{job_id}")
async def delete_job(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    j = await _get_or_404(session, job_id)

    # 1. Cancel Flink job if still running
    if j.status == "running" and j.flink_job_id:
        try:
            await fc.cancel_job(j.flink_job_id)
        except Exception:
            pass

    # 2. Remove savepoint directory (local filesystem)
    savepoint_base = os.getenv("FLINK_SAVEPOINTS_DIR", "/opt/flink/savepoints")
    # j.savepoint_path is the full path to a specific savepoint file/dir,
    # e.g. /opt/flink/savepoints/savepoint-abc123-...
    # We delete that specific savepoint, plus any savepoints named after the job.
    purged: list[str] = []
    if j.savepoint_path:
        sp = j.savepoint_path
        # The path may point to the savepoint dir itself or a metadata file inside it;
        # walk up one level to remove the whole savepoint directory.
        sp_dir = sp if os.path.isdir(sp) else os.path.dirname(sp)
        if sp_dir and os.path.exists(sp_dir) and sp_dir.startswith(savepoint_base):
            try:
                shutil.rmtree(sp_dir)
                purged.append(sp_dir)
                log.info("Deleted savepoint dir: %s", sp_dir)
            except Exception as exc:
                log.warning("Could not delete savepoint %s: %s", sp_dir, exc)

    # Also scan the savepoints base dir for any directory whose name contains
    # the Flink job ID (covers savepoints written by earlier runs).
    if j.flink_job_id and os.path.isdir(savepoint_base):
        flink_id_prefix = j.flink_job_id[:8]  # first 8 chars of the Flink UUID
        for entry in os.listdir(savepoint_base):
            full = os.path.join(savepoint_base, entry)
            if flink_id_prefix in entry and os.path.isdir(full) and full not in purged:
                try:
                    shutil.rmtree(full)
                    purged.append(full)
                    log.info("Deleted stale savepoint dir: %s", full)
                except Exception as exc:
                    log.warning("Could not delete savepoint %s: %s", full, exc)

    # 3. Remove checkpoint directory (local filesystem, if checkpoints are stored locally)
    # Checkpoint base is typically /opt/flink/checkpoints/<flink_job_id>
    checkpoint_base = os.getenv("FLINK_CHECKPOINTS_DIR", "/opt/flink/checkpoints")
    if j.flink_job_id and os.path.isdir(checkpoint_base):
        cp_dir = os.path.join(checkpoint_base, j.flink_job_id)
        if os.path.exists(cp_dir):
            try:
                shutil.rmtree(cp_dir)
                purged.append(cp_dir)
                log.info("Deleted checkpoint dir: %s", cp_dir)
            except Exception as exc:
                log.warning("Could not delete checkpoint dir %s: %s", cp_dir, exc)

    # 4. Delete the DB record
    await session.delete(j)
    await session.commit()
    log.info("Deleted job %d (%s), purged paths: %s", job_id, j.name, purged or "none")
    return {"success": True, "deleted_id": job_id, "purged_paths": purged}


# ─────────────────────────────────────────────────────────────
# LIVE PREVIEW  — streams real rows from Oracle / MongoDB / PostgreSQL
# via the Doris external catalog (SELECT … FROM catalog.schema.table).
# Uses Server-Sent Events so the browser receives rows as they arrive
# without polling.
# ─────────────────────────────────────────────────────────────

# Map UI dbtype strings → db_type key
_DBTYPE_TO_SRC: dict[str, str] = {
    "oracle":     "oracle",
    "Oracle":     "oracle",
    "mongodb":    "mongodb",
    "MongoDB":    "mongodb",
    "postgres":   "postgres",
    "postgresql": "postgres",
    "PostgreSQL": "postgres",
}


def _extract_canvas_where(canvas_nodes_json: str) -> str:
    """
    Walk the canvas nodes for a job and collect all filter node conditions
    into a single SQL WHERE clause string (conditions joined with AND).

    Filter nodes have kind="trf" and sub="filter".  The condition lives in
    label line 2 (label = "node_id\\ncondition") and/or in a "data.condition"
    field when the node was created from the UI form.

    Returns "" (empty string) when there are no filter nodes.
    """
    try:
        nodes = json.loads(canvas_nodes_json or "[]")
    except Exception:
        return ""

    parts: list[str] = []
    for n in nodes:
        is_filter = (
            (n.get("kind") == "trf" and n.get("sub") == "filter")
            or n.get("type") == "filter"
        )
        if not is_filter:
            continue
        # Try data.condition first (UI form value), then label line 2
        cond = (n.get("data") or {}).get("condition", "")
        if not cond:
            label_parts = (n.get("label") or "").split("\n", 1)
            cond = label_parts[1].strip() if len(label_parts) > 1 else ""
        if cond:
            parts.append(cond)

    return " AND ".join(parts)


async def _preview_event_stream(
    catalog: str,
    schema: str,
    table: str,
    limit: int,
    where_clause: str = "",
) -> AsyncGenerator[str, None]:
    """
    Yields SSE-formatted events — single-shot sample fetch:
      data: {"cols": [...]}                         — column schema
      data: {"rows": [[...], ...], "meta": [...]}   — sample rows (one batch)
      data: {"done": true, "total_seen": N}         — finished
      data: {"error": "..."}                        — query error

    Runs ONE query and returns immediately — no polling loop.
    where_clause is injected as a SQL WHERE predicate so filter-node
    conditions (e.g. TOTAL_AMOUNT > 50) are applied to the preview.
    """

    # Introspect columns so we know the actual schema
    try:
        col_defs = await dc.describe_table(catalog, schema, table)
    except Exception as exc:
        yield f"data: {json.dumps({'error': f'Cannot describe {source}.{table}: {exc}'})}\n\n"
        return

    if not col_defs:
        yield f"data: {json.dumps({'error': f'No columns found for {source}.{table}'})}\n\n"
        return

    col_names = [c["name"] for c in col_defs]
    pk_col    = next((c["name"] for c in col_defs if c.get("key")), col_names[0])

    # Send schema event immediately so the UI can render headers
    yield f"data: {json.dumps({'cols': col_names})}\n\n"

    try:
        where_sql = f" WHERE {where_clause}" if where_clause else ""
        stmt = (
            f"SELECT * FROM `{catalog}`.`{schema}`.`{table}`"
            f"{where_sql}"
            f" ORDER BY `{pk_col}` DESC"
        )
        result    = await dc.query("information_schema", stmt, limit=limit)
        rows      = result["rows"]
        meta_cols = [m["name"] for m in result["meta"]]

        safe_rows = []
        for row in rows:
            safe = []
            for v in row:
                if hasattr(v, "isoformat"):
                    safe.append(v.isoformat())
                elif v is None:
                    safe.append(None)
                else:
                    safe.append(str(v) if not isinstance(v, (int, float, bool)) else v)
            safe_rows.append(safe)

        if safe_rows:
            yield f"data: {json.dumps({'rows': safe_rows, 'meta': meta_cols})}\n\n"

    except Exception as exc:
        log.warning("preview stream error source=%s table=%s: %s", source, table, exc)
        yield f"data: {json.dumps({'error': str(exc)})}\n\n"
        return

    total = len(rows) if "rows" in locals() else 0
    yield f"data: {json.dumps({'done': True, 'total_seen': total})}\n\n"


@router.get("/preview")
async def preview_source(
    source: str  = Query("",   description="oracle | mongodb | postgres (or pass job_id)"),
    table:  str  = Query("",   description="Table name e.g. ORDERS (or pass job_id)"),
    job_id: int  = Query(0,    description="Job ID — auto-resolves source+table+connection from job record"),
    connection_id: int = Query(0, description="Source connection ID — resolves catalog/schema"),
    limit:  int  = Query(50,   description="Max rows per poll (1–200)", ge=1, le=200),
    window: str  = Query("30s",description="Sample size: 30s→50 rows | 60s→100 rows | 100rows→100 rows"),
    session: AsyncSession = Depends(get_session),
) -> StreamingResponse:
    """
    Return a sample of rows via Doris external catalog of the given source connection.
    Returns Server-Sent Events (single-shot — one fetch, no polling).

    Two ways to call:
      1. By job ID: ?job_id=12  (resolves connection+source+table+filter from job record)
      2. Explicit:  ?connection_id=1&table=ORDERS

    SSE events:
      {"cols": ["ORDER_ID", ...]}               — column schema (first event)
      {"rows": [[...], ...], "meta": [...]}      — sample rows
      {"done": true, "total_seen": N}            — finished
      {"error": "..."}                           — query failed
    """
    resolved_table = table
    where_clause   = ""
    conn_record: SourceConnection | None = None

    # Resolve everything from the job record when job_id is supplied
    if job_id:
        j = await session.get(FlinkJob, job_id)
        if j is not None:
            if not resolved_table:
                resolved_table = j.src_table
            where_clause = _extract_canvas_where(j.canvas_nodes_json or "[]")
            if j.connection_id and not connection_id:
                conn_record = await session.get(SourceConnection, j.connection_id)

    # Explicit connection_id overrides job-resolved one
    if connection_id:
        conn_record = await session.get(SourceConnection, connection_id)

    if conn_record is None or not resolved_table:
        async def _err():
            yield f"data: {json.dumps({'error': 'Provide connection_id+table or a valid job_id'})}\n\n"
        return StreamingResponse(_err(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    meta = _conn_to_meta(conn_record)
    catalog = meta["catalog"]
    schema  = meta["schema"]

    # Map window → row limit for the single-shot fetch
    if window == "100rows":
        row_limit = 100
    elif window == "60s":
        row_limit = 100
    else:  # "30s" default
        row_limit = min(limit, 50)

    log.info(
        "preview: conn=%s catalog=%s schema=%s table=%s window=%s limit=%d where=%r job_id=%s",
        conn_record.name, catalog, schema, resolved_table, window, row_limit, where_clause, job_id or "—",
    )

    return StreamingResponse(
        _preview_event_stream(catalog, schema, resolved_table, row_limit, where_clause),
        media_type="text/event-stream",
        headers={
            "Cache-Control":    "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# ─────────────────────────────────────────────────────────────
# REVIEWERS  — driven by GITHUB_ETL_REVIEWER_USERS / _TEAMS env vars
# ─────────────────────────────────────────────────────────────

from app import github_client as gh
from pydantic import BaseModel as _BM


@router.get("/reviewers")
async def list_reviewers() -> dict:
    """
    Return the configured reviewer users and team slugs.
    The UI uses this to populate the reviewer dropdown dynamically, so the
    list is always in sync with the env vars that github_client reads when
    creating PRs.

    Response: { "users": ["john.miller", "alice.chen"], "teams": ["platform-etl-admins"] }
    """
    return gh.get_reviewer_config()


# ─────────────────────────────────────────────────────────────
# SUBMIT TO GITHUB PR
# ─────────────────────────────────────────────────────────────

class SubmitRequest(_BM):
    reviewer: str = "platform-etl-admins"
    note: str = ""

@router.post("/jobs/{job_id}/submit")
async def submit_job_pr(
    job_id: int,
    body: SubmitRequest,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Generate Flink SQL from canvas, then create a GitHub PR with:
      pipelines/<name>.json  |  flink/sql/<name>.sql  |  deploy/<name>.yaml
    """
    j = await _get_or_404(session, job_id)
    import json as _json

    nodes = _json.loads(j.canvas_nodes_json or "[]")
    edges = _json.loads(j.canvas_edges_json or "[]")
    src_columns = _json.loads(j.src_columns_json or "[]")
    src_pks     = _json.loads(j.src_pks_json or "[]")

    # Generate SQL if not already done
    if not j.generated_sql:
        sql = generate_canvas_sql(
            job_name=j.name,
            nodes=nodes,
            edges=edges,
            target_table=j.target_table,
            table_type=j.table_type,
            src_columns=src_columns,
            src_pks=src_pks,
        )
        j.generated_sql = sql
    else:
        sql = j.generated_sql

    # Create GitHub PR
    result = await gh.create_pipeline_pr(
        job_name=j.name,
        reviewer=body.reviewer,
        nodes=nodes,
        edges=edges,
        generated_sql=sql,
        note=body.note,
    )

    j.status = "in_review"
    j.updated_at = datetime.utcnow()
    await session.commit()

    log.info("Pipeline %s submitted as PR %s", j.name, result["pr_url"])
    return {
        "success":    True,
        "pr_url":     result["pr_url"],
        "pr_number":  result["pr_number"],
        "branch":     result["branch"],
        "job_id":     j.id,
        "job_name":   j.name,
    }


# ─────────────────────────────────────────────────────────────
# SUBMIT CANVAS DIRECTLY (called from UI without a saved job ID)
# ─────────────────────────────────────────────────────────────

class CanvasSubmitRequest(_BM):
    name: str
    nodes: list = []
    edges: list = []
    reviewer: str = "platform-etl-admins"
    note: str = ""

@router.post("/submit-canvas")
async def submit_canvas_pr(
    body: CanvasSubmitRequest,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Accept raw canvas payload from the UI and open a GitHub PR directly.
    Does NOT require a pre-saved FlinkJob record.
    """
    import json as _json
    from app.sql_generator import generate_canvas_sql as _gen_sql

    # Extract source/target info from canvas nodes
    src_node  = next((n for n in body.nodes if n.get("type") in ("cdc-oracle","catalog","files","testdata")), None)
    tgt_node  = next((n for n in body.nodes if n.get("type") in ("doris-upsert","doris-append")), None)

    target_table = (tgt_node or {}).get("data", {}).get("table", "").split(".")[-1] or body.name
    table_type   = "native"
    src_columns  = []
    src_pks      = []

    if src_node:
        tbl = (src_node.get("data") or {}).get("table", "")
        pk  = (src_node.get("data") or {}).get("pk", "id")
        src_pks = [pk]
        # Build minimal column list from known PKs
        src_columns = [{"name": pk, "type": "BIGINT"}]

    # Generate Flink SQL from canvas graph
    # Map canvas node format to sql_generator format
    gen_nodes = []
    for n in body.nodes:
        t = n.get("type","")
        d = n.get("data") or {}
        if t in ("cdc-oracle","catalog","files","testdata"):
            gen_nodes.append({"kind":"src","sub":"oracle" if t=="cdc-oracle" else "catalog",
                               "label": n.get("id","") + "\n" + (d.get("table","") or t)})
        elif t in ("doris-upsert","doris-append"):
            gen_nodes.append({"kind":"tgt","sub":t})
        elif t == "filter":
            gen_nodes.append({"kind":"trf","sub":"filter",
                               "label":n.get("id","") + "\n" + (d.get("condition","") or "")})
        elif t == "rejects":
            gen_nodes.append({"kind":"rej","sub":"rejects"})
        else:
            gen_nodes.append({"kind":"trf","sub":t,"label":n.get("id","")})

    gen_edges = [[e.get("from",""), e.get("to","")] for e in body.edges]

    sql = _gen_sql(
        job_name=body.name,
        nodes=gen_nodes,
        edges=gen_edges,
        target_table=target_table,
        table_type=table_type,
        src_columns=src_columns,
        src_pks=src_pks,
    )

    # Create GitHub PR
    result = await gh.create_pipeline_pr(
        job_name=body.name,
        reviewer=body.reviewer,
        nodes=body.nodes,
        edges=body.edges,
        generated_sql=sql,
        note=body.note,
    )

    # Optionally persist the job record
    try:
        job = FlinkJob(
            name=body.name,
            src_type="oracle",
            src_table=src_node.get("data",{}).get("table","") if src_node else "",
            target_table=target_table,
            canvas_nodes_json=_json.dumps(body.nodes),
            canvas_edges_json=_json.dumps(body.edges),
            generated_sql=sql,
            src_columns_json=_json.dumps(src_columns),
            src_pks_json=_json.dumps(src_pks),
            status="in_review",
        )
        session.add(job)
        await session.commit()
    except Exception as e:
        log.warning("Could not persist job record: %s", e)

    log.info("Canvas %s → PR %s", body.name, result["pr_url"])
    return {
        "success":   True,
        "pr_url":    result["pr_url"],
        "pr_number": result["pr_number"],
        "branch":    result["branch"],
        "job_name":  body.name,
    }
