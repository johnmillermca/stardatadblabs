"""
CDC pipeline router — full CRUD + Flink SQL Gateway submission.

POST   /api/etl/cdc/pipelines          create + introspect columns + generate SQL + create Doris tables
GET    /api/etl/cdc/pipelines          list all with live Flink status
GET    /api/etl/cdc/pipelines/{id}     detail
POST   /api/etl/cdc/pipelines/{id}/start  submit to Flink SQL Gateway
POST   /api/etl/cdc/pipelines/{id}/stop   cancel Flink jobs
GET    /api/etl/cdc/pipelines/{id}/status live metrics from Flink REST
DELETE /api/etl/cdc/pipelines/{id}     cancel + delete
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import doris_client as dc, flink_client as fc
from app.database import get_session
from app.models import CdcPipeline, SourceConnection
from app.routers.connections import _conn_to_meta
from app.schemas import CdcPipelineCreate, CdcPipelineOut, CdcStatusOut
from app.sql_generator import generate_cdc_sql

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/cdc", tags=["cdc"])


# ─────────────────────────────────────────────────────────────
# helpers
# ─────────────────────────────────────────────────────────────

def _pipe_out(p: CdcPipeline) -> CdcPipelineOut:
    return CdcPipelineOut(
        id=p.id,
        name=p.name,
        src_type=p.src_type,
        schema_name=p.schema_name,
        tables=json.loads(p.tables_json or "[]"),
        target_db=p.target_db,
        prefix=p.prefix,
        table_type=p.table_type,
        change_mode=p.change_mode,
        generated_sql=p.generated_sql,
        flink_job_ids=json.loads(p.flink_job_ids_json or "[]"),
        status=p.status,
        error_msg=p.error_msg,
        created_at=p.created_at,
        updated_at=p.updated_at,
    )


async def _get_or_404(session: AsyncSession, pipeline_id: int) -> CdcPipeline:
    p = await session.get(CdcPipeline, pipeline_id)
    if not p:
        raise HTTPException(404, f"CDC pipeline {pipeline_id} not found")
    return p


async def _introspect_columns(conn: SourceConnection, tables: list[str]) -> tuple[dict, dict]:
    """
    Introspect column definitions and primary keys for each table using the
    catalog/schema derived from the given source connection record.
    Returns (columns_map, pk_map).
    """
    meta = _conn_to_meta(conn)
    columns_map: dict[str, list[dict]] = {}
    pk_map: dict[str, list[str]] = {}

    for table in tables:
        try:
            cols = await dc.describe_table(meta["catalog"], meta["schema"], table)
            columns_map[table] = cols
            pks = [c["name"] for c in cols if c.get("key")]
            if not pks:
                pks = [cols[0]["name"]] if cols else ["id"]
            pk_map[table] = pks
        except Exception as exc:
            log.warning("Failed to introspect %s via %s: %s — using placeholder", table, conn.name, exc)
            columns_map[table] = [
                {"name": "id", "type": "BIGINT", "nullable": False, "key": True},
                {"name": "created_at", "type": "TIMESTAMP", "nullable": True, "key": False},
                {"name": "updated_at", "type": "TIMESTAMP", "nullable": True, "key": False},
            ]
            pk_map[table] = ["id"]

    return columns_map, pk_map


# ─────────────────────────────────────────────────────────────
# COMPILE PREVIEW (dry-run SQL generation, no DB writes)
# ─────────────────────────────────────────────────────────────

class CompilePreviewRequest(BaseModel):
    src_type: str
    tables: list[str]
    prefix: str = ""
    table_type: str = "native"
    change_mode: str = "upsert"
    connection_id: int


@router.post("/compile-preview")
async def compile_preview(
    body: CompilePreviewRequest,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Generate Flink SQL for a CDC pipeline without persisting anything.
    Used by the wizard validate step to show the SQL preview.
    Requires a valid connection_id referencing a saved source connection.
    """
    conn = await session.get(SourceConnection, body.connection_id)
    if conn is None:
        raise HTTPException(404, f"Source connection {body.connection_id} not found")
    if not conn.password:
        raise HTTPException(422, "Connection has no stored password — test it first from Source connections")
    meta = _conn_to_meta(conn)

    # Introspect columns (best-effort, falls back to placeholder schema)
    columns_map, pk_map = await _introspect_columns(conn, body.tables)

    # Generate SQL
    sql_result = generate_cdc_sql(
        src_type=body.src_type,
        schema=meta["schema"],
        tables=body.tables,
        columns_map=columns_map,
        pk_map=pk_map,
        target_prefix=body.prefix,
        table_type=body.table_type,
        change_mode=body.change_mode,
    )

    # Build a landing list for the UI (source → target table)
    landing = [
        {
            "source_table": t,
            "target_table": f"ODS_CACHING.{body.prefix}{t.lower()}",
            "table_type": body.table_type,
        }
        for t in body.tables
    ]

    full_sql = "\n\n-- ───────────────\n\n".join(sql_result["statements"])
    return {
        "success": True,
        "sql": full_sql,
        "landing": landing,
        "table_count": len(body.tables),
    }


# ─────────────────────────────────────────────────────────────
# CREATE
# ─────────────────────────────────────────────────────────────

@router.post("/pipelines", response_model=CdcPipelineOut, status_code=201)
async def create_pipeline(
    body: CdcPipelineCreate,
    session: AsyncSession = Depends(get_session),
) -> CdcPipelineOut:
    """
    Create a new CDC pipeline:
    1. Load and validate source connection
    2. Introspect real column schemas from source via Doris external catalog
    3. Generate Flink SQL (source DDL + sink DDL + INSERT per table)
    4. Create ODS_CACHING database
    5. Create native target tables in ODS_CACHING (for native mode)
    6. Store pipeline config + SQL in PostgreSQL
    """
    conn = await session.get(SourceConnection, body.connection_id)
    if conn is None:
        raise HTTPException(404, f"Source connection {body.connection_id} not found")
    if not conn.password:
        raise HTTPException(
            422,
            "Connection has no stored password — open Source connections, edit it, enter the "
            "password, then click Test connection before creating a pipeline.",
        )
    if conn.db_type != body.src_type:
        raise HTTPException(
            400,
            f"Connection '{conn.name}' is type '{conn.db_type}' but pipeline src_type is '{body.src_type}'",
        )

    meta = _conn_to_meta(conn)
    schema_name = meta["schema"]

    # 1. Introspect columns
    columns_map, pk_map = await _introspect_columns(conn, body.tables)

    # 2. Generate Flink SQL
    sql_result = generate_cdc_sql(
        src_type=body.src_type,
        schema=schema_name,
        tables=body.tables,
        columns_map=columns_map,
        pk_map=pk_map,
        target_prefix=body.prefix,
        table_type=body.table_type,
        change_mode=body.change_mode,
    )
    full_sql = "\n\n-- ───────────────\n\n".join(sql_result["statements"])

    # 3. Ensure ODS_CACHING exists
    try:
        await dc.ensure_ods_caching()
    except Exception as exc:
        log.warning("ODS_CACHING creation failed: %s", exc)

    # 4. Create Doris target tables
    for table in body.tables:
        tgt_table = f"{body.prefix}{table.lower()}"
        try:
            if body.table_type == "iceberg":
                await dc.create_iceberg_table(
                    tgt_table,
                    columns_map[table],
                    pk_map[table],
                    namespace="ODS_CACHING",
                )
                log.info("Created Iceberg table: ODS_CACHING.%s", tgt_table)
            else:
                await dc.create_ods_table_native(
                    tgt_table,
                    columns_map[table],
                    pk_map[table],
                )
                log.info("Created ODS table: ODS_CACHING.%s", tgt_table)
        except Exception as exc:
            log.warning("Table creation for %s failed: %s", tgt_table, exc)

    # 5. Persist to PostgreSQL
    pipeline = CdcPipeline(
        name=body.name,
        src_type=body.src_type,
        schema_name=schema_name,
        tables_json=json.dumps(body.tables),
        columns_json=json.dumps(columns_map),
        pk_map_json=json.dumps(pk_map),
        target_db=body.target_db,
        prefix=body.prefix,
        table_type=body.table_type,
        change_mode=body.change_mode,
        generated_sql=full_sql,
        flink_job_ids_json="[]",
        status="draft",
    )
    session.add(pipeline)
    await session.commit()
    await session.refresh(pipeline)
    log.info("CDC pipeline created: id=%d name=%s", pipeline.id, pipeline.name)
    return _pipe_out(pipeline)


# ─────────────────────────────────────────────────────────────
# LIST
# ─────────────────────────────────────────────────────────────

@router.get("/pipelines", response_model=list[CdcPipelineOut])
async def list_pipelines(
    session: AsyncSession = Depends(get_session),
) -> list[CdcPipelineOut]:
    """List all CDC pipelines. Enriches status from Flink REST API."""
    result = await session.execute(select(CdcPipeline).order_by(CdcPipeline.created_at.desc()))
    pipelines = result.scalars().all()

    out = []
    for p in pipelines:
        # Enrich live status from Flink
        job_ids = json.loads(p.flink_job_ids_json or "[]")
        if job_ids and p.status in ("running", "stopped"):
            try:
                states = []
                for jid in job_ids:
                    js = await fc.get_job_status(jid)
                    states.append(js.get("state", "UNKNOWN"))
                if any(s == "RUNNING" for s in states):
                    p.status = "running"
                elif any(s == "FAILED" for s in states):
                    p.status = "error"
                elif all(s in ("CANCELED", "FINISHED") for s in states):
                    p.status = "stopped"
            except Exception:
                pass  # Keep stored status on network error
        out.append(_pipe_out(p))
    return out


# ─────────────────────────────────────────────────────────────
# GET DETAIL
# ─────────────────────────────────────────────────────────────

@router.get("/pipelines/{pipeline_id}", response_model=CdcPipelineOut)
async def get_pipeline(
    pipeline_id: int,
    session: AsyncSession = Depends(get_session),
) -> CdcPipelineOut:
    p = await _get_or_404(session, pipeline_id)
    return _pipe_out(p)


# ─────────────────────────────────────────────────────────────
# START
# ─────────────────────────────────────────────────────────────

class CdcStartRequest(BaseModel):
    startup_mode: str = "latest-offset"
    # "latest-offset" — stream from current log position, no snapshot (default; safe for restarts)
    #                   valid for oracle-cdc, postgres-cdc, mongodb-cdc
    # "initial"       — full table snapshot then stream
    # "never"         — postgres-cdc only: skip snapshot, start at current WAL position


@router.post("/pipelines/{pipeline_id}/start", response_model=CdcPipelineOut)
async def start_pipeline(
    pipeline_id: int,
    body: CdcStartRequest = CdcStartRequest(),
    session: AsyncSession = Depends(get_session),
) -> CdcPipelineOut:
    """
    Submit the CDC pipeline to Flink SQL Gateway.

    Regenerates Flink SQL from stored metadata on every start so that the
    latest sql_generator template is used (FileDatabaseHistory, correct
    scan.startup.mode).  This fixes the DebeziumException: db history topic
    missing crash that occurs when old SQL referencing the Kafka history topic
    was stored.

    startup_mode defaults to "never" — safe for restarts (stream from current
    log position without re-snapshotting).  Pass "initial" for a first-ever
    start to load existing table data.
    """
    p = await _get_or_404(session, pipeline_id)

    if p.status == "running":
        raise HTTPException(400, "Pipeline is already running")

    # Regenerate SQL from stored metadata using the current sql_generator template.
    # This guarantees FileDatabaseHistory and the requested startup_mode are used,
    # regardless of what was stored when the pipeline was first created.
    columns_map = json.loads(p.columns_json or "{}")
    pk_map = json.loads(p.pk_map_json or "{}")
    tables = json.loads(p.tables_json or "[]")
    if columns_map and pk_map and tables:
        sql_result = generate_cdc_sql(
            src_type=p.src_type,
            schema=p.schema_name,
            tables=tables,
            columns_map=columns_map,
            pk_map=pk_map,
            target_prefix=p.prefix,
            table_type=p.table_type,
            change_mode=p.change_mode,
            startup_mode=body.startup_mode,
        )
        full_sql = "\n\n-- ───────────────\n\n".join(sql_result["statements"])
        p.generated_sql = full_sql
        log.info(
            "CDC pipeline %d SQL regenerated with startup_mode=%s",
            pipeline_id, body.startup_mode,
        )
    else:
        # Fallback: parse stored SQL (old pipelines without stored column metadata)
        full_sql = p.generated_sql

    # Split stored/regenerated SQL into individual statements for submission
    parts = full_sql.split("-- ───────────────")
    statements: list[str] = []
    for part in parts:
        for stmt in part.split(";"):
            stmt = stmt.strip()
            if stmt and len(stmt) > 10:
                statements.append(stmt + ";")

    if not statements:
        raise HTTPException(400, "No SQL statements found — regenerate the pipeline")

    p.status = "running"
    p.error_msg = None
    await session.commit()

    try:
        session_handle, job_ids = await fc.submit_sql_pipeline(
            statements, job_name=p.name,
        )
        p.flink_job_ids_json = json.dumps(job_ids)
        p.flink_session_handle = session_handle
        p.status = "running"
        p.error_msg = None
        log.info("CDC pipeline %d started, session=%s job_ids=%s", pipeline_id, session_handle, job_ids)
    except Exception as exc:
        log.error("CDC pipeline %d start failed: %s", pipeline_id, exc)
        p.status = "error"
        p.error_msg = str(exc)

    p.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(p)
    return _pipe_out(p)


# ─────────────────────────────────────────────────────────────
# STOP
# ─────────────────────────────────────────────────────────────

@router.post("/pipelines/{pipeline_id}/stop", response_model=CdcPipelineOut)
async def stop_pipeline(
    pipeline_id: int,
    session: AsyncSession = Depends(get_session),
) -> CdcPipelineOut:
    """Cancel all Flink jobs for this pipeline."""
    p = await _get_or_404(session, pipeline_id)
    errors: list[str] = []
    # Closing the SQL Gateway session cancels all jobs inside it
    if p.flink_session_handle:
        try:
            await fc.close_session(p.flink_session_handle)
            p.flink_session_handle = None
        except Exception as exc:
            errors.append(f"session {p.flink_session_handle}: {exc}")
    else:
        # Fallback: cancel individual jobs via REST if session handle is unknown
        job_ids = json.loads(p.flink_job_ids_json or "[]")
        for jid in job_ids:
            try:
                await fc.cancel_job(jid)
            except Exception as exc:
                errors.append(f"{jid}: {exc}")
    p.status = "stopped"
    p.error_msg = "; ".join(errors) if errors else None
    p.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(p)
    return _pipe_out(p)


# ─────────────────────────────────────────────────────────────
# STATUS (live metrics)
# ─────────────────────────────────────────────────────────────

@router.get("/pipelines/{pipeline_id}/status", response_model=CdcStatusOut)
async def pipeline_status(
    pipeline_id: int,
    session: AsyncSession = Depends(get_session),
) -> CdcStatusOut:
    """Return live Flink job status + metrics + checkpoint history."""
    p = await _get_or_404(session, pipeline_id)
    job_ids = json.loads(p.flink_job_ids_json or "[]")

    job_states: list[dict] = []
    all_metrics: dict = {}
    all_checkpoints: list[dict] = []

    for jid in job_ids:
        js = await fc.get_job_status(jid)
        job_states.append(js)
        metrics = await fc.get_job_metrics(jid)
        all_metrics.update(metrics)
        cps = await fc.get_job_checkpoints(jid)
        all_checkpoints.extend(cps)

    return CdcStatusOut(
        pipeline_id=p.id,
        pipeline_name=p.name,
        status=p.status,
        flink_job_ids=job_ids,
        job_states=job_states,
        metrics=all_metrics,
        checkpoints=all_checkpoints,
    )


# ─────────────────────────────────────────────────────────────
# DELETE
# ─────────────────────────────────────────────────────────────

@router.delete("/pipelines/{pipeline_id}")
async def delete_pipeline(
    pipeline_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """Cancel Flink jobs (if running) then delete pipeline from DB."""
    p = await _get_or_404(session, pipeline_id)
    job_ids = json.loads(p.flink_job_ids_json or "[]")
    if p.status == "running":
        for jid in job_ids:
            try:
                await fc.cancel_job(jid)
            except Exception:
                pass
    await session.delete(p)
    await session.commit()
    return {"success": True, "deleted_id": pipeline_id}
