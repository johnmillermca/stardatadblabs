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

import json
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import doris_client as dc, flink_client as fc
from app.database import get_session
from app.models import FlinkJob
from app.routers.introspect import SOURCES
from app.schemas import FlinkJobCreate, FlinkJobOut, FlinkJobUpdate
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
        status=j.status,
        throughput=j.throughput,
        error_msg=j.error_msg,
        created_at=j.created_at,
        updated_at=j.updated_at,
    )


async def _get_or_404(session: AsyncSession, job_id: int) -> FlinkJob:
    j = await session.get(FlinkJob, job_id)
    if not j:
        raise HTTPException(404, f"Flink job {job_id} not found")
    return j


async def _resolve_src_columns(src_type: str, src_table: str) -> tuple[list[dict], list[str]]:
    """Introspect columns and PKs for the source table."""
    if src_type not in SOURCES:
        return [], ["id"]
    meta = SOURCES[src_type]
    try:
        cols = await dc.describe_table(meta["catalog"], meta["schema"], src_table)
        pks = [c["name"] for c in cols if c.get("key")] or [cols[0]["name"]] if cols else ["id"]
        return cols, pks
    except Exception as exc:
        log.warning("Column introspection failed for %s.%s: %s", src_type, src_table, exc)
        return [
            {"name": "id", "type": "BIGINT", "nullable": False, "key": True},
            {"name": "created_at", "type": "TIMESTAMP", "nullable": True, "key": False},
        ], ["id"]


def _build_sql(j: FlinkJob) -> str:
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
    )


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
    # 1. Introspect
    cols, pks = await _resolve_src_columns(body.src_type, body.src_table)

    # 2. Build canvas nodes if none provided
    nodes = [n.model_dump() for n in body.canvas_nodes] if body.canvas_nodes else []
    edges = body.canvas_edges or []

    if not nodes:
        # Auto-generate minimal canvas: src → target
        nodes = [
            {"id": "n1", "kind": "src", "sub": body.src_type,
             "label": f"{body.src_type.upper()}\n{body.src_table}", "x": 40, "y": 80},
            {"id": "n2", "kind": "tgt", "sub": "doris",
             "label": f"Doris\n{body.target_table}", "x": 320, "y": 80},
        ]
        edges = [["n1", "n2"]]

    # 3. Generate SQL
    sql = generate_canvas_sql(
        job_name=body.name,
        nodes=nodes,
        edges=edges,
        target_table=body.target_table,
        table_type=body.table_type,
        src_columns=cols,
        src_pks=pks,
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
        # Enrich live status
        if j.flink_job_id and j.status == "running":
            try:
                js = await fc.get_job_status(j.flink_job_id)
                state = js.get("state", "UNKNOWN")
                if state == "RUNNING":
                    metrics = await fc.get_job_metrics(j.flink_job_id)
                    rps = metrics.get("records_per_second", 0)
                    j.throughput = f"{rps:.0f} rows/s" if rps else "< 1 row/s"
                elif state in ("FAILED",):
                    j.status = "error"
                elif state in ("CANCELED", "FINISHED"):
                    j.status = "stopped"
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
# START
# ─────────────────────────────────────────────────────────────

@router.post("/jobs/{job_id}/start", response_model=FlinkJobOut)
async def start_job(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    """
    Start a Flink ETL job:
    1. Ensure ODS_CACHING exists
    2. Create Doris target table if native
    3. Submit SQL to Flink SQL Gateway
    4. Store flink_job_id
    """
    j = await _get_or_404(session, job_id)
    if j.status == "running":
        raise HTTPException(400, "Job is already running")

    # 1. Ensure ODS_CACHING
    try:
        await dc.ensure_ods_caching()
    except Exception as exc:
        log.warning("ODS_CACHING creation: %s", exc)

    # 2. Create target table (native or iceberg)
    cols = json.loads(j.src_columns_json or "[]")
    pks = json.loads(j.src_pks_json or '["id"]')
    try:
        if j.table_type == "iceberg":
            await dc.create_iceberg_table(j.target_table, cols, pks, namespace="ODS_CACHING")
            log.info("Iceberg target table ensured: ODS_CACHING.%s", j.target_table)
        else:
            await dc.create_ods_table_native(j.target_table, cols, pks)
            log.info("Native target table ensured: ODS_CACHING.%s", j.target_table)
    except Exception as exc:
        log.warning("Target table creation: %s", exc)

    # 3. Parse and submit SQL
    sql = _build_sql(j)
    j.generated_sql = sql

    statements: list[str] = []
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if stmt and len(stmt) > 10 and not stmt.startswith("--"):
            statements.append(stmt + ";")

    j.status = "running"
    j.error_msg = None
    await session.commit()

    try:
        job_ids = await fc.submit_sql_pipeline(statements)
        j.flink_job_id = job_ids[0] if job_ids else "unknown"
        j.status = "running"
        j.throughput = "starting..."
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
    session: AsyncSession = Depends(get_session),
) -> FlinkJobOut:
    j = await _get_or_404(session, job_id)
    if j.flink_job_id:
        try:
            await fc.cancel_job(j.flink_job_id)
        except Exception as exc:
            log.warning("Cancel job %s: %s", j.flink_job_id, exc)
    j.status = "stopped"
    j.throughput = "—"
    j.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(j)
    return _job_out(j)


# ─────────────────────────────────────────────────────────────
# DELETE
# ─────────────────────────────────────────────────────────────

@router.delete("/jobs/{job_id}")
async def delete_job(
    job_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    j = await _get_or_404(session, job_id)
    if j.status == "running" and j.flink_job_id:
        try:
            await fc.cancel_job(j.flink_job_id)
        except Exception:
            pass
    await session.delete(j)
    await session.commit()
    return {"success": True, "deleted_id": job_id}
