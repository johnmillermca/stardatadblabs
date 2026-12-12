"""
SQLMesh ETL router.

POST   /api/etl/sqlmesh/models              create model + write SQL file
GET    /api/etl/sqlmesh/models              list all models with status
GET    /api/etl/sqlmesh/models/{id}         detail + SQL file content
PUT    /api/etl/sqlmesh/models/{id}         update model SQL/config
DELETE /api/etl/sqlmesh/models/{id}         delete model + SQL file

POST   /api/etl/sqlmesh/models/{id}/plan    run sqlmesh plan (dry-run, no apply)
POST   /api/etl/sqlmesh/models/{id}/apply   run sqlmesh plan --auto-apply
POST   /api/etl/sqlmesh/models/{id}/run     run sqlmesh run (current interval)
POST   /api/etl/sqlmesh/models/{id}/backfill  run backfill for date range
POST   /api/etl/sqlmesh/models/{id}/audit   run sqlmesh audit
GET    /api/etl/sqlmesh/models/{id}/runs    list run history
GET    /api/etl/sqlmesh/models/{id}/audits  list audit results
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import doris_client as dc
from app.database import get_session
from app.models import AuditResult, RunHistory, SqlmeshModel, SourceConnection
from app.routers.connections import _conn_to_meta
from app.schemas import (
    ApplyRequest,
    AuditResultOut,
    BackfillRequest,
    PlanRequest,
    PlanResult,
    RunHistoryOut,
    RunRequest,
    SqlmeshModelCreate,
    SqlmeshModelOut,
    SqlmeshModelUpdate,
)
from app.sqlmesh_runner import (
    build_model_sql,
    delete_model_file,
    model_file_path,
    read_model_file,
    run_apply,
    run_audit,
    run_backfill,
    run_now,
    run_plan,
    write_model_file,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/sqlmesh", tags=["sqlmesh-etl"])


# ─────────────────────────────────────────────────────────────
# helpers
# ─────────────────────────────────────────────────────────────

def _model_out(m: SqlmeshModel) -> SqlmeshModelOut:
    return SqlmeshModelOut(
        id=m.id,
        name=m.name,
        src_type=m.src_type,
        src_tables=json.loads(m.src_tables_json or "[]"),
        kind=m.kind,
        cron=m.cron,
        time_col=m.time_col,
        grain=m.grain,
        target_table=m.target_table,
        table_type=m.table_type,
        sql_body=m.sql_body,
        sql_file_path=m.sql_file_path,
        env=m.env,
        status=m.status,
        last_run=m.last_run,
        error_msg=m.error_msg,
        created_at=m.created_at,
        updated_at=m.updated_at,
    )


async def _get_or_404(session: AsyncSession, model_id: int) -> SqlmeshModel:
    m = await session.get(SqlmeshModel, model_id)
    if not m:
        raise HTTPException(404, f"SQLMesh model {model_id} not found")
    return m


def _build_and_write_model(m: SqlmeshModel) -> str:
    """Generate the full model SQL and write it to disk. Returns file path."""
    sql_content = build_model_sql(
        model_name=m.name,
        target_table=m.target_table,
        kind=m.kind,
        cron=m.cron,
        grain=m.grain,
        table_type=m.table_type,
        time_col=m.time_col,
        unique_key=m.unique_key,
        sql_body=m.sql_body,
    )
    path = write_model_file(m.name, sql_content)
    return str(path)


# ─────────────────────────────────────────────────────────────
# CREATE
# ─────────────────────────────────────────────────────────────

@router.post("/models", response_model=SqlmeshModelOut, status_code=201)
async def create_model(
    body: SqlmeshModelCreate,
    session: AsyncSession = Depends(get_session),
) -> SqlmeshModelOut:
    """
    Create a SQLMesh ETL model:
    1. Load and validate source connection
    2. Ensure ODS_CACHING exists in Doris
    3. Optionally create target table (native mode)
    4. Build MODEL(...) SQL file and write to /app/models/
    5. Persist to PostgreSQL
    """
    conn = await session.get(SourceConnection, body.connection_id)
    if conn is None:
        raise HTTPException(404, f"Source connection {body.connection_id} not found")
    if not conn.password:
        raise HTTPException(422, "Connection has no stored password — test it first from Source connections")
    if conn.db_type != body.src_type:
        raise HTTPException(
            400,
            f"Connection '{conn.name}' is type '{conn.db_type}' but model src_type is '{body.src_type}'",
        )

    # 1. Ensure ODS_CACHING
    try:
        await dc.ensure_ods_caching()
    except Exception as exc:
        log.warning("ODS_CACHING creation: %s", exc)

    # 2. Create target table in Doris if native mode
    if body.table_type == "native":
        try:
            meta = _conn_to_meta(conn)
            first_table = body.src_tables[0] if body.src_tables else None
            if first_table:
                cols = await dc.describe_table(meta["catalog"], meta["schema"], first_table)
                pks = [c["name"] for c in cols if c.get("key")] or (
                    [cols[0]["name"]] if cols else ["id"]
                )
                await dc.create_ods_table_native(body.target_table, cols, pks)
                log.info("Created ODS table: ODS_CACHING.%s", body.target_table)
        except Exception as exc:
            log.warning("Target table creation for %s: %s", body.target_table, exc)

    # 3. Persist model record
    model = SqlmeshModel(
        name=body.name,
        src_type=body.src_type,
        src_tables_json=json.dumps(body.src_tables),
        kind=body.kind,
        cron=body.cron,
        time_col=body.time_col,
        unique_key=body.unique_key,
        grain=body.grain,
        target_table=body.target_table,
        table_type=body.table_type,
        sql_body=body.sql_body,
        sql_file_path="",
        env="dev",
        status="draft",
        last_run="—",
    )
    session.add(model)
    await session.flush()  # get model.id before writing file

    # 4. Write SQL file
    try:
        file_path = _build_and_write_model(model)
        model.sql_file_path = file_path
    except Exception as exc:
        log.warning("Model file write for %s: %s", body.name, exc)
        model.sql_file_path = str(model_file_path(body.name))

    await session.commit()
    await session.refresh(model)
    log.info("SQLMesh model created: id=%d name=%s file=%s", model.id, model.name, model.sql_file_path)
    return _model_out(model)


# ─────────────────────────────────────────────────────────────
# LIST
# ─────────────────────────────────────────────────────────────

@router.get("/models", response_model=list[SqlmeshModelOut])
async def list_models(
    session: AsyncSession = Depends(get_session),
) -> list[SqlmeshModelOut]:
    result = await session.execute(
        select(SqlmeshModel).order_by(SqlmeshModel.created_at.desc())
    )
    models = result.scalars().all()
    return [_model_out(m) for m in models]


# ─────────────────────────────────────────────────────────────
# GET DETAIL
# ─────────────────────────────────────────────────────────────

@router.get("/models/{model_id}", response_model=SqlmeshModelOut)
async def get_model(
    model_id: int,
    session: AsyncSession = Depends(get_session),
) -> SqlmeshModelOut:
    m = await _get_or_404(session, model_id)
    # Refresh sql_body from disk if file exists
    disk_sql = read_model_file(m.name)
    if disk_sql:
        m.sql_body = disk_sql
    return _model_out(m)


# ─────────────────────────────────────────────────────────────
# UPDATE
# ─────────────────────────────────────────────────────────────

@router.put("/models/{model_id}", response_model=SqlmeshModelOut)
async def update_model(
    model_id: int,
    body: SqlmeshModelUpdate,
    session: AsyncSession = Depends(get_session),
) -> SqlmeshModelOut:
    """Update model SQL/config and regenerate the SQL file."""
    m = await _get_or_404(session, model_id)

    if body.sql_body is not None:
        m.sql_body = body.sql_body
    if body.kind is not None:
        m.kind = body.kind
    if body.cron is not None:
        m.cron = body.cron
    if body.time_col is not None:
        m.time_col = body.time_col
    if body.unique_key is not None:
        m.unique_key = body.unique_key
    if body.grain is not None:
        m.grain = body.grain
    if body.table_type is not None:
        m.table_type = body.table_type

    # Regenerate SQL file
    try:
        file_path = _build_and_write_model(m)
        m.sql_file_path = file_path
    except Exception as exc:
        log.warning("Model file update for %s: %s", m.name, exc)

    m.updated_at = datetime.utcnow()
    m.status = "draft"  # any edit resets to draft
    await session.commit()
    await session.refresh(m)
    return _model_out(m)


# ─────────────────────────────────────────────────────────────
# DELETE
# ─────────────────────────────────────────────────────────────

@router.delete("/models/{model_id}")
async def delete_model(
    model_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    m = await _get_or_404(session, model_id)
    # Remove SQL file from disk
    try:
        delete_model_file(m.name)
    except Exception as exc:
        log.warning("Model file delete for %s: %s", m.name, exc)
    await session.delete(m)
    await session.commit()
    return {"success": True, "deleted_id": model_id}


# ─────────────────────────────────────────────────────────────
# PLAN (dry-run)
# ─────────────────────────────────────────────────────────────

@router.post("/models/{model_id}/plan", response_model=PlanResult)
async def plan_model(
    model_id: int,
    body: PlanRequest = PlanRequest(),
    session: AsyncSession = Depends(get_session),
) -> PlanResult:
    """
    Run sqlmesh plan for this model in the given environment.
    Returns diff (added/modified/backfill_intervals) without applying.
    """
    m = await _get_or_404(session, model_id)

    # Ensure SQL file is up to date
    try:
        _build_and_write_model(m)
    except Exception as exc:
        log.warning("Pre-plan file write for %s: %s", m.name, exc)

    # Record a pending run
    run = RunHistory(
        model_id=m.id,
        model_name=m.name,
        model_type="sqlmesh",
        env=body.env,
        kind="plan",
        interval_start=body.start,
        rows_processed=0,
        status="running",
        started_at=datetime.utcnow(),
    )
    session.add(run)
    await session.commit()

    result = await run_plan(env=body.env, model_name=m.name)

    run.status = "success" if result.get("success") else "failed"
    run.error_msg = result.get("stderr") or None
    run.finished_at = datetime.utcnow()
    await session.commit()

    return PlanResult(
        success=result.get("success", False),
        added=result.get("added", []),
        modified=result.get("modified", []),
        backfill_intervals=result.get("backfill_intervals", []),
        summary=result.get("summary", ""),
        raw_output=result.get("raw_output", ""),
        stderr=result.get("stderr", ""),
    )


# ─────────────────────────────────────────────────────────────
# APPLY
# ─────────────────────────────────────────────────────────────

@router.post("/models/{model_id}/apply")
async def apply_model(
    model_id: int,
    body: ApplyRequest = ApplyRequest(),
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Run sqlmesh plan --auto-apply for this model.
    Materialises the model into Doris ODS_CACHING.
    """
    m = await _get_or_404(session, model_id)

    # Ensure ODS_CACHING and file are ready
    try:
        await dc.ensure_ods_caching()
        _build_and_write_model(m)
    except Exception as exc:
        log.warning("Pre-apply setup for %s: %s", m.name, exc)

    run = RunHistory(
        model_id=m.id,
        model_name=m.name,
        model_type="sqlmesh",
        env=body.env,
        kind="apply",
        interval_start=body.start,
        rows_processed=0,
        status="running",
        started_at=datetime.utcnow(),
    )
    session.add(run)
    m.status = "running"
    m.env = body.env
    await session.commit()

    result = await run_apply(env=body.env, model_name=m.name)

    run.status = "success" if result.get("success") else "failed"
    run.raw_output = result.get("raw_output", "")[:5000]
    run.error_msg = result.get("stderr") or None
    run.finished_at = datetime.utcnow()

    if result.get("success"):
        m.status = "production" if body.env == "prod" else "dev"
        m.last_run = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
        m.env = body.env
        m.error_msg = None
    else:
        m.status = "error"
        m.error_msg = result.get("stderr", "Apply failed")[:500]

    m.updated_at = datetime.utcnow()
    await session.commit()

    return {
        "success": result.get("success"),
        "model_id": model_id,
        "model_name": m.name,
        "env": body.env,
        "summary": result.get("summary", ""),
        "raw_output": result.get("raw_output", "")[:2000],
        "stderr": result.get("stderr", "")[:500],
    }


# ─────────────────────────────────────────────────────────────
# RUN NOW
# ─────────────────────────────────────────────────────────────

@router.post("/models/{model_id}/run")
async def run_model_now(
    model_id: int,
    body: RunRequest = RunRequest(),
    session: AsyncSession = Depends(get_session),
) -> dict:
    """Run sqlmesh run for the current interval."""
    m = await _get_or_404(session, model_id)

    run = RunHistory(
        model_id=m.id,
        model_name=m.name,
        model_type="sqlmesh",
        env=body.env,
        kind="incremental",
        rows_processed=0,
        status="running",
        started_at=datetime.utcnow(),
    )
    session.add(run)
    await session.commit()

    result = await run_now(model_name=m.name, env=body.env)

    run.status = "success" if result.get("success") else "failed"
    run.raw_output = result.get("raw_output", "")[:5000]
    run.error_msg = result.get("stderr") or None
    run.finished_at = datetime.utcnow()

    if result.get("success"):
        m.last_run = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
        m.error_msg = None
    else:
        m.error_msg = result.get("stderr", "Run failed")[:500]

    m.updated_at = datetime.utcnow()
    await session.commit()

    return {
        "success": result.get("success"),
        "run_id": run.id,
        "model_name": m.name,
        "summary": result.get("summary", ""),
    }


# ─────────────────────────────────────────────────────────────
# BACKFILL
# ─────────────────────────────────────────────────────────────

@router.post("/models/{model_id}/backfill")
async def backfill_model(
    model_id: int,
    body: BackfillRequest,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Run sqlmesh plan --restate-model for a date range.
    Rebuilds historical intervals for the model.
    """
    m = await _get_or_404(session, model_id)

    run = RunHistory(
        model_id=m.id,
        model_name=m.name,
        model_type="sqlmesh",
        env=body.env,
        kind="backfill",
        interval_start=body.start,
        interval_end=body.end,
        rows_processed=0,
        status="running",
        started_at=datetime.utcnow(),
    )
    session.add(run)
    await session.commit()

    result = await run_backfill(
        model_name=m.name,
        start=body.start,
        end=body.end,
        env=body.env,
    )

    run.status = "success" if result.get("success") else "failed"
    run.raw_output = result.get("raw_output", "")[:5000]
    run.error_msg = result.get("stderr") or None
    run.finished_at = datetime.utcnow()

    if result.get("success"):
        m.last_run = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
        m.error_msg = None
    else:
        m.error_msg = result.get("stderr", "Backfill failed")[:500]

    m.updated_at = datetime.utcnow()
    await session.commit()

    return {
        "success": result.get("success"),
        "run_id": run.id,
        "model_name": m.name,
        "start": body.start,
        "end": body.end,
        "summary": result.get("summary", ""),
    }


# ─────────────────────────────────────────────────────────────
# AUDIT
# ─────────────────────────────────────────────────────────────

@router.post("/models/{model_id}/audit", response_model=list[AuditResultOut])
async def audit_model(
    model_id: int,
    session: AsyncSession = Depends(get_session),
) -> list[AuditResultOut]:
    """
    Run sqlmesh audit for this model and persist audit results.
    """
    m = await _get_or_404(session, model_id)

    audit_rows = await run_audit(model_name=m.name)

    # Persist audit results
    out: list[AuditResultOut] = []
    for row in audit_rows:
        ar = AuditResult(
            model_id=m.id,
            model_name=m.name,
            audit_name=row.get("audit_name", "audit"),
            columns_checked="",
            result_status=row.get("result_status", "UNKNOWN"),
            failing_rows=row.get("failing_rows", 0),
            detail=row.get("detail"),
            ran_at=datetime.utcnow(),
        )
        session.add(ar)
        out.append(AuditResultOut(
            id=0,  # will be set after flush
            audit_name=ar.audit_name,
            columns_checked=ar.columns_checked,
            result_status=ar.result_status,
            failing_rows=ar.failing_rows,
            detail=ar.detail,
            ran_at=ar.ran_at,
        ))

    await session.flush()

    # Return with real IDs
    result = await session.execute(
        select(AuditResult)
        .where(AuditResult.model_id == m.id)
        .order_by(AuditResult.ran_at.desc())
        .limit(50)
    )
    db_audits = result.scalars().all()
    await session.commit()

    return [
        AuditResultOut(
            id=a.id,
            audit_name=a.audit_name,
            columns_checked=a.columns_checked,
            result_status=a.result_status,
            failing_rows=a.failing_rows,
            detail=a.detail,
            ran_at=a.ran_at,
        )
        for a in db_audits
    ]


# ─────────────────────────────────────────────────────────────
# RUN HISTORY
# ─────────────────────────────────────────────────────────────

@router.get("/models/{model_id}/runs", response_model=list[RunHistoryOut])
async def get_run_history(
    model_id: int,
    session: AsyncSession = Depends(get_session),
) -> list[RunHistoryOut]:
    m = await _get_or_404(session, model_id)
    result = await session.execute(
        select(RunHistory)
        .where(RunHistory.model_id == m.id)
        .order_by(RunHistory.started_at.desc())
        .limit(100)
    )
    runs = result.scalars().all()
    return [
        RunHistoryOut(
            id=r.id,
            model_name=r.model_name,
            model_type=r.model_type,
            env=r.env,
            kind=r.kind,
            interval_start=r.interval_start,
            interval_end=r.interval_end,
            rows_processed=r.rows_processed,
            status=r.status,
            error_msg=r.error_msg,
            started_at=r.started_at,
            finished_at=r.finished_at,
        )
        for r in runs
    ]


# ─────────────────────────────────────────────────────────────
# AUDIT RESULTS
# ─────────────────────────────────────────────────────────────

@router.get("/models/{model_id}/audits", response_model=list[AuditResultOut])
async def get_audit_results(
    model_id: int,
    session: AsyncSession = Depends(get_session),
) -> list[AuditResultOut]:
    m = await _get_or_404(session, model_id)
    result = await session.execute(
        select(AuditResult)
        .where(AuditResult.model_id == m.id)
        .order_by(AuditResult.ran_at.desc())
        .limit(100)
    )
    audits = result.scalars().all()
    return [
        AuditResultOut(
            id=a.id,
            audit_name=a.audit_name,
            columns_checked=a.columns_checked,
            result_status=a.result_status,
            failing_rows=a.failing_rows,
            detail=a.detail,
            ran_at=a.ran_at,
        )
        for a in audits
    ]
