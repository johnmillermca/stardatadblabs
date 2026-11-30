"""
ETL API — FastAPI entrypoint.

Mounts all routers:
  /api/etl/introspect/   — source catalog introspection
  /api/etl/doris/        — Doris DDL helpers (ensure ODS_CACHING, create tables)
  /api/etl/cdc/          — Flink CDC pipeline CRUD
  /api/etl/flink/        — Flink ETL canvas job CRUD
  /api/etl/sqlmesh/      — SQLMesh ETL model CRUD + plan/apply/run/backfill/audit

Database: PostgreSQL etl_api (async via SQLAlchemy asyncpg)
Tables are created with create_all on startup.
"""
from __future__ import annotations

import logging
import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import select, text

from app.database import get_engine, get_session_factory, init_db
from app.models import Base, CdcPipeline, FlinkJob, RunHistory, SqlmeshModel
from app.routers import cdc, doris_ddl, flink_etl, introspect, sqlmesh_etl

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
)
log = logging.getLogger(__name__)

app = FastAPI(
    title="StarData ETL API",
    description=(
        "Backend for Flink CDC, Flink ETL and SQLMesh ETL Studio. "
        "Sources: Oracle CACHE_TESTING, MongoDB cache_testing, PostgreSQL cache_testing. "
        "Target: Doris ODS_CACHING (native or Iceberg)."
    ),
    version="1.0.0",
    docs_url="/api/etl/docs",
    openapi_url="/api/etl/openapi.json",
)

# ─── CORS ──────────────────────────────────────────────────────
# Allow the StarData console (stardata.stardatadb.com) and local dev
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://stardata.stardatadb.com",
        "http://localhost:8080",
        "http://localhost:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Routers ───────────────────────────────────────────────────
app.include_router(introspect.router)
app.include_router(doris_ddl.router)
app.include_router(cdc.router)
app.include_router(flink_etl.router)
app.include_router(sqlmesh_etl.router)


# ─── Startup: create all ORM tables ───────────────────────────
@app.on_event("startup")
async def on_startup() -> None:
    """
    Create PostgreSQL tables if they don't exist.
    This is idempotent: safe to run on every startup.
    """
    await init_db()
    log.info("ETL API started — DB tables ensured.")


# ─── Health check ─────────────────────────────────────────────
@app.get("/api/etl/health")
async def health() -> dict:
    return {"status": "ok", "service": "etl-api"}


# ─── Stats — single-call KPI summary for the home page tile ───
@app.get("/api/etl/stats")
async def stats() -> dict:
    """
    Return aggregate counts for the home-page ETL Studio KPI tile and the
    ETL hub engine-tile counters.  All queries are cheap PG SELECTs against
    the etl_api state DB.

    Response:
      {
        "cdc":     { "total": N, "running": N, "error": N },
        "flink":   { "total": N, "running": N, "error": N },
        "sqlmesh": { "total": N, "running": N, "error": N,
                     "last_run": "<ISO>" | null },
        "summary": { "pipelines_running": N, "failed_24h": N,
                     "next_run": "<cron>" | null }
      }
    """
    factory = get_session_factory()
    async with factory() as session:
        # CDC
        cdc_rows = (await session.execute(select(CdcPipeline.status))).scalars().all()
        cdc_running = sum(1 for s in cdc_rows if s == "running")
        cdc_error   = sum(1 for s in cdc_rows if s == "error")

        # Flink ETL
        flink_rows = (await session.execute(select(FlinkJob.status))).scalars().all()
        flink_running = sum(1 for s in flink_rows if s == "running")
        flink_error   = sum(1 for s in flink_rows if s == "error")

        # SQLMesh
        sm_rows = (await session.execute(
            select(SqlmeshModel.status, SqlmeshModel.last_run, SqlmeshModel.cron)
        )).all()
        sm_running = sum(1 for r in sm_rows if r.status == "running")
        sm_error   = sum(1 for r in sm_rows if r.status == "error")

        # Latest successful run across all models
        last_run_row = (await session.execute(
            select(RunHistory.finished_at)
            .where(RunHistory.status == "success")
            .order_by(RunHistory.finished_at.desc())
            .limit(1)
        )).scalar_one_or_none()
        last_run_str = last_run_row.isoformat() if last_run_row else None

        # Next run: pick the cron from any model that is active / idle (first alphabetically)
        next_cron: str | None = None
        for r in sorted(sm_rows, key=lambda x: x.cron or ""):
            if r.cron and r.status in ("idle", "ready", "applied"):
                next_cron = r.cron
                break

        # Failed runs in the last 24 hours across all model types
        failed_24h_row = (await session.execute(
            text(
                "SELECT COUNT(*) FROM run_history "
                "WHERE status='error' "
                "AND started_at > NOW() - INTERVAL '24 hours'"
            )
        )).scalar_one()

    total_running = cdc_running + flink_running + sm_running

    return {
        "cdc": {
            "total":   len(cdc_rows),
            "running": cdc_running,
            "error":   cdc_error,
        },
        "flink": {
            "total":   len(flink_rows),
            "running": flink_running,
            "error":   flink_error,
        },
        "sqlmesh": {
            "total":   len(sm_rows),
            "running": sm_running,
            "error":   sm_error,
            "last_run": last_run_str,
        },
        "summary": {
            "pipelines_running": total_running,
            "failed_24h":        int(failed_24h_row or 0),
            "next_run":          next_cron,
        },
    }


@app.get("/api/etl/")
async def root() -> dict:
    return {
        "service": "StarData ETL API",
        "version": "1.0.0",
        "endpoints": [
            "/api/etl/health",
            "/api/etl/docs",
            "/api/etl/introspect/sources",
            "/api/etl/doris/ensure-ods-caching",
            "/api/etl/cdc/pipelines",
            "/api/etl/flink/jobs",
            "/api/etl/sqlmesh/models",
        ],
    }
