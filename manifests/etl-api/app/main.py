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

from app.database import get_engine, init_db
from app.models import Base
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
