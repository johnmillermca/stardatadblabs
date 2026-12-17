"""
CDC API — FastAPI entrypoint.

Mounts all routers:
  /api/cdc/health          — health check
  /api/cdc/stats           — KPI summary for home-page tile
  /api/cdc/connections/    — dynamic source connection profiles (CRUD + test + introspect)
  /api/cdc/sources/        — pipeline CRUD (one source per connection)
  /api/cdc/collections/    — pipeline_table CRUD and field-map
  /api/cdc/releases/       — release (draft → in review → approved → live)
  /api/cdc/alerts/         — alert queue
  /api/cdc/jobs/           — Flink job control (start, pause, resume, resync, sql preview)
  /api/cdc/metrics/        — cached metrics from monitor
  /api/cdc/settings/       — source settings and workspace defaults
  /api/cdc/logs/           — capture/routing/apply pipeline logs (Oracle redo log, WAL, oplog)

Database: PostgreSQL cdc_app (async via SQLAlchemy asyncpg)
Tables are created with create_all on startup.
"""
from __future__ import annotations

import logging
import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.database import init_db
from app.routers import (
    alerts,
    collections,
    connections,
    flink_cluster,
    jobs,
    logs,
    metrics,
    processes,
    releases,
    settings,
    sources,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
)
log = logging.getLogger(__name__)

app = FastAPI(
    title="StarData CDC API",
    description=(
        "Backend for the StarData CDC Replication console. "
        "Replicates MongoDB, PostgreSQL and Oracle sources into Doris via Flink CDC. "
        "Sources configured via /api/cdc/connections (dynamic). "
        "Target: Doris (ods_* databases)."
    ),
    version="1.0.0",
    docs_url="/api/cdc/docs",
    openapi_url="/api/cdc/openapi.json",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://console.stardatadb.com",
        "http://localhost:8080",
        "http://localhost:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Routers ───────────────────────────────────────────────────
app.include_router(connections.router)
app.include_router(connections.doris_router)
app.include_router(connections.doris_query_router)
app.include_router(sources.router)
app.include_router(collections.router)
app.include_router(releases.router)
app.include_router(alerts.router)
app.include_router(jobs.router)
app.include_router(metrics.router)
app.include_router(settings.router)
app.include_router(logs.router)
app.include_router(processes.router)
# Flink cluster management — Task Manager scaling, slots, memory
app.include_router(flink_cluster.router)
app.include_router(flink_cluster.sources_router)


@app.on_event("startup")
async def on_startup() -> None:
    await init_db()
    log.info("CDC API started — DB tables ensured.")


@app.get("/api/cdc/health")
async def health() -> dict:
    return {"status": "ok", "service": "cdc-api"}


@app.get("/api/cdc/stats")
async def stats() -> dict:
    """KPI summary for the StarData console home-page CDC tile."""
    from sqlalchemy import select, text
    from app.database import get_session_factory
    from app.models import Pipeline, PipelineTable

    factory = get_session_factory()
    async with factory() as session:
        pipeline_rows = (await session.execute(select(Pipeline.status))).scalars().all()
        running = sum(1 for s in pipeline_rows if s == "running")
        failed  = sum(1 for s in pipeline_rows if s == "error")
        total   = len(pipeline_rows)

        table_count = (await session.execute(
            text("SELECT COUNT(*) FROM pipeline_table")
        )).scalar_one_or_none() or 0

    return {
        "pipelines_running": running,
        "failed_24h": failed,
        "total_sources": total,
        "total_tables": int(table_count),
    }


@app.get("/api/cdc/")
async def root() -> dict:
    return {
        "service": "StarData CDC API",
        "version": "1.2.0",
        "endpoints": [
            "/api/cdc/health",
            "/api/cdc/docs",
            "/api/cdc/stats",
            "/api/cdc/connections",
            "/api/cdc/sources",
            "/api/cdc/collections",
            "/api/cdc/releases",
            "/api/cdc/alerts",
            "/api/cdc/jobs",
            "/api/cdc/metrics",
            "/api/cdc/settings",
            "/api/cdc/logs",
            "/api/cdc/process",
            "/api/cdc/flink/cluster",
        ],
    }
