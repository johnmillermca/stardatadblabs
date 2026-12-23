"""
CDC API — SQLAlchemy async database setup.
Database: PostgreSQL cdc_app schema.
"""
from __future__ import annotations

import os
from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

_engine = None
_session_factory = None


def _build_url() -> str:
    return os.environ.get(
        "CDC_DATABASE_URL",
        "postgresql+asyncpg://postgres:postgres@localhost:5432/cdc_app",
    )


def get_engine():
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            _build_url(),
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,
            echo=False,
            # PostgreSQL inside the cluster does not use SSL — disable it so asyncpg
            # never attempts _create_ssl_connection (which causes ConnectionRefusedError
            # on port 5432 when SSL is not configured on the server side).
            connect_args={"ssl": False},
        )
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
        )
    return _session_factory


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    factory = get_session_factory()
    async with factory() as session:
        yield session


class Base(DeclarativeBase):
    pass


async def init_db() -> None:
    from app.models import Base as ModelBase, Tenant  # noqa: F401 — import triggers table registration

    async with get_engine().begin() as conn:
        await conn.run_sync(ModelBase.metadata.create_all)
        # ── Additive migrations ────────────────────────────────────────────────
        # ALTER TABLE … ADD COLUMN IF NOT EXISTS is idempotent in PostgreSQL 9.6+.
        # Add new columns here whenever the model gains a column so existing
        # deployments are automatically migrated on the next startup.
        for sql in [
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS tm_replicas          INTEGER NOT NULL DEFAULT 1",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS tm_slots             INTEGER NOT NULL DEFAULT 1",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS pk_column            TEXT",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS snapshot_chunk_size  INTEGER",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS timestamp_column     TEXT",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS snapshot_parallelism INTEGER",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS new_field_policy VARCHAR(20) NOT NULL DEFAULT 'extra'",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS hold_sensitive   BOOLEAN NOT NULL DEFAULT TRUE",
            "ALTER TABLE pipeline_table ADD COLUMN IF NOT EXISTS applied_layout   TEXT",
            # Enforce unique connection names per tenant (idempotent — skipped if already exists)
            """
            DO $$ BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'uq_connection_tenant_name'
              ) THEN
                ALTER TABLE connection
                  ADD CONSTRAINT uq_connection_tenant_name UNIQUE (tenant_id, name);
              END IF;
            END $$
            """,
            # Drop the event table — all CDC logs now live exclusively on the OS PVC.
            # This is idempotent: IF EXISTS prevents errors if already dropped.
            "DROP TABLE IF EXISTS event",
        ]:
            await conn.execute(__import__("sqlalchemy").text(sql))

    # Ensure the default tenant (id=1) exists.
    # Values come from env vars set in the deployment — no hardcoded strings.
    flink_rest = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
    doris_host = os.getenv("CDC_DORIS_HOST",     "stardata-fe.prod.svc.cluster.local")
    doris_port = int(os.getenv("CDC_DORIS_PORT", "9030"))

    factory = get_session_factory()
    async with factory() as session:
        existing = await session.get(Tenant, 1)
        if existing is None:
            session.add(Tenant(
                id=1,
                name="default",
                flink_rest=flink_rest,
                doris_host=doris_host,
                doris_port=doris_port,
            ))
            await session.commit()
