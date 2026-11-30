"""
Async SQLAlchemy database engine and session factory.
Database: PostgreSQL  etl_api  on postgresql.prod.svc.cluster.local:5432
"""
from __future__ import annotations

import logging
import os

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .models import Base

log = logging.getLogger(__name__)

# Prefer the full DATABASE_URL from the environment (set by deployment.yaml
# via K8s env var interpolation).  Fall back to constructing it from parts.
_pg_host = os.getenv("PG_HOST", "postgresql.prod.svc.cluster.local")
_pg_port = os.getenv("PG_PORT", "5432")
_pg_db   = os.getenv("ETL_DB_NAME", "etl_api")
_pg_user = os.getenv("PG_USER", "postgres")
_pg_pass = os.getenv("ETL_PG_PASS", os.getenv("PG_PASSWORD", ""))

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    f"postgresql+asyncpg://{_pg_user}:{_pg_pass}@{_pg_host}:{_pg_port}/{_pg_db}",
)

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            DATABASE_URL,
            echo=False,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,
        )
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            get_engine(),
            expire_on_commit=False,
            class_=AsyncSession,
        )
    return _session_factory


async def get_session() -> AsyncSession:
    """FastAPI dependency — yields an AsyncSession."""
    factory = get_session_factory()
    async with factory() as session:
        yield session


async def init_db() -> None:
    """Create all tables (idempotent). Called at app startup."""
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    log.info("ETL API database schema ready — DATABASE_URL configured")
