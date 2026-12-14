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
    from app.models import Base as ModelBase  # noqa: F401 — import triggers table registration
    async with get_engine().begin() as conn:
        await conn.run_sync(ModelBase.metadata.create_all)
