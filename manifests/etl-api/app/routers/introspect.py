"""
Schema introspection router.

The /introspect/sources endpoint returns a live connectivity status for each
saved source connection (dynamic — reads from the SourceConnection table).

NOTE: The old /introspect/tables and /introspect/columns endpoints used a
hardcoded SOURCES dict (oracle_cache_testing catalog, CACHE_TESTING schema)
and silently bypassed the user-configured source connections.  They have been
replaced by the connection-scoped endpoints on the connections router:

  GET /api/etl/connections/{id}/tables   — list tables via the saved connection
  GET /api/etl/connections/{id}/columns  — list columns via the saved connection

The canvas and all other callers must use those endpoints instead.
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import doris_client as dc
from app.database import get_session
from app.models import SourceConnection
from app.schemas import SourceInfo

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/introspect", tags=["introspect"])


@router.get("/sources", response_model=list[SourceInfo])
async def list_sources(
    session: AsyncSession = Depends(get_session),
) -> list[SourceInfo]:
    """
    Return live connectivity status for every saved source connection.
    Probes each connection's registered Doris catalog with a lightweight
    SHOW TABLES query.  Status is 'connected' or 'unreachable'.
    """
    result = await session.execute(
        select(SourceConnection).order_by(SourceConnection.id)
    )
    conns = result.scalars().all()

    out: list[SourceInfo] = []
    for conn in conns:
        # Derive the catalog name the same way connections.py does
        import re
        slug = re.sub(r"[^a-zA-Z0-9_]", "_", conn.name).lower()
        catalog = conn.doris_catalog or f"conn_{slug}"

        if conn.db_type == "oracle":
            schema = conn.oracle_schema or "CACHE_TESTING"
            kind   = "JDBC · LogMiner CDC"
        elif conn.db_type == "postgres":
            schema = conn.pg_schema or "public"
            kind   = "JDBC · pgoutput WAL"
        else:
            schema = conn.mongo_database or "cache_testing"
            kind   = "MongoDB · Change Streams"

        try:
            tables = await dc.show_tables_in_catalog(catalog, schema)
            status = "connected" if tables is not None else "unknown"
        except Exception as exc:
            log.warning("Source probe failed for connection %d (%s): %s", conn.id, conn.name, exc)
            status = "unreachable"

        out.append(
            SourceInfo(
                id=str(conn.id),
                name=conn.name,
                catalog=catalog,
                schema=schema,
                kind=kind,
                status=status,
            )
        )
    return out


@router.get("/tables")
async def list_tables_deprecated() -> None:
    raise HTTPException(
        410,
        detail=(
            "This endpoint has been removed. "
            "Use GET /api/etl/connections/{id}/tables instead — "
            "it uses the credentials from your saved source connection."
        ),
    )


@router.get("/columns")
async def list_columns_deprecated() -> None:
    raise HTTPException(
        410,
        detail=(
            "This endpoint has been removed. "
            "Use GET /api/etl/connections/{id}/columns?table=TABLE instead — "
            "it uses the credentials from your saved source connection."
        ),
    )
