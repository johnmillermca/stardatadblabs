"""
Source Connections router.

Manages user-defined source connection profiles that can be referenced by
Flink ETL jobs.  Each connection stores all CDC connector parameters so the
user does not need to remember hostnames, credentials, or schema names when
building a pipeline on the canvas.

Endpoints:
  POST   /api/etl/connections          — create a new connection
  GET    /api/etl/connections          — list all connections
  GET    /api/etl/connections/{id}     — get one connection
  PUT    /api/etl/connections/{id}     — update a connection
  DELETE /api/etl/connections/{id}     — delete a connection
  POST   /api/etl/connections/{id}/test — test connectivity via Doris catalog probe
  GET    /api/etl/connections/{id}/tables  — list tables through this connection
  GET    /api/etl/connections/{id}/columns — list columns for a table
"""
from __future__ import annotations

import logging
import re

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import doris_client as dc
from app.database import get_session
from app.models import SourceConnection
from app.schemas import (
    ColumnInfoOut,
    SourceConnectionCreate,
    SourceConnectionOut,
    SourceConnectionUpdate,
    TableInfo,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/connections", tags=["connections"])


# ── helpers ───────────────────────────────────────────────────────────────────

def _catalog_name(conn: SourceConnection) -> str:
    """
    Derive a Doris external catalog name from the connection.
    Uses the stored doris_catalog if present, otherwise generates one from the
    connection name (slugified).
    """
    if conn.doris_catalog:
        return conn.doris_catalog
    slug = re.sub(r"[^a-zA-Z0-9_]", "_", conn.name).lower()
    return f"conn_{slug}"


def _conn_to_meta(conn: SourceConnection) -> dict:
    """Return the catalog/schema meta dict used by doris_client introspect calls."""
    catalog = _catalog_name(conn)
    if conn.db_type == "oracle":
        schema = conn.oracle_schema or "CACHE_TESTING"
    elif conn.db_type == "postgres":
        schema = conn.pg_schema or "public"
    else:  # mongodb
        schema = conn.mongo_database or "cache_testing"
    return {"catalog": catalog, "schema": schema}


async def _get_or_404(session: AsyncSession, conn_id: int) -> SourceConnection:
    conn = await session.get(SourceConnection, conn_id)
    if conn is None:
        raise HTTPException(404, f"Connection {conn_id} not found")
    return conn


# ── Defaults ─────────────────────────────────────────────────────────────────

@router.get("/defaults")
async def get_connection_defaults() -> dict:
    """
    Return the external (NodePort) connection parameters for each database type.
    These are the real hostnames/IPs users will recognise — not K8s internal DNS.
    Used by the UI to pre-fill the Add Connection form.
    """
    import os
    # NodePort addresses — what users type when connecting from outside the cluster.
    # Flink runs inside the cluster so it can reach these via NodePort too.
    return {
        "oracle": {
            "host":          os.getenv("ORACLE_EXT_HOST", "master2.local"),
            "port":          os.getenv("ORACLE_EXT_PORT", "30521"),
            "username":      os.getenv("ORACLE_USER",    "C##DBZUSER"),
            "oracle_cdb":    os.getenv("ORACLE_CDB",     "XE"),
            "oracle_pdb":    os.getenv("ORACLE_PDB",     "XEPDB1"),
            "oracle_schema": "",
        },
        "postgres": {
            "host":        os.getenv("PG_EXT_HOST",    "master.local"),
            "port":        os.getenv("PG_EXT_PORT",    "30532"),
            "username":    os.getenv("PG_USER",        "postgres"),
            "pg_database": os.getenv("PG_DATABASE",   "cache_testing"),
            "pg_schema":   "public",
        },
        "mongodb": {
            "mongo_hosts":       os.getenv("MONGODB_EXT_HOST", "master2.local") + ":" + os.getenv("MONGODB_EXT_PORT", "30017"),
            "username":          os.getenv("MONGODB_USER", "root"),
            "mongo_database":    "",
            "mongo_replica_set": "rs0",
        },
    }


# ── CRUD ──────────────────────────────────────────────────────────────────────

@router.post("", response_model=SourceConnectionOut, status_code=201)
async def create_connection(
    body: SourceConnectionCreate,
    session: AsyncSession = Depends(get_session),
) -> SourceConnectionOut:
    """Create a new named source connection."""
    # Check for duplicate name
    existing = await session.execute(
        select(SourceConnection).where(SourceConnection.name == body.name)
    )
    if existing.scalar_one_or_none() is not None:
        raise HTTPException(409, f"Connection named '{body.name}' already exists")

    conn = SourceConnection(
        name=body.name,
        db_type=body.db_type,
        host=body.host,
        port=body.port,
        username=body.username,
        password=body.password,
        oracle_cdb=body.oracle_cdb,
        oracle_pdb=body.oracle_pdb,
        oracle_schema=body.oracle_schema,
        pg_database=body.pg_database,
        pg_schema=body.pg_schema,
        mongo_hosts=body.mongo_hosts,
        mongo_database=body.mongo_database,
        mongo_replica_set=body.mongo_replica_set,
        mongo_auth_source=body.mongo_auth_source or "admin",
        doris_catalog=None,  # will be set after Doris catalog registration (future)
    )
    session.add(conn)
    await session.commit()
    await session.refresh(conn)
    log.info("Created source connection id=%d name=%r type=%s", conn.id, conn.name, conn.db_type)
    return SourceConnectionOut.model_validate(conn)


@router.get("", response_model=list[SourceConnectionOut])
async def list_connections(
    session: AsyncSession = Depends(get_session),
) -> list[SourceConnectionOut]:
    """List all saved source connections."""
    result = await session.execute(select(SourceConnection).order_by(SourceConnection.id))
    conns = result.scalars().all()
    return [SourceConnectionOut.model_validate(c) for c in conns]


@router.get("/{conn_id}", response_model=SourceConnectionOut)
async def get_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> SourceConnectionOut:
    conn = await _get_or_404(session, conn_id)
    return SourceConnectionOut.model_validate(conn)


@router.put("/{conn_id}", response_model=SourceConnectionOut)
async def update_connection(
    conn_id: int,
    body: SourceConnectionUpdate,
    session: AsyncSession = Depends(get_session),
) -> SourceConnectionOut:
    """Update any fields of an existing connection. Only supplied fields are changed.
    Password is only overwritten when explicitly provided and non-empty."""
    conn = await _get_or_404(session, conn_id)
    for field, value in body.model_dump(exclude_unset=True).items():
        # Never blank-out the stored password — skip if the client sent an empty string
        if field == "password" and not value:
            continue
        setattr(conn, field, value)
    await session.commit()
    await session.refresh(conn)
    log.info("Updated connection id=%d", conn_id)
    return SourceConnectionOut.model_validate(conn)


@router.delete("/{conn_id}", status_code=204, response_model=None)
async def delete_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> Response:
    """Delete a connection. Jobs referencing it will have connection_id set to NULL."""
    conn = await _get_or_404(session, conn_id)
    await session.delete(conn)
    await session.commit()
    log.info("Deleted connection id=%d", conn_id)
    return Response(status_code=204)


# ── Test connectivity ─────────────────────────────────────────────────────────

@router.post("/{conn_id}/test")
async def test_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Probe the connection by running a lightweight SHOW TABLES query through the
    matching Doris external catalog.  Returns {"status": "connected"} or raises
    a 502 with the error detail.
    """
    conn = await _get_or_404(session, conn_id)
    meta = _conn_to_meta(conn)
    try:
        tables = await dc.show_tables_in_catalog(meta["catalog"], meta["schema"])
        table_count = len(tables) if tables else 0
        return {
            "status": "connected",
            "catalog": meta["catalog"],
            "schema": meta["schema"],
            "table_count": table_count,
        }
    except Exception as exc:
        log.warning("Connection test failed for id=%d: %s", conn_id, exc)
        raise HTTPException(502, f"Connection test failed: {exc}") from exc


# ── Table / column introspection through a specific connection ─────────────────

@router.get("/{conn_id}/tables", response_model=list[TableInfo])
async def list_tables_for_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> list[TableInfo]:
    """List tables visible through this connection's Doris catalog."""
    conn = await _get_or_404(session, conn_id)
    meta = _conn_to_meta(conn)
    try:
        tables = await dc.show_tables_in_catalog(meta["catalog"], meta["schema"])
        if not tables:
            raise HTTPException(404, "No tables found — check catalog registration or connection details")
    except HTTPException:
        raise
    except Exception as exc:
        log.error("list_tables for connection %d failed: %s", conn_id, exc)
        raise HTTPException(502, f"Failed to list tables: {exc}") from exc

    return [TableInfo(name=t, source=conn.name, schema=meta["schema"]) for t in tables]


@router.get("/{conn_id}/columns", response_model=list[ColumnInfoOut])
async def list_columns_for_connection(
    conn_id: int,
    table: str,
    session: AsyncSession = Depends(get_session),
) -> list[ColumnInfoOut]:
    """List columns for a specific table through this connection's Doris catalog."""
    conn = await _get_or_404(session, conn_id)
    meta = _conn_to_meta(conn)
    try:
        cols = await dc.describe_table(meta["catalog"], meta["schema"], table)
    except Exception as exc:
        log.error("list_columns for connection %d table %s failed: %s", conn_id, table, exc)
        raise HTTPException(502, f"Failed to describe {table}: {exc}") from exc

    return [
        ColumnInfoOut(
            name=c["name"],
            type=c.get("type", "STRING"),
            nullable=c.get("nullable", True),
            key=c.get("key", False),
            comment=c.get("comment", ""),
        )
        for c in cols
    ]
