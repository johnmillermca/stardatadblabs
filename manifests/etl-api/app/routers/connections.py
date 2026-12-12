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

def _schema_for(conn: SourceConnection) -> str:
    """Return the schema/database name to use for introspection."""
    if conn.db_type == "oracle":
        return conn.oracle_schema or "CACHE_TESTING"
    elif conn.db_type == "postgres":
        return conn.pg_schema or "public"
    else:  # mongodb
        return conn.mongo_database or "admin"


def _conn_to_meta(conn: SourceConnection) -> dict:
    """Return the catalog/schema meta dict used by SQL generator / flink_etl."""
    catalog = conn.doris_catalog or re.sub(r"[^a-zA-Z0-9_]", "_", conn.name).lower()
    return {"catalog": catalog, "schema": _schema_for(conn)}


# ── Direct-connect introspection helpers ──────────────────────────────────────

async def _oracle_tables(conn: SourceConnection) -> list[str]:
    """List tables in the Oracle schema using oracledb (thin mode, no Oracle Client)."""
    import oracledb
    host   = conn.host or "localhost"
    port   = int(conn.port or 1521)
    pdb    = conn.oracle_pdb or "XEPDB1"
    schema = conn.oracle_schema or "CACHE_TESTING"
    dsn    = f"{host}:{port}/{pdb}"
    def _run():
        with oracledb.connect(user=conn.username, password=conn.password, dsn=dsn) as db:
            with db.cursor() as cur:
                cur.execute(
                    "SELECT table_name FROM all_tables WHERE owner = :schema ORDER BY table_name",
                    schema=schema.upper(),
                )
                return [r[0] for r in cur.fetchall()]
    import asyncio
    return await asyncio.get_event_loop().run_in_executor(None, _run)


async def _oracle_columns(conn: SourceConnection, table: str) -> list[dict]:
    """Describe columns of an Oracle table using oracledb."""
    import oracledb
    host   = conn.host or "localhost"
    port   = int(conn.port or 1521)
    pdb    = conn.oracle_pdb or "XEPDB1"
    schema = conn.oracle_schema or "CACHE_TESTING"
    dsn    = f"{host}:{port}/{pdb}"
    def _run():
        with oracledb.connect(user=conn.username, password=conn.password, dsn=dsn) as db:
            with db.cursor() as cur:
                # Columns  (avoid reserved bind names :schema/:table → :owner_name/:tbl_name)
                cur.execute(
                    """SELECT column_name, data_type, nullable
                       FROM all_tab_columns
                       WHERE owner = :owner_name AND table_name = :tbl_name
                       ORDER BY column_id""",
                    owner_name=schema.upper(), tbl_name=table.upper(),
                )
                cols = [{"name": r[0], "type": r[1], "nullable": r[2] == "Y", "key": False}
                        for r in cur.fetchall()]
                # Primary keys
                cur.execute(
                    """SELECT cols.column_name
                       FROM all_constraints con
                       JOIN all_cons_columns cols
                         ON con.constraint_name = cols.constraint_name
                        AND con.owner = cols.owner
                       WHERE con.constraint_type = 'P'
                         AND con.owner = :owner_name
                         AND con.table_name = :tbl_name""",
                    owner_name=schema.upper(), tbl_name=table.upper(),
                )
                pks = {r[0] for r in cur.fetchall()}
                for c in cols:
                    c["key"] = c["name"] in pks
                return cols
    import asyncio
    return await asyncio.get_event_loop().run_in_executor(None, _run)


async def _postgres_tables(conn: SourceConnection) -> list[str]:
    """List tables in the PostgreSQL schema using asyncpg."""
    import asyncpg
    host   = conn.host or "localhost"
    port   = int(conn.port or 5432)
    db     = conn.pg_database or "postgres"
    schema = conn.pg_schema or "public"
    pg = await asyncpg.connect(
        host=host, port=port, database=db,
        user=conn.username, password=conn.password,
        timeout=10,
    )
    try:
        rows = await pg.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname=$1 ORDER BY tablename",
            schema,
        )
        return [r["tablename"] for r in rows]
    finally:
        await pg.close()


async def _postgres_columns(conn: SourceConnection, table: str) -> list[dict]:
    """Describe columns of a PostgreSQL table using asyncpg."""
    import asyncpg
    host   = conn.host or "localhost"
    port   = int(conn.port or 5432)
    db     = conn.pg_database or "postgres"
    schema = conn.pg_schema or "public"
    pg = await asyncpg.connect(
        host=host, port=port, database=db,
        user=conn.username, password=conn.password,
        timeout=10,
    )
    try:
        rows = await pg.fetch(
            """SELECT c.column_name, c.udt_name, c.is_nullable,
                      CASE WHEN kcu.column_name IS NOT NULL THEN true ELSE false END AS is_pk
               FROM information_schema.columns c
               LEFT JOIN information_schema.table_constraints tc
                 ON tc.table_schema = c.table_schema AND tc.table_name = c.table_name
                AND tc.constraint_type = 'PRIMARY KEY'
               LEFT JOIN information_schema.key_column_usage kcu
                 ON kcu.constraint_name = tc.constraint_name
                AND kcu.column_name = c.column_name
               WHERE c.table_schema = $1 AND c.table_name = $2
               ORDER BY c.ordinal_position""",
            schema, table,
        )
        return [
            {"name": r["column_name"], "type": r["udt_name"].upper(),
             "nullable": r["is_nullable"] == "YES", "key": r["is_pk"]}
            for r in rows
        ]
    finally:
        await pg.close()


async def _mongo_tables(conn: SourceConnection) -> list[str]:
    """List collections in the MongoDB database using pymongo."""
    import pymongo
    hosts    = conn.mongo_hosts or "localhost:27017"
    database = conn.mongo_database or "admin"
    rs       = conn.mongo_replica_set or ""
    auth_src = conn.mongo_auth_source or "admin"
    uri = f"mongodb://{conn.username}:{conn.password}@{hosts}/{database}?authSource={auth_src}"
    if rs:
        uri += f"&replicaSet={rs}"
    client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=10000)
    try:
        return sorted(client[database].list_collection_names())
    finally:
        client.close()


async def _mongo_columns(conn: SourceConnection, table: str) -> list[dict]:
    """Sample one document from a MongoDB collection to infer field names/types."""
    import pymongo
    hosts    = conn.mongo_hosts or "localhost:27017"
    database = conn.mongo_database or "admin"
    rs       = conn.mongo_replica_set or ""
    auth_src = conn.mongo_auth_source or "admin"
    uri = f"mongodb://{conn.username}:{conn.password}@{hosts}/{database}?authSource={auth_src}"
    if rs:
        uri += f"&replicaSet={rs}"
    type_map = {
        int: "INT", float: "DOUBLE", str: "VARCHAR", bool: "BOOLEAN",
        bytes: "BINARY", list: "ARRAY", dict: "OBJECT",
    }
    client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=10000)
    try:
        doc = client[database][table].find_one()
        if not doc:
            return [{"name": "_id", "type": "STRING", "nullable": False, "key": True}]
        return [
            {
                "name": k,
                "type": type_map.get(type(v), "STRING"),
                "nullable": True,
                "key": k == "_id",
            }
            for k, v in doc.items()
        ]
    finally:
        client.close()


def _clean_db_error(exc: Exception) -> str:
    """Convert a raw DB exception into a short user-readable message."""
    s = str(exc)
    if re.search(r"ORA-01017|invalid username/password|logon denied", s, re.I):
        return "Wrong username or password"
    if re.search(r"ORA-12514|service.*not.*found", s, re.I):
        return "Database / service name not found — check PDB name"
    if re.search(r"ORA-12541|TNS:no listener|connection refused|timed out|No route", s, re.I):
        return "Cannot reach host — check hostname and port"
    if re.search(r"password authentication failed|28P01", s, re.I):
        return "Wrong username or password"
    if re.search(r"does not exist", s, re.I):
        return "Database or schema not found — check the database/schema fields"
    if re.search(r"Authentication failed|bad auth|Unauthorized", s, re.I):
        return "Wrong username or password"
    return s[:300] if s else "Connection failed"


async def _get_or_404(session: AsyncSession, conn_id: int) -> SourceConnection:
    # populate_existing=True forces a fresh SELECT even if the identity map
    # already has this object cached (needed when doris_catalog was set after startup).
    conn = await session.get(SourceConnection, conn_id, options=[], populate_existing=True)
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
            "host":          os.getenv("ORACLE_EXT_HOST", "192.168.1.62"),
            "port":          os.getenv("ORACLE_EXT_PORT", "30521"),
            "username":      os.getenv("ORACLE_USER",    "C##DBZUSER"),
            "oracle_cdb":    os.getenv("ORACLE_CDB",     "XE"),
            "oracle_pdb":    os.getenv("ORACLE_PDB",     "XEPDB1"),
            "oracle_schema": "",
        },
        "postgres": {
            "host":        os.getenv("PG_EXT_HOST",    "192.168.1.50"),
            "port":        os.getenv("PG_EXT_PORT",    "30532"),
            "username":    os.getenv("PG_USER",        "postgres"),
            "pg_database": os.getenv("PG_DATABASE",   "cache_testing"),
            "pg_schema":   "public",
        },
        "mongodb": {
            "mongo_hosts":       os.getenv("MONGODB_EXT_HOST", "192.168.1.62") + ":" + os.getenv("MONGODB_EXT_PORT", "30017"),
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
    """
    Delete a source connection.

    Before deleting:
    1. Find every FlinkJob that references this connection and is running.
    2. Cancel the Flink session for each such job.
    3. Mark those jobs status=error with a clear message.

    The FlinkJob.connection_id FK is ON DELETE SET NULL, so after the
    SourceConnection row is gone the jobs retain their history but
    connection_id becomes NULL — they cannot be restarted without
    re-assigning a connection.
    """
    from sqlalchemy import select as _select
    from app.models import FlinkJob as _FlinkJob
    from app import flink_client as _fc

    conn = await _get_or_404(session, conn_id)
    conn_name = conn.name

    # Cancel any running Flink jobs that use this source connection
    result = await session.execute(
        _select(_FlinkJob).where(
            _FlinkJob.connection_id == conn_id,
            _FlinkJob.status == "running",
        )
    )
    running_jobs = result.scalars().all()
    for job in running_jobs:
        # Cancel Flink session / job — best-effort
        if job.flink_session_handle:
            try:
                await _fc.close_session(job.flink_session_handle)
            except Exception as _e:
                log.warning("Could not cancel session for job %d: %s", job.id, _e)
        elif job.flink_job_id:
            try:
                await _fc.cancel_job(job.flink_job_id)
            except Exception as _e:
                log.warning("Could not cancel flink job %s: %s", job.flink_job_id, _e)
        job.status = "error"
        job.error_msg = f"Source connection '{conn_name}' was deleted — re-assign a connection before restarting"
        job.flink_session_handle = None
        log.info("Marked job %d as error (connection %d deleted)", job.id, conn_id)

    if running_jobs:
        await session.flush()  # write job updates before FK row is gone

    await session.delete(conn)
    await session.commit()
    log.info("Deleted connection id=%d name=%r (%d running jobs cancelled)", conn_id, conn_name, len(running_jobs))
    return Response(status_code=204)


# ── Test connectivity ─────────────────────────────────────────────────────────

@router.post("/{conn_id}/test")
async def test_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Test connectivity by connecting directly to the source database and listing tables.
    Uses oracledb (Oracle), asyncpg (PostgreSQL), or pymongo (MongoDB).
    """
    conn = await _get_or_404(session, conn_id)
    if not conn.password:
        raise HTTPException(422, "No password stored — edit the connection and enter the password")
    log.info("Testing connection id=%d name=%r type=%s", conn_id, conn.name, conn.db_type)
    try:
        if conn.db_type == "oracle":
            tables = await _oracle_tables(conn)
        elif conn.db_type == "postgres":
            tables = await _postgres_tables(conn)
        else:
            tables = await _mongo_tables(conn)
        return {
            "status": "connected",
            "host": conn.host or conn.mongo_hosts,
            "schema": _schema_for(conn),
            "table_count": len(tables),
            "tables": tables,
        }
    except HTTPException:
        raise
    except Exception as exc:
        log.warning("Connection test failed for id=%d: %s", conn_id, exc)
        raise HTTPException(502, _clean_db_error(exc)) from exc


# ── Table / column introspection — direct connections, no Doris dependency ────

@router.get("/{conn_id}/tables", response_model=list[TableInfo])
async def list_tables_for_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> list[TableInfo]:
    """
    List tables directly from the source database using the stored credentials.
    Oracle → oracledb (thin),  PostgreSQL → asyncpg,  MongoDB → pymongo.
    """
    conn = await _get_or_404(session, conn_id)
    log.info("list_tables: conn id=%d name=%r type=%s", conn_id, conn.name, conn.db_type)
    try:
        if conn.db_type == "oracle":
            tables = await _oracle_tables(conn)
        elif conn.db_type == "postgres":
            tables = await _postgres_tables(conn)
        else:
            tables = await _mongo_tables(conn)
    except HTTPException:
        raise
    except Exception as exc:
        log.error("list_tables for connection %d failed: %s", conn_id, exc)
        raise HTTPException(502, _clean_db_error(exc)) from exc

    if not tables:
        raise HTTPException(404, f"No tables found in schema '{_schema_for(conn)}' — verify the Schema field on the connection")

    schema = _schema_for(conn)
    return [TableInfo(name=t, source=conn.name, schema=schema) for t in tables]


@router.get("/{conn_id}/columns", response_model=list[ColumnInfoOut])
async def list_columns_for_connection(
    conn_id: int,
    table: str,
    session: AsyncSession = Depends(get_session),
) -> list[ColumnInfoOut]:
    """
    Describe columns directly from the source database.
    Oracle → oracledb (thin),  PostgreSQL → asyncpg,  MongoDB → pymongo (sample doc).
    """
    conn = await _get_or_404(session, conn_id)
    log.info("list_columns: conn id=%d name=%r table=%s", conn_id, conn.name, table)
    try:
        if conn.db_type == "oracle":
            cols = await _oracle_columns(conn, table)
        elif conn.db_type == "postgres":
            cols = await _postgres_columns(conn, table)
        else:
            cols = await _mongo_columns(conn, table)
    except HTTPException:
        raise
    except Exception as exc:
        log.error("list_columns for connection %d table %s failed: %s", conn_id, table, exc)
        raise HTTPException(502, _clean_db_error(exc)) from exc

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
