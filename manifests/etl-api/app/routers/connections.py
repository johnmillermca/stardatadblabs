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
    """Delete a connection. Jobs referencing it will have connection_id set to NULL."""
    conn = await _get_or_404(session, conn_id)
    await session.delete(conn)
    await session.commit()
    log.info("Deleted connection id=%d", conn_id)
    return Response(status_code=204)


# ── Test connectivity ─────────────────────────────────────────────────────────

def _build_catalog_ddl(conn: SourceConnection, catalog_name: str) -> str:
    """Build a Doris CREATE CATALOG statement using the connection's real credentials."""
    if conn.db_type == "oracle":
        host = conn.host or "localhost"
        port = conn.port or "1521"
        pdb  = conn.oracle_pdb or "XEPDB1"
        user = conn.username or ""
        pw   = conn.password or ""
        schema = conn.oracle_schema or "CACHE_TESTING"
        jdbc_url = f"jdbc:oracle:thin:@{host}:{port}/{pdb}"
        return (
            f"CREATE CATALOG IF NOT EXISTS `{catalog_name}` PROPERTIES (\n"
            f"  'type'         = 'jdbc',\n"
            f"  'user'         = '{user}',\n"
            f"  'password'     = '{pw}',\n"
            f"  'jdbc_url'     = '{jdbc_url}',\n"
            f"  'driver_url'   = 'https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc8/21.1.0.0/ojdbc8-21.1.0.0.jar',\n"
            f"  'driver_class' = 'oracle.jdbc.driver.OracleDriver'\n"
            f");"
        )
    elif conn.db_type == "postgres":
        host = conn.host or "localhost"
        port = conn.port or "5432"
        db   = conn.pg_database or "postgres"
        user = conn.username or ""
        pw   = conn.password or ""
        jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"
        return (
            f"CREATE CATALOG IF NOT EXISTS `{catalog_name}` PROPERTIES (\n"
            f"  'type'         = 'jdbc',\n"
            f"  'user'         = '{user}',\n"
            f"  'password'     = '{pw}',\n"
            f"  'jdbc_url'     = '{jdbc_url}',\n"
            f"  'driver_url'   = 'https://repo1.maven.org/maven2/org/postgresql/postgresql/42.5.1/postgresql-42.5.1.jar',\n"
            f"  'driver_class' = 'org.postgresql.Driver'\n"
            f");"
        )
    else:  # mongodb — Doris uses a trino-connector catalog, same as the pre-provisioned 'mongodb' catalog
        hosts = conn.mongo_hosts or "localhost:27017"
        user  = conn.username or ""
        pw    = conn.password or ""
        db    = conn.mongo_database or "admin"
        rs    = conn.mongo_replica_set or ""
        auth  = conn.mongo_auth_source or "admin"
        rs_param = f"&replicaSet={rs}" if rs else ""
        mongo_url = f"mongodb://{user}:{pw}@{hosts}/{db}?authSource={auth}{rs_param}"
        return (
            f"CREATE CATALOG IF NOT EXISTS `{catalog_name}` PROPERTIES (\n"
            f"  'type'                          = 'trino-connector',\n"
            f"  'trino.connector.name'          = 'mongodb',\n"
            f"  'trino.mongodb.connection-url'  = '{mongo_url}',\n"
            f"  'trino.mongodb.schema-collection' = '_schema'\n"
            f");"
        )


@router.post("/{conn_id}/test")
async def test_connection(
    conn_id: int,
    session: AsyncSession = Depends(get_session),
) -> dict:
    """
    Test connectivity through the connection's registered Doris catalog.

    Fast path — when doris_catalog is already set on the record, the catalog
    is pre-provisioned in the cluster (internal K8s DNS).  We probe it with a
    SHOW TABLES query instead of creating a throw-away catalog, which avoids
    the external-hostname resolution problem entirely.

    Slow path — when doris_catalog is null, we build a temporary catalog from
    the saved credentials, run SHOW DATABASES, then drop it.  The host is
    resolved to an IP via etl-api's DNS before being embedded in the JDBC URL
    so that Doris FE (which cannot resolve .local names) can reach it.
    """
    conn = await _get_or_404(session, conn_id)

    schema = (
        conn.oracle_schema  if conn.db_type == "oracle"   else
        conn.pg_schema      if conn.db_type == "postgres"  else
        conn.mongo_database or "admin"
    ) or "information_schema"

    # ── Fast path: reuse an already-registered Doris catalog ─────────────────
    if conn.doris_catalog:
        catalog = conn.doris_catalog
        log.info("Testing connection id=%d via pre-registered catalog %s", conn_id, catalog)
        try:
            # Use show_tables_in_catalog which handles both JDBC and trino-connector catalogs
            tables = await dc.show_tables_in_catalog(catalog, schema)
            if tables is None:
                raise Exception("catalog probe returned no result")
            return {
                "status": "connected",
                "catalog": catalog,
                "host": conn.host or conn.mongo_hosts,
                "schema": schema,
                "table_count": len(tables),
                "tables": tables,
            }
        except Exception as exc:
            log.warning("Connection test (fast path) failed for id=%d: %s", conn_id, exc)
            raise HTTPException(502, f"Connection test failed: {exc}") from exc

    # ── Slow path: build a temporary catalog from saved credentials ──────────
    if not conn.password:
        raise HTTPException(
            422,
            "No password stored for this connection — edit it and enter the password, then test again.",
        )

    import re as _re
    slug = _re.sub(r"[^a-zA-Z0-9_]", "_", conn.name).lower()
    tmp_cat = f"t{conn.id}_{slug}_tmp"

    # Resolve hostname to IP — Doris FE cannot resolve .local names
    import socket as _socket
    _orig_host = conn.host or (conn.mongo_hosts or "").split(":")[0]
    _resolved_host: str | None = None
    if _orig_host and not _orig_host.replace(".", "").isdigit():
        try:
            _resolved_host = _socket.gethostbyname(_orig_host)
            log.info("Resolved %s → %s for catalog test", _orig_host, _resolved_host)
        except _socket.gaierror as _se:
            log.warning("Cannot resolve %s: %s — will try anyway", _orig_host, _se)

    # Shallow-clone with resolved IP substituted in
    class _C: pass
    _tc = _C()
    for _a in ["db_type", "host", "port", "username", "password",
               "oracle_cdb", "oracle_pdb", "oracle_schema",
               "pg_database", "pg_schema",
               "mongo_hosts", "mongo_database", "mongo_replica_set", "mongo_auth_source"]:
        setattr(_tc, _a, getattr(conn, _a, None))
    if _resolved_host:
        if conn.db_type in ("oracle", "postgres"):
            _tc.host = _resolved_host
        elif conn.db_type == "mongodb" and conn.mongo_hosts:
            _orig_port = conn.mongo_hosts.split(":")[-1] if ":" in conn.mongo_hosts else "27017"
            _tc.mongo_hosts = f"{_resolved_host}:{_orig_port}"

    create_ddl = _build_catalog_ddl(_tc, tmp_cat)
    log.info("Testing connection id=%d via tmp catalog %s (host=%s)",
             conn_id, tmp_cat, _resolved_host or _orig_host)

    try:
        await dc.execute("information_schema", f"DROP CATALOG IF EXISTS `{tmp_cat}`")
        await dc.execute("information_schema", create_ddl)

        result = await dc.query("information_schema",
                                f"SHOW DATABASES FROM `{tmp_cat}`", limit=100)
        databases = [r[0] for r in result["rows"]]
        table_count = 0
        tables: list[str] = []

        try:
            tbl_result = await dc.query("information_schema",
                                        f"SHOW TABLES FROM `{tmp_cat}`.`{schema}`", limit=500)
            table_count = len(tbl_result["rows"])
            tables = [r[0] for r in tbl_result["rows"]]
        except Exception:
            pass

        return {
            "status": "connected",
            "host": conn.host or conn.mongo_hosts,
            "schema": schema,
            "table_count": table_count,
            "tables": tables,
            "databases_visible": len(databases),
        }
    except Exception as exc:
        log.warning("Connection test (slow path) failed for id=%d: %s", conn_id, exc)
        raise HTTPException(502, f"Connection test failed: {exc}") from exc
    finally:
        try:
            await dc.execute("information_schema", f"DROP CATALOG IF EXISTS `{tmp_cat}`")
            log.info("Dropped tmp catalog %s", tmp_cat)
        except Exception as drop_exc:
            log.warning("Failed to drop tmp catalog %s: %s", tmp_cat, drop_exc)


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
