"""
CDC API — connections router.

Endpoints:
  GET  /api/cdc/connections               — list all connections
  POST /api/cdc/connections               — create a connection
  GET  /api/cdc/connections/{id}          — get one connection
  PUT  /api/cdc/connections/{id}          — update a connection
  DELETE /api/cdc/connections/{id}        — delete a connection
  POST /api/cdc/connections/{id}/test     — test connectivity
  GET  /api/cdc/connections/{id}/databases — list source databases
  GET  /api/cdc/connections/{id}/tables   — list tables/collections in a database
  GET  /api/cdc/connections/{id}/columns  — introspect columns for a table
"""
from __future__ import annotations

import logging
import os
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Connection, Tenant
from app.source_check import get_source_check
from app.process_engine import is_sensitive_name, preview_table_plan

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/connections", tags=["connections"])

# ── Doris target connections ──────────────────────────────────────────────────
# A separate mini-router under /api/cdc/doris-connections so the UI can
# populate the "Doris target → Connection" dropdown in Setup Step 3.
doris_router = APIRouter(prefix="/api/cdc/doris-connections", tags=["doris-connections"])

# A separate mini-router for /api/cdc/doris/* queries (databases, tables in Doris)
doris_query_router = APIRouter(prefix="/api/cdc/doris", tags=["doris-query"])


@doris_router.get("")
async def list_doris_connections(session: AsyncSession = Depends(get_session)):
    """
    Return a list of configured Doris target connections.

    For now StarData runs a single Doris cluster (the platform's own Apache
    Doris / StarRocks FE).  We read the host/port from the Tenant row (seeded
    from env vars CDC_DORIS_HOST / CDC_DORIS_PORT at startup) and compose a
    friendly name.  User / password come from the env vars
    CDC_DORIS_USER / CDC_DORIS_PASSWORD.
    """
    tenant = await session.get(Tenant, 1)
    host   = (tenant.doris_host if tenant else None) or os.getenv("CDC_DORIS_HOST", "stardata-fe.prod.svc.cluster.local")
    port   = (tenant.doris_port if tenant else None) or int(os.getenv("CDC_DORIS_PORT", "9030"))
    user   = os.getenv("CDC_DORIS_USER", "root")
    return [
        {
            "id":   1,
            "name": f"StarData (Doris) · {host}:{port}",
            "host": host,
            "port": port,
            "user": user,
        }
    ]


@doris_query_router.get("/databases")
async def list_doris_databases():
    """
    Return all databases in the Doris cluster.

    Used by the Add Table modal to populate the Doris target database dropdown.
    Connects via MySQL protocol using CDC_DORIS_* env vars.
    """
    import pymysql
    host = os.getenv("CDC_DORIS_HOST", "stardata-fe.prod.svc.cluster.local")
    port = int(os.getenv("CDC_DORIS_MYSQL_PORT", os.getenv("CDC_DORIS_PORT", "9030")))
    user = os.getenv("CDC_DORIS_USER", "root")
    pw   = os.getenv("CDC_DORIS_PASSWORD", "")
    try:
        conn = pymysql.connect(
            host=host, port=port,
            user=user, password=pw,
            connect_timeout=5,
        )
        cur = conn.cursor()
        cur.execute("SHOW DATABASES")
        # Skip built-in Doris databases
        skip = {"information_schema", "mysql", "__internal_schema", "_statistics_"}
        dbs = [r[0] for r in cur.fetchall() if r[0] not in skip]
        conn.close()
        return {"databases": dbs}
    except Exception as e:
        raise HTTPException(503, f"Could not connect to Doris: {e}")


@doris_query_router.get("/databases/{db_name}/tables")
async def list_doris_tables(db_name: str):
    """Return all tables in a Doris database."""
    import pymysql
    host = os.getenv("CDC_DORIS_HOST", "stardata-fe.prod.svc.cluster.local")
    port = int(os.getenv("CDC_DORIS_MYSQL_PORT", os.getenv("CDC_DORIS_PORT", "9030")))
    user = os.getenv("CDC_DORIS_USER", "root")
    pw   = os.getenv("CDC_DORIS_PASSWORD", "")
    try:
        conn = pymysql.connect(
            host=host, port=port,
            user=user, password=pw,
            database=db_name,
            connect_timeout=5,
        )
        cur = conn.cursor()
        cur.execute("SHOW TABLES")
        tables = [r[0] for r in cur.fetchall()]
        conn.close()
        return {"database": db_name, "tables": tables}
    except Exception as e:
        raise HTTPException(503, f"Could not list tables in Doris {db_name}: {e}")


class ConnectionIn(BaseModel):
    name:        str
    source_type: str          # mongodb | postgresql | oracle
    host:        str
    port:        int
    username:    str
    password:    str
    database:    Optional[str] = None
    extra_opts:  Optional[str] = None
    tenant_id:   int = 1


class ConnectionOut(BaseModel):
    id:          int
    name:        str
    source_type: str
    host:        str
    port:        int
    username:    str
    database:    Optional[str]
    tenant_id:   int

    class Config:
        from_attributes = True


@router.get("", response_model=list[ConnectionOut])
async def list_connections(
    source_type: Optional[str] = None,
    session: AsyncSession = Depends(get_session),
):
    q = select(Connection)
    if source_type:
        q = q.where(Connection.source_type == source_type)
    rows = (await session.execute(q)).scalars().all()
    return rows


@router.post("", response_model=ConnectionOut, status_code=201)
async def create_connection(
    body: ConnectionIn,
    session: AsyncSession = Depends(get_session),
):
    existing = (await session.execute(
        select(Connection).where(Connection.name == body.name, Connection.tenant_id == body.tenant_id)
    )).scalars().first()
    if existing:
        raise HTTPException(409, f"A connection named \"{body.name}\" already exists")
    conn = Connection(**body.model_dump())
    session.add(conn)
    await session.commit()
    await session.refresh(conn)
    return conn


@router.get("/{conn_id}", response_model=ConnectionOut)
async def get_connection(conn_id: int, session: AsyncSession = Depends(get_session)):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    return conn


@router.put("/{conn_id}", response_model=ConnectionOut)
async def update_connection(
    conn_id: int,
    body: ConnectionIn,
    session: AsyncSession = Depends(get_session),
):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    # Only check for name collision when the name is being changed
    if body.name != conn.name:
        existing = (await session.execute(
            select(Connection).where(
                Connection.name == body.name,
                Connection.tenant_id == body.tenant_id,
                Connection.id != conn_id,
            )
        )).scalars().first()
        if existing:
            raise HTTPException(409, f"A connection named \"{body.name}\" already exists")
    for k, v in body.model_dump(exclude_unset=True).items():
        setattr(conn, k, v)
    await session.commit()
    await session.refresh(conn)
    return conn


@router.delete("/{conn_id}", status_code=204)
async def delete_connection(conn_id: int, session: AsyncSession = Depends(get_session)):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    await session.delete(conn)
    await session.commit()


@router.post("/{conn_id}/test")
async def test_connection(conn_id: int, session: AsyncSession = Depends(get_session)):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    checker = get_source_check(conn)
    result = await checker.test_connection()
    return result


@router.get("/{conn_id}/databases")
async def list_databases(conn_id: int, session: AsyncSession = Depends(get_session)):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    checker = get_source_check(conn)
    databases = await checker.list_databases()
    return {"databases": databases}


@router.get("/{conn_id}/tables")
async def list_tables(
    conn_id: int,
    database: str,
    session: AsyncSession = Depends(get_session),
):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    checker = get_source_check(conn)
    tables = await checker.list_tables(database)
    return {"database": database, "tables": tables}


@router.get("/{conn_id}/columns")
async def list_columns(
    conn_id: int,
    table: str,
    database: Optional[str] = None,
    schema: Optional[str] = None,
    session: AsyncSession = Depends(get_session),
):
    """
    Introspect columns for a single table.

    For RDBMS sources the ``table`` param is the bare table name and
    ``schema`` / ``database`` narrow the lookup.  For MongoDB ``table`` is
    the collection name and ``database`` is the db name.

    Returns a list of:
      {name, type, pct, sample, key, sensitive}
    """
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    # Resolve the database to pass to sample_collection.
    # Priority: explicit query param > conn.database
    db = database or schema or conn.database or ""

    checker = get_source_check(conn)

    # For Oracle the schema is the database concept; pass it correctly.
    # sample_collection(database, collection) for all checker types.
    # PostgreSQL: a table that is already schema-qualified ("public.orders", as listed by
    # /tables) is used as is; `schema` is the real schema only when it differs from the database.
    collection = (f"{schema}.{table}" if schema and schema != db and "." not in table
                  and conn.source_type.lower() == "postgresql" else table)

    try:
        raw = await checker.sample_collection(db, collection)
    except Exception as exc:
        log.warning("columns introspection failed conn=%s table=%s: %s", conn_id, table, exc)
        raise HTTPException(500, f"Could not introspect table: {exc}") from exc

    # Normalise the varying field names returned by each checker implementation
    # into the shape the UI expects: {name, type, pct, sample, key, sensitive}
    result = []
    for r in raw:
        name = r.get("field_name") or r.get("name") or ""
        typ  = r.get("bson_types") or r.get("type") or ""
        pct  = r.get("presence_pct") if r.get("presence_pct") is not None else r.get("pct")
        samp = r.get("sample_value") or r.get("sample") or ""
        key  = bool(r.get("key", False))
        sensitive = is_sensitive_name(name)   # name heuristic shared with the new-field policy
        result.append({"name": name, "type": typ, "pct": pct, "sample": samp,
                        "key": key, "sensitive": sensitive})
    return result


class PlanPreviewIn(BaseModel):
    tables: list[dict]     # [{source_database, collection_name, doris_db?, doris_table?, write_mode?, delete_mode?, field_rules?}]


@router.post("/{conn_id}/plan-preview")
async def plan_preview(conn_id: int, body: PlanPreviewIn, session: AsyncSession = Depends(get_session)):
    """What every listed table will look like in Doris for the chosen write mode, delete
    handling and field rules (computed by the same code that generates the real jobs;
    nothing is created or changed)."""
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    out = []
    for spec in body.tables:
        try:
            out.append({"ok": True, **await preview_table_plan(conn, conn.source_type.lower(), spec)})
        except Exception as exc:
            out.append({"ok": False, "source_database": spec.get("source_database"),
                        "collection_name": spec.get("collection_name"), "error": str(exc)})
    return {"tables": out}


@router.post("/{conn_id}/check-prerequisites")
async def check_prerequisites(conn_id: int, session: AsyncSession = Depends(get_session)):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    checker = get_source_check(conn)
    checks = await checker.check_prerequisites()
    return {"checks": checks}
