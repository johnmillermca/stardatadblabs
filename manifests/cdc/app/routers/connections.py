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
"""
from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Connection
from app.source_check import get_source_check

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/connections", tags=["connections"])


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


@router.post("/{conn_id}/check-prerequisites")
async def check_prerequisites(conn_id: int, session: AsyncSession = Depends(get_session)):
    conn = await session.get(Connection, conn_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    checker = get_source_check(conn)
    checks = await checker.check_prerequisites()
    return {"checks": checks}
