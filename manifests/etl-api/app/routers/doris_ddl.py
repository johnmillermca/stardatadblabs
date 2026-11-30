"""
Doris DDL router.
Handles ODS_CACHING creation and target table DDL.
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from app import doris_client as dc
from app.schemas import ColumnInfo

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/doris", tags=["doris-ddl"])


class CreateTableRequest(BaseModel):
    table_name: str
    columns: list[ColumnInfo]
    primary_keys: list[str]
    table_type: str = "native"   # native | iceberg


@router.post("/ensure-ods-caching")
async def ensure_ods_caching() -> dict:
    """Create ODS_CACHING database in Doris if it does not exist."""
    try:
        await dc.ensure_ods_caching()
        return {"success": True, "message": "ODS_CACHING database is ready."}
    except Exception as exc:
        log.error("ensure_ods_caching failed: %s", exc)
        raise HTTPException(502, f"Doris error: {exc}") from exc


@router.post("/create-table")
async def create_table(req: CreateTableRequest) -> dict:
    """
    Create a table in ODS_CACHING.
    - native: Doris Merge-on-Write (UNIQUE KEY) table
    - iceberg: Creates table in Polaris Iceberg catalog via REST API
    """
    cols = [{"name": c.name, "type": c.type} for c in req.columns]
    if req.table_type == "iceberg":
        try:
            ident = await dc.create_iceberg_table(
                req.table_name, cols, req.primary_keys, namespace="ODS_CACHING"
            )
            return {
                "success": True,
                "message": f"Iceberg table {ident} created in Polaris catalog.",
                "ddl": f"-- Iceberg table {ident} (via Polaris REST catalog)",
            }
        except Exception as exc:
            log.error("create_iceberg_table %s failed: %s", req.table_name, exc)
            raise HTTPException(502, f"Polaris error: {exc}") from exc
    try:
        ddl = await dc.create_ods_table_native(req.table_name, cols, req.primary_keys)
        return {"success": True, "message": f"Table ODS_CACHING.{req.table_name} created.", "ddl": ddl}
    except Exception as exc:
        log.error("create_table %s failed: %s", req.table_name, exc)
        raise HTTPException(502, f"Doris DDL error: {exc}") from exc


@router.get("/tables")
async def list_ods_tables() -> dict:
    """List all tables in ODS_CACHING."""
    try:
        await dc.ensure_ods_caching()
        tables = await dc.list_tables_internal("ODS_CACHING")
        return {"success": True, "database": "ODS_CACHING", "tables": tables}
    except Exception as exc:
        log.error("list_ods_tables failed: %s", exc)
        raise HTTPException(502, f"Doris error: {exc}") from exc


@router.get("/databases")
async def list_databases() -> dict:
    """List all databases in Doris (internal catalog)."""
    try:
        res = await dc.query(
            "information_schema",
            "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE CATALOG_NAME='internal' ORDER BY SCHEMA_NAME",
        )
        dbs = [row[0] for row in res["rows"]]
        return {"success": True, "databases": dbs}
    except Exception as exc:
        raise HTTPException(502, f"Doris error: {exc}") from exc
