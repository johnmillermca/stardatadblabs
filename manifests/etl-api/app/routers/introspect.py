"""
Schema introspection router.
Queries Doris external catalogs to list tables and columns from real sources.

Catalog mappings:
  oracle   → oracle_cache_testing . CACHE_TESTING
  mongodb  → mongodb              . cache_testing
  postgres → pg_cache_testing     . public
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException

from app import doris_client as dc
from app.schemas import ColumnInfoOut, SourceInfo, TableInfo

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/etl/introspect", tags=["introspect"])

# ── Source catalog mapping ────────────────────────────────────────────────────
SOURCES: dict[str, dict] = {
    "oracle": {
        "name": "Oracle (PDB XEPDB1)",
        "catalog": "oracle_cache_testing",
        "schema": "CACHE_TESTING",
        "kind": "JDBC · LogMiner CDC",
    },
    "mongodb": {
        "name": "MongoDB (rs0)",
        "catalog": "mongodb",
        "schema": "cache_testing",
        "kind": "Trino-connector · Change Streams",
    },
    "postgres": {
        "name": "PostgreSQL 17",
        "catalog": "pg_cache_testing",
        "schema": "public",
        "kind": "JDBC · pgoutput WAL",
    },
}


@router.get("/sources", response_model=list[SourceInfo])
async def list_sources() -> list[SourceInfo]:
    """List all configured source databases with live connectivity status."""
    result: list[SourceInfo] = []
    for src_id, meta in SOURCES.items():
        # Probe: try SHOW TABLES FROM catalog.schema (at most 1 row)
        try:
            tables = await dc.show_tables_in_catalog(meta["catalog"], meta["schema"])
            status = "connected" if tables is not None else "unknown"
        except Exception as exc:
            log.warning("Source probe failed for %s: %s", src_id, exc)
            status = "unreachable"
        result.append(
            SourceInfo(
                id=src_id,
                name=meta["name"],
                catalog=meta["catalog"],
                schema=meta["schema"],
                kind=meta["kind"],
                status=status,
            )
        )
    return result


# Fallback table lists when catalog is unreachable
_FALLBACK_TABLES: dict[str, list[str]] = {
    "oracle": [
        "CUSTOMERS", "ORDERS", "PRODUCTS", "ORDER_ITEMS", "PAYMENTS",
        "INVENTORY", "EMPLOYEES", "DEPARTMENTS", "SHIPMENTS", "RETURNS",
    ],
    "mongodb": [
        "customers", "orders", "products", "sessions", "events",
        "carts", "reviews", "notifications", "audit_log", "settings",
    ],
    "postgres": [
        "customers", "orders", "products", "order_items", "payments",
        "inventory", "employees", "shipments", "audit_log", "config",
    ],
}


@router.get("/tables", response_model=list[TableInfo])
async def list_tables(source: str) -> list[TableInfo]:
    """
    List tables available in the given source's cache_testing schema.
    source: oracle | mongodb | postgres
    Falls back to a static list when the Doris catalog is unreachable.
    """
    if source not in SOURCES:
        raise HTTPException(400, f"Unknown source '{source}'. Use: {list(SOURCES)}")
    meta = SOURCES[source]
    try:
        tables = await dc.show_tables_in_catalog(meta["catalog"], meta["schema"])
        if not tables:
            # Empty result — use fallback so the wizard has something to show
            tables = _FALLBACK_TABLES.get(source, [])
            log.info("list_tables: empty catalog result for %s, using fallback (%d tables)", source, len(tables))
    except Exception as exc:
        log.warning("list_tables failed for %s (%s), using fallback: %s", source, meta["catalog"], exc)
        tables = _FALLBACK_TABLES.get(source, [])

    return [
        TableInfo(name=t, source=source, schema=meta["schema"])
        for t in tables
    ]


@router.get("/columns", response_model=list[ColumnInfoOut])
async def list_columns(source: str, table: str) -> list[ColumnInfoOut]:
    """
    List columns for a specific table in the source.
    source: oracle | mongodb | postgres
    table: table name (e.g. ORDERS, customers)
    """
    if source not in SOURCES:
        raise HTTPException(400, f"Unknown source '{source}'")
    meta = SOURCES[source]
    try:
        cols = await dc.describe_table(meta["catalog"], meta["schema"], table)
    except Exception as exc:
        log.error("list_columns failed for %s.%s: %s", source, table, exc)
        raise HTTPException(502, f"Failed to describe {source}.{table}: {exc}") from exc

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
