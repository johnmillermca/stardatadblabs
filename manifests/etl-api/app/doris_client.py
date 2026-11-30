"""
Doris HTTP client — wraps the Doris FE HTTP query API.
All queries go through /api/query/default_cluster/<db>  (POST JSON).
The nginx proxy at stardata-api-proxy.prod:8080 adds the Basic auth header.

For Iceberg tables the Polaris REST catalog is used directly:
  http://polaris-rest.prod.svc.cluster.local:8181/api/catalog
"""
from __future__ import annotations

import os
import logging
from typing import Any

import httpx

log = logging.getLogger(__name__)

# Internal cluster endpoint of the Doris proxy (injects Basic auth)
# Deployment may set either DORIS_API_URL or DORIS_PROXY_URL — accept both.
DORIS_BASE = os.getenv(
    "DORIS_API_URL",
    os.getenv("DORIS_PROXY_URL", "http://stardata-api-proxy.prod.svc.cluster.local:8080"),
)
TIMEOUT = 30.0

# Polaris Iceberg catalog REST endpoint
POLARIS_BASE = os.getenv(
    "POLARIS_REST_URL",
    "http://polaris-rest.prod.svc.cluster.local:8181",
)
POLARIS_WAREHOUSE = os.getenv("POLARIS_WAREHOUSE", "s3://xdatatoiceberg1/warehouse")


class DorisError(Exception):
    pass


async def query(db: str, stmt: str, limit: int = 10_000) -> dict[str, Any]:
    """
    Execute a SQL statement against Doris and return parsed result.
    Returns {"rows": [[...], ...], "meta": [{"name":..,"type":..}, ...]}
    The nginx proxy strips /api/doris/ prefix, so we route via that path
    so Basic auth gets injected by the proxy init container.
    """
    url = f"{DORIS_BASE}/api/doris/api/query/default_cluster/{db}"
    payload = {"stmt": stmt, "limit": limit}
    log.debug("doris query db=%s stmt=%.300s", db, stmt)
    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        r = await client.post(url, json=payload)
    r.raise_for_status()
    body = r.json()
    if body.get("code", 0) != 0:
        raise DorisError(body.get("msg") or f"Doris error code {body.get('code')}")
    data = body.get("data") or {}
    rows = data.get("data") or []
    meta = data.get("meta") or []
    return {"rows": rows, "meta": meta}


async def execute(db: str, stmt: str) -> None:
    """Execute a DDL / DML statement (ignore result rows)."""
    await query(db, stmt, limit=1)


async def ensure_ods_caching() -> None:
    """Create ODS_CACHING database if it does not exist."""
    await execute("information_schema", "CREATE DATABASE IF NOT EXISTS ODS_CACHING")


async def list_tables_internal(db: str) -> list[str]:
    """Return table names in a Doris internal database."""
    res = await query(db, "SHOW TABLES", limit=5000)
    return [row[0] for row in res["rows"]]


async def show_tables_in_catalog(catalog: str, schema: str) -> list[str]:
    """List tables in an external catalog schema."""
    stmt = f"SHOW TABLES FROM `{catalog}`.`{schema}`"
    try:
        res = await query("information_schema", stmt, limit=5000)
        return [row[0] for row in res["rows"]]
    except Exception as exc:
        log.warning("show_tables_in_catalog %s.%s failed: %s", catalog, schema, exc)
        return []


async def describe_table(catalog: str, schema: str, table: str) -> list[dict]:
    """
    Return column info for an external or internal catalog table.
    Uses DESC <catalog>.<schema>.<table>
    Returns [{"name":str, "type":str, "nullable":bool, "key":bool}, ...]
    """
    stmt = f"DESC `{catalog}`.`{schema}`.`{table}`"
    try:
        res = await query("information_schema", stmt, limit=1000)
    except Exception:
        # Fallback for internal catalog tables
        stmt2 = f"DESC `{schema}`.`{table}`"
        res = await query(schema, stmt2, limit=1000)

    meta_names = [m["name"].lower() for m in res["meta"]]

    def _col(row: list) -> dict:
        d: dict[str, Any] = {}
        for i, name in enumerate(meta_names):
            if i < len(row):
                d[name] = row[i]
        # Normalise common field names
        return {
            "name": d.get("field") or d.get("name") or d.get("column_name") or str(row[0]),
            "type": d.get("type") or d.get("data_type") or "STRING",
            "nullable": str(d.get("null", "YES")).upper() == "YES",
            "key": str(d.get("key", "")).upper() in ("PRI", "UNI", "YES"),
            "comment": d.get("comment") or d.get("extra") or "",
        }

    return [_col(r) for r in res["rows"]]


def _map_to_doris_type(src_type: str) -> str:
    """Map source column type to a Doris-compatible type."""
    t = src_type.upper().split("(")[0].strip()
    mapping: dict[str, str] = {
        "INT": "INT", "INTEGER": "INT", "INT4": "INT",
        "BIGINT": "BIGINT", "INT8": "BIGINT", "LONG": "BIGINT",
        "SMALLINT": "SMALLINT", "INT2": "SMALLINT",
        "TINYINT": "TINYINT",
        "FLOAT": "FLOAT", "REAL": "FLOAT",
        "DOUBLE": "DOUBLE", "DOUBLE PRECISION": "DOUBLE",
        "DECIMAL": "DECIMAL(18,6)", "NUMERIC": "DECIMAL(18,6)",
        "NUMBER": "DECIMAL(18,6)",   # Oracle NUMBER
        "MONEY": "DECIMAL(18,2)",
        "VARCHAR": "VARCHAR(512)", "VARCHAR2": "VARCHAR(512)",
        "NVARCHAR": "VARCHAR(512)", "NVARCHAR2": "VARCHAR(512)",
        "TEXT": "STRING", "NTEXT": "STRING", "CLOB": "STRING", "NCLOB": "STRING",
        "CHAR": "CHAR(64)", "NCHAR": "CHAR(64)",
        "STRING": "STRING",
        "DATE": "DATE",
        "DATETIME": "DATETIME", "DATETIME2": "DATETIME",
        "TIMESTAMP": "DATETIME", "TIMESTAMPTZ": "DATETIME",
        "TIMESTAMP WITH TIME ZONE": "DATETIME",
        "TIMESTAMP WITHOUT TIME ZONE": "DATETIME",
        "BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN",
        "OBJECTID": "VARCHAR(64)",   # MongoDB ObjectId
        "ARRAY": "STRING", "OBJECT": "STRING",
        "JSON": "JSON", "JSONB": "JSON",
        "BYTEA": "STRING", "BLOB": "STRING", "BINARY": "STRING",
        "UUID": "VARCHAR(64)",
        "INET": "VARCHAR(64)", "CIDR": "VARCHAR(64)",
    }
    return mapping.get(t, "STRING")


async def create_ods_table_native(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
) -> str:
    """
    Issue CREATE TABLE IF NOT EXISTS in ODS_CACHING (Merge-on-Write).
    Returns the DDL string executed.
    """
    if not primary_keys:
        primary_keys = [columns[0]["name"]] if columns else ["id"]

    pk_set = {k.lower() for k in primary_keys}
    col_lines: list[str] = []
    for c in columns:
        name = c["name"]
        dtype = _map_to_doris_type(c.get("type", "STRING"))
        null_clause = "" if name.lower() in pk_set else " NULL"
        col_lines.append(f"  `{name}` {dtype}{null_clause}")

    pk_def = ", ".join(f"`{k}`" for k in primary_keys)
    ddl = (
        f"CREATE TABLE IF NOT EXISTS `ODS_CACHING`.`{table_name}` (\n"
        + ",\n".join(col_lines)
        + f"\n) ENGINE=OLAP\n"
        f"UNIQUE KEY({pk_def})\n"
        f"DISTRIBUTED BY HASH({pk_def}) BUCKETS AUTO\n"
        f"PROPERTIES (\n"
        f'  "replication_num" = "1",\n'
        f'  "enable_unique_key_merge_on_write" = "true"\n'
        f");"
    )
    await ensure_ods_caching()
    await execute("ODS_CACHING", ddl)
    return ddl


async def create_iceberg_table(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
    namespace: str = "ODS_CACHING",
) -> str:
    """
    Create a table in the Polaris Iceberg REST catalog.
    Uses the Polaris REST API: POST /api/catalog/v1/{namespace}/tables
    Returns the table identifier string.
    """
    if not primary_keys:
        primary_keys = [columns[0]["name"]] if columns else ["id"]

    # Build Iceberg schema fields
    fields = []
    for idx, c in enumerate(columns, start=1):
        iceberg_type = _map_to_iceberg_type(c.get("type", "STRING"))
        required = c["name"].lower() in {k.lower() for k in primary_keys}
        fields.append({
            "id": idx,
            "name": c["name"],
            "required": required,
            "type": iceberg_type,
        })

    identifier_fields = primary_keys

    payload = {
        "name": table_name,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": fields,
            "identifier-field-ids": list(range(1, len(primary_keys) + 1)),
        },
        "partition-spec": {"spec-id": 0, "fields": []},
        "sort-order": {"order-id": 0, "fields": []},
        "properties": {
            "write.format.default": "parquet",
            "write.target-file-size-bytes": "134217728",
        },
        "location": f"{POLARIS_WAREHOUSE}/{namespace}/{table_name}",
    }

    url = f"{POLARIS_BASE}/api/catalog/v1/{namespace}/tables"
    log.info("Creating Iceberg table via Polaris: %s.%s", namespace, table_name)
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.post(
                url,
                json=payload,
                headers={"Content-Type": "application/json"},
            )
        if r.status_code == 409:
            log.info("Iceberg table %s.%s already exists", namespace, table_name)
            return f"{namespace}.{table_name}"
        r.raise_for_status()
        log.info("Iceberg table created: %s.%s", namespace, table_name)
        return f"{namespace}.{table_name}"
    except Exception as exc:
        log.warning("Iceberg table creation failed for %s.%s: %s", namespace, table_name, exc)
        raise DorisError(f"Polaris table creation failed: {exc}") from exc


def _map_to_iceberg_type(src_type: str) -> str:
    """Map source column type to an Iceberg type string."""
    t = src_type.upper().split("(")[0].strip()
    mapping: dict[str, str] = {
        "INT": "int", "INTEGER": "int", "INT4": "int",
        "BIGINT": "long", "INT8": "long", "LONG": "long",
        "SMALLINT": "int", "INT2": "int",
        "TINYINT": "int",
        "FLOAT": "float", "REAL": "float",
        "DOUBLE": "double", "DOUBLE PRECISION": "double",
        "DECIMAL": "decimal(18, 6)", "NUMERIC": "decimal(18, 6)",
        "NUMBER": "decimal(18, 6)",
        "VARCHAR": "string", "VARCHAR2": "string", "NVARCHAR": "string",
        "TEXT": "string", "NTEXT": "string", "CLOB": "string",
        "CHAR": "string", "NCHAR": "string", "STRING": "string",
        "DATE": "date",
        "DATETIME": "timestamptz", "TIMESTAMP": "timestamptz",
        "BOOLEAN": "boolean", "BOOL": "boolean",
        "JSON": "string", "JSONB": "string",
        "OBJECTID": "string",
        "UUID": "string",
    }
    return mapping.get(t, "string")
