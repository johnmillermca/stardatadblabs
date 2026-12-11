"""
Doris MySQL client — connects to Apache Doris via its native MySQL protocol
(port 9030) using aiomysql.  Every DDL and query goes through a real MySQL
connection — no HTTP API, no proxy, no workarounds.

Connection parameters are read from environment variables at module load time:
  DORIS_HOST     — default: stardata-fe.prod.svc.cluster.local
  DORIS_PORT     — default: 9030
  DORIS_USER     — default: root
  DORIS_PASSWORD — default: (empty)

For Iceberg tables the Polaris REST catalog is used directly:
  POLARIS_REST_URL — default: http://polaris-rest.prod.svc.cluster.local:8181
  POLARIS_WAREHOUSE — default: s3://xdatatoiceberg1/warehouse
"""
from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any

import aiomysql
import httpx

log = logging.getLogger(__name__)

# ── Doris MySQL connection settings ─────────────────────────────────────────
DORIS_HOST = os.getenv("DORIS_HOST", "stardata-fe.prod.svc.cluster.local")
DORIS_PORT = int(os.getenv("DORIS_PORT", "9030"))
DORIS_USER = os.getenv("DORIS_USER", "root")
DORIS_PASSWORD = os.getenv("DORIS_PASSWORD", os.getenv("DORIS_PASS", ""))

# ── Polaris Iceberg REST catalog ─────────────────────────────────────────────
POLARIS_BASE = os.getenv(
    "POLARIS_REST_URL",
    "http://polaris-rest.prod.svc.cluster.local:8181",
)
POLARIS_WAREHOUSE = os.getenv("POLARIS_WAREHOUSE", "s3://xdatatoiceberg1/warehouse")

TIMEOUT = 30.0


class DorisError(Exception):
    pass


@asynccontextmanager
async def _conn(db: str = "information_schema"):
    """Yield an open aiomysql connection; always closes it after use."""
    conn = await aiomysql.connect(
        host=DORIS_HOST,
        port=DORIS_PORT,
        user=DORIS_USER,
        password=DORIS_PASSWORD,
        db=db,
        connect_timeout=10,
        autocommit=True,
        charset="utf8mb4",
    )
    try:
        yield conn
    finally:
        conn.close()


async def query(db: str, stmt: str, limit: int = 10_000) -> dict[str, Any]:
    """
    Execute a SQL statement against Doris via MySQL protocol.
    Returns {"rows": [[...], ...], "meta": [{"name": str, "type": str}, ...]}
    """
    log.debug("doris query db=%s stmt=%.300s", db, stmt)
    # Append LIMIT only for SELECT-like statements; DDL/DML must not have it.
    _stmt = stmt.strip()
    _upper = _stmt.upper()
    is_select = _upper.startswith("SELECT")
    if is_select and limit and "LIMIT" not in _upper:
        _stmt = f"{_stmt} LIMIT {limit}"

    try:
        async with _conn(db) as conn:
            async with conn.cursor() as cur:
                await cur.execute(_stmt)
                if cur.description:
                    meta = [
                        {"name": d[0], "type": str(d[1]) if d[1] else "STRING"}
                        for d in cur.description
                    ]
                    rows = [list(r) for r in (await cur.fetchall() or [])]
                else:
                    meta = []
                    rows = []
        return {"rows": rows, "meta": meta}
    except aiomysql.Error as exc:
        raise DorisError(str(exc)) from exc


async def execute(db: str, stmt: str) -> None:
    """Execute a DDL / DML statement — does not return rows."""
    log.debug("doris execute db=%s stmt=%.300s", db, stmt)
    try:
        async with _conn(db) as conn:
            async with conn.cursor() as cur:
                await cur.execute(stmt)
    except aiomysql.Error as exc:
        raise DorisError(str(exc)) from exc


async def ensure_ods_caching() -> None:
    """Create ODS_CACHING database in Doris if it does not exist."""
    await execute("information_schema", "CREATE DATABASE IF NOT EXISTS ODS_CACHING")
    log.info("ODS_CACHING database ensured")


async def list_databases() -> list[str]:
    """Return all Doris database names."""
    res = await query("information_schema", "SHOW DATABASES", limit=5000)
    return [row[0] for row in res["rows"]]


async def list_tables_internal(db: str) -> list[str]:
    """Return table names in a Doris internal database."""
    res = await query(db, "SHOW TABLES", limit=5000)
    return [row[0] for row in res["rows"]]


async def show_tables_in_catalog(catalog: str, schema: str) -> list[str]:
    """
    List tables in an external catalog schema.
    Tries SHOW TABLES FROM (works for JDBC/Iceberg catalogs) first;
    falls back to SHOW TABLES IN (required by trino-connector catalogs such as MongoDB).
    """
    for stmt in (
        f"SHOW TABLES FROM `{catalog}`.`{schema}`",
        f"SHOW TABLES IN `{catalog}`.`{schema}`",
    ):
        try:
            res = await query("information_schema", stmt, limit=5000)
            return [row[0] for row in res["rows"]]
        except Exception as exc:
            log.warning("show_tables_in_catalog %s.%s stmt=%r failed: %s", catalog, schema, stmt, exc)
    return []


async def describe_table(catalog: str, schema: str, table: str) -> list[dict]:
    """
    Return column info for an external or internal catalog table.
    Tries DESC <catalog>.<schema>.<table> first; falls back to DESC <schema>.<table>.
    Returns [{"name": str, "type": str, "nullable": bool, "key": bool}, ...]
    """
    stmt = f"DESC `{catalog}`.`{schema}`.`{table}`"
    try:
        res = await query("information_schema", stmt, limit=1000)
    except Exception:
        stmt2 = f"DESC `{schema}`.`{table}`"
        res = await query(schema, stmt2, limit=1000)

    meta_names = [m["name"].lower() for m in res["meta"]]

    def _col(row: list) -> dict:
        d: dict[str, Any] = {}
        for i, name in enumerate(meta_names):
            if i < len(row):
                d[name] = row[i]
        return {
            "name":     d.get("field") or d.get("name") or d.get("column_name") or str(row[0]),
            "type":     d.get("type") or d.get("data_type") or "STRING",
            "nullable": str(d.get("null", "YES")).upper() == "YES",
            "key":      str(d.get("key", "")).upper() in ("PRI", "UNI", "YES"),
            "comment":  d.get("comment") or d.get("extra") or "",
        }

    return [_col(r) for r in res["rows"]]


# ── Type mappers ─────────────────────────────────────────────────────────────

def _map_to_doris_type(src_type: str) -> str:
    """Map a source column type string to the closest Doris native type."""
    t = src_type.upper().split("(")[0].strip()
    mapping: dict[str, str] = {
        "INT": "INT", "INTEGER": "INT", "INT4": "INT",
        "BIGINT": "BIGINT", "INT8": "BIGINT", "LONG": "BIGINT",
        "SMALLINT": "SMALLINT", "INT2": "SMALLINT",
        "TINYINT": "TINYINT",
        "FLOAT": "FLOAT", "REAL": "FLOAT",
        "DOUBLE": "DOUBLE", "DOUBLE PRECISION": "DOUBLE",
        "DECIMAL": "DECIMAL(18,6)", "NUMERIC": "DECIMAL(18,6)",
        "NUMBER": "DECIMAL(18,6)",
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
        "OBJECTID": "VARCHAR(64)",
        "ARRAY": "STRING", "OBJECT": "STRING",
        "JSON": "JSON", "JSONB": "JSON",
        "BYTEA": "STRING", "BLOB": "STRING", "BINARY": "STRING",
        "UUID": "VARCHAR(64)",
        "INET": "VARCHAR(64)", "CIDR": "VARCHAR(64)",
    }
    return mapping.get(t, "STRING")


def _map_to_iceberg_type(src_type: str) -> str:
    """Map a source column type string to the closest Iceberg type."""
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


# ── Table creation ───────────────────────────────────────────────────────────

async def drop_and_recreate_table_native(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
) -> str:
    """
    DROP TABLE IF EXISTS then CREATE TABLE in ODS_CACHING.

    Used by the full-snapshot start mode so stale data from a previous run is
    never mixed with the fresh snapshot.  Returns the CREATE DDL executed.
    """
    await ensure_ods_caching()
    await execute("ODS_CACHING", f"DROP TABLE IF EXISTS `ODS_CACHING`.`{table_name}`")
    log.info("Dropped ODS_CACHING.%s for full-snapshot reload", table_name)
    return await create_ods_table_native(table_name, columns, primary_keys)


async def create_ods_table_native(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
) -> str:
    """
    CREATE TABLE IF NOT EXISTS in ODS_CACHING using Doris Merge-on-Write
    (UNIQUE KEY engine).  Returns the DDL string executed.
    """
    if not primary_keys:
        primary_keys = [columns[0]["name"]] if columns else ["id"]

    pk_set = {k.lower() for k in primary_keys}
    # Doris UNIQUE KEY requires key columns to appear first in the column list.
    # Reorder: key columns first (in PK order), then non-key columns.
    pk_order = {k.lower(): i for i, k in enumerate(primary_keys)}
    columns = sorted(
        columns,
        key=lambda c: (0, pk_order.get(c["name"].lower(), 999)) if c["name"].lower() in pk_set
                      else (1, 0),
    )
    # StarData Doris FE auto-injects `created_at` DATETIME as the second key
    # column in every UNIQUE KEY table (stardata.io/patch: snap_id-auto-inject).
    # If a source table also has a user column named `created_at` or `updated_at`,
    # it collides with the auto-injected column. Rename the user columns to avoid
    # the conflict; Flink stream-load writes by column name so we also update the
    # Flink sink DDL via the same name in sql_generator.
    _STARDATA_RESERVED = {"created_at", "updated_at", "snap_id"}
    columns = [
        {**c, "name": f"src_{c['name']}" if c["name"].lower() in _STARDATA_RESERVED
                      and c["name"].lower() not in pk_set
                      else c["name"]}
        for c in columns
    ]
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
    log.info("Native Doris table created/verified: ODS_CACHING.%s", table_name)
    return ddl


async def create_iceberg_table(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
    namespace: str = "ODS_CACHING",
) -> str:
    """
    Create a table in the Polaris Iceberg REST catalog via its REST API.
    (Iceberg tables are created through Polaris, not through Doris MySQL.)
    Returns the full table identifier: namespace.table_name
    """
    if not primary_keys:
        primary_keys = [columns[0]["name"]] if columns else ["id"]

    fields = []
    for idx, c in enumerate(columns, start=1):
        fields.append({
            "id": idx,
            "name": c["name"],
            "required": c["name"].lower() in {k.lower() for k in primary_keys},
            "type": _map_to_iceberg_type(c.get("type", "STRING")),
        })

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
    log.info("Creating Iceberg table via Polaris REST: %s.%s", namespace, table_name)
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.post(url, json=payload,
                                  headers={"Content-Type": "application/json"})
        if r.status_code == 409:
            log.info("Iceberg table %s.%s already exists (409)", namespace, table_name)
            return f"{namespace}.{table_name}"
        r.raise_for_status()
        log.info("Iceberg table created: %s.%s", namespace, table_name)
        return f"{namespace}.{table_name}"
    except Exception as exc:
        log.warning("Polaris table creation failed for %s.%s: %s", namespace, table_name, exc)
        raise DorisError(f"Polaris table creation failed: {exc}") from exc


# ── Oracle JDBC bulk-load ────────────────────────────────────────────────────
# Name of the persistent Doris JDBC catalog that already points at Oracle XEPDB1.
# This catalog is pre-provisioned in the cluster (user=CACHE_TESTING, driver confirmed
# working) so the bulk-load path reuses it instead of creating a temporary one.
# Override via env if the catalog is renamed.
ORACLE_DORIS_CATALOG = os.getenv("ORACLE_DORIS_CATALOG", "oracle_cache_testing")

# Rows per batch when bulk-loading large tables via PK range.
# Each batch is a separate INSERT ... SELECT ... WHERE pk BETWEEN lo AND hi,
# so a timeout or failure only loses the current batch, not the whole load.
BULK_BATCH_SIZE = int(os.getenv("BULK_BATCH_SIZE", "50000"))


async def bulk_load_from_oracle(
    src_schema: str,
    src_table:  str,
    dst_db:     str,
    dst_table:  str,
    columns:    list[dict],
    where_clause: str = "",
    pk_col: str = "",
    batch_size: int = 0,
) -> int:
    """
    Bulk-copy existing rows from Oracle → Doris in PK-range batches using
    the pre-provisioned Doris JDBC catalog (oracle_cache_testing).

    When pk_col is resolvable (detected from columns if not given), the load
    proceeds as:
        for lo in range(min_pk, max_pk+1, batch_size):
            INSERT INTO dst SELECT cols FROM catalog.src
            WHERE pk BETWEEN lo AND lo+batch_size-1 [AND <where_clause>]

    Each batch commits independently — a failure only loses the in-flight
    batch, not prior batches.  Falls back to a single INSERT if no integer
    PK can be determined.

    Returns total row count in the destination table after the load completes.

    Used as a one-shot initial load when scan.startup.mode=latest-offset so
    the Flink CDC job only streams new changes without the SCN=0 bug in
    flink-cdc-pipeline-connector-oracle-3.7.0.
    """
    _batch = batch_size or BULK_BATCH_SIZE
    col_list = ", ".join(f"`{c['name']}`" for c in columns)
    src_ref  = f"`{ORACLE_DORIS_CATALOG}`.`{src_schema}`.`{src_table}`"
    dst_ref  = f"`{dst_db}`.`{dst_table}`"

    # ── Resolve PK column (prefer explicit arg, then first key column, then first col)
    if not pk_col:
        pk_col = next(
            (c["name"] for c in columns if c.get("key")),
            columns[0]["name"] if columns else "",
        )

    # ── Only batch on numeric PKs (Oracle NUMBER / INT / BIGINT)
    _pk_type = next(
        (c.get("type", "") for c in columns if c["name"] == pk_col), ""
    ).upper().split("(")[0].strip()
    _numeric_types = {"NUMBER", "INT", "INTEGER", "BIGINT", "INT4", "INT8", "SMALLINT", "NUMERIC"}
    use_batching = bool(pk_col and _pk_type in _numeric_types)

    log.info(
        "bulk_load_from_oracle: %s → %s where=%r pk=%s(%s) batch=%s batching=%s",
        src_ref, dst_ref, where_clause, pk_col, _pk_type, _batch, use_batching,
    )

    if not use_batching:
        # ── Single-shot fallback (non-numeric PK or no PK) ───────────────────
        base_where = f" WHERE {where_clause}" if where_clause else ""
        insert_sql = (
            f"INSERT INTO {dst_ref} ({col_list}) "
            f"SELECT {col_list} FROM {src_ref}{base_where}"
        )
        log.info("Single-shot INSERT (no numeric PK): %s", insert_sql[:300])
        try:
            async with _conn(dst_db) as conn:
                async with conn.cursor() as cur:
                    await cur.execute(insert_sql)
        except aiomysql.Error as exc:
            log.error("bulk_load_from_oracle (single-shot) failed: %s", exc)
            raise DorisError(f"Bulk load failed: {exc}") from exc
    else:
        # ── Batched load via PK range ─────────────────────────────────────────
        import asyncio as _asyncio

        # 1. Get PK bounds from Oracle through the JDBC catalog
        range_where = f" WHERE {where_clause}" if where_clause else ""
        bounds_sql = (
            f"SELECT MIN(`{pk_col}`), MAX(`{pk_col}`) "
            f"FROM {src_ref}{range_where}"
        )
        try:
            async with _conn(dst_db) as conn:
                async with conn.cursor() as cur:
                    await cur.execute(bounds_sql)
                    bounds = await cur.fetchone()
        except aiomysql.Error as exc:
            raise DorisError(f"Bulk load: failed to fetch PK bounds: {exc}") from exc

        if not bounds or bounds[0] is None:
            log.info("bulk_load_from_oracle: source is empty, nothing to load")
            return 0

        min_pk, max_pk = int(bounds[0]), int(bounds[1])

        # 2. Resume: skip PKs already in Doris so a re-run is idempotent
        try:
            async with _conn(dst_db) as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        f"SELECT MAX(`{pk_col}`) FROM {dst_ref}"
                    )
                    already = await cur.fetchone()
            if already and already[0] is not None:
                resume_pk = int(already[0]) + 1
                if resume_pk > min_pk:
                    log.info(
                        "bulk_load_from_oracle: resuming from pk=%d "
                        "(skipping already-loaded rows up to %d)",
                        resume_pk, int(already[0]),
                    )
                    min_pk = resume_pk
        except aiomysql.Error:
            pass  # table empty or query failed — start from beginning

        if min_pk > max_pk:
            log.info("bulk_load_from_oracle: destination already up-to-date")
        else:
            total_batches = (max_pk - min_pk) // _batch + 1
            log.info(
                "bulk_load_from_oracle: pk range [%d, %d], %d batches of %d",
                min_pk, max_pk, total_batches, _batch,
            )

            # 3. Stream batches with per-batch retry on transient Doris errors
            _RETRY_DELAYS = (2, 5)   # seconds between attempts
            loaded_batches = 0
            lo = min_pk
            while lo <= max_pk:
                hi = lo + _batch - 1
                # Compose WHERE: pk range AND optional user filter
                batch_where = f"`{pk_col}` BETWEEN {lo} AND {hi}"
                if where_clause:
                    batch_where = f"({where_clause}) AND {batch_where}"
                insert_sql = (
                    f"INSERT INTO {dst_ref} ({col_list}) "
                    f"SELECT {col_list} FROM {src_ref} "
                    f"WHERE {batch_where}"
                )
                last_exc: Exception | None = None
                for attempt, delay in enumerate(
                    [0] + list(_RETRY_DELAYS), start=1
                ):
                    if delay:
                        log.warning(
                            "bulk_load_from_oracle: retrying batch %d "
                            "(pk %d–%d) attempt %d after %ds",
                            loaded_batches + 1, lo, hi, attempt, delay,
                        )
                        await _asyncio.sleep(delay)
                    try:
                        async with _conn(dst_db) as conn:
                            async with conn.cursor() as cur:
                                await cur.execute(insert_sql)
                        last_exc = None
                        break  # success
                    except aiomysql.Error as exc:
                        last_exc = exc
                        log.warning(
                            "bulk_load_from_oracle: batch %d attempt %d "
                            "failed (pk %d–%d): %s",
                            loaded_batches + 1, attempt, lo, hi, exc,
                        )

                if last_exc is not None:
                    log.error(
                        "bulk_load_from_oracle: batch %d permanently failed "
                        "(pk %d–%d) after %d attempts: %s",
                        loaded_batches + 1, lo, hi,
                        1 + len(_RETRY_DELAYS), last_exc,
                    )
                    raise DorisError(
                        f"Bulk load failed at batch pk {lo}–{hi}: {last_exc}"
                    ) from last_exc

                loaded_batches += 1
                if loaded_batches % 10 == 0:
                    log.info(
                        "bulk_load_from_oracle: batch %d/%d done (pk %d–%d)",
                        loaded_batches, total_batches, lo, hi,
                    )
                lo = hi + 1

            log.info(
                "bulk_load_from_oracle: all %d batches complete", loaded_batches,
            )

    # ── Final count ───────────────────────────────────────────────────────────
    try:
        async with _conn(dst_db) as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT COUNT(*) FROM {dst_ref}")
                row = await cur.fetchone()
                count = int(row[0]) if row else 0
        log.info("Bulk load complete: %d rows in %s", count, dst_ref)
        return count
    except aiomysql.Error as exc:
        raise DorisError(f"Bulk load count failed: {exc}") from exc
