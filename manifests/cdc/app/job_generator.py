"""
CDC API — Flink job generator.

Translates a Pipeline row + its PipelineTable rows + PipelineSettings into
a Flink SQL job submitted via the Flink SQL Gateway REST API (port 9091).

Architecture mirrors GoldenGate / Debezium / Fivetran:
  CAPTURE  — Flink CDC source connector reads Oracle redo/archive logs
             (OracleDB via Debezium LogMiner), PostgreSQL WAL, or MongoDB oplog.
  ROUTING  — Flink operators fan-out each change event to the target table.
  APPLY    — Doris StreamLoad sink (Flink Doris Connector) writes to Doris.

The generator:
  1. Reads all PipelineSettings (source overrides > workspace defaults).
  2. Maps them to Flink/Debezium connector properties.
  3. Introspects the source schema to build typed column DDL.
  4. Submits via POST /v1/sessions (SQL Gateway on port 9091).

SQL Gateway URL: http://cdc-flink-rest.cdc.svc.cluster.local:9091
Flink REST URL:  http://cdc-flink-rest.cdc.svc.cluster.local:8081

For Oracle, the Debezium LogMiner parameters:
  debezium.log.mining.strategy    = online_catalog | redo_log_catalog
  debezium.database.pdb.name      = <pdb>
  debezium.heartbeat.interval.ms  = <heartbeat_s * 1000>
  debezium.max.batch.size         = <poll_max_batch_size>
  scan.incremental.snapshot.chunk.size = <snapshot_chunk rows>
"""
from __future__ import annotations

import asyncio
import logging
import os
from typing import Optional

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Connection, Pipeline, PipelineSetting, PipelineTable, Setting

log = logging.getLogger(__name__)

# SQL Gateway on port 9091 — this is the correct submission endpoint
FLINK_GW   = os.getenv("CDC_FLINK_GW_URL",   "http://cdc-flink-rest.cdc.svc.cluster.local:9091")
# Flink REST on port 8081 — used for job status/cancel/metrics
FLINK_REST = os.getenv("CDC_FLINK_REST_URL",  "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
DORIS_HOST = os.getenv("CDC_DORIS_HOST",      "stardata-fe.prod.svc.cluster.local")
DORIS_PORT = os.getenv("CDC_DORIS_PORT",      "8030")       # Stream Load HTTP port
DORIS_MYSQL_PORT = os.getenv("CDC_DORIS_MYSQL_PORT", "9030")
DORIS_USER = os.getenv("CDC_DORIS_USER",      "root")
DORIS_PASSWORD = os.getenv("CDC_DORIS_PASSWORD", "")

# ─── Default setting values ───────────────────────────────────────────────────
_DEFAULTS: dict[str, str] = {
    "parallelism":             "2",
    "snapshot_chunk_mb":       "64",
    "snapshot_fetch_size":     "1024",
    "poll_max_batch_size":     "2048",
    "heartbeat_s":             "30",
    "read_from":               "secondary_preferred",
    "full_changelog":          "true",
    "checkpoint_interval_s":   "30",
    "restart_strategy":        "exponential-delay",
    "max_restart_backoff_s":   "600",
    "sink_flush_interval_ms":  "5000",
    "sink_flush_max_rows":     "500000",
    "sink_max_retries":        "3",
    "log_mining_strategy":     "online_catalog",
}

# Pass-through key prefixes — stored verbatim in PipelineSetting, injected into DDL
_PT_SOURCE_PREFIXES = ("debezium.", "connection.options")
_PT_SINK_PREFIXES   = ("sink.properties.",)
_PT_TABLE_PREFIXES  = ("table.create.",)


def _pt_source_props(s: dict[str, str]) -> str:
    """Return extra WITH-clause lines for source connectors from pass-through keys."""
    lines = []
    # Collect connection.options.* sub-keys → reconstruct name=value pairs joined with &
    # Key format: "connection.options.maxPoolSize" → option "maxPoolSize=50"
    # Also accept bare "connection.options" key with a full value string as fallback
    conn_parts: list[str] = []
    if "connection.options" in s:
        conn_parts.append(s["connection.options"])
    for k, v in sorted(s.items()):
        if k.startswith("connection.options."):
            suffix = k[len("connection.options."):]   # e.g. "maxPoolSize"
            conn_parts.append(f"{suffix}={v}")
    if conn_parts:
        lines.append(f"  'connection.options'  = '{'&'.join(conn_parts)}'")
    # Inject debezium.* keys verbatim
    for k, v in sorted(s.items()):
        if k.startswith("debezium."):
            lines.append(f"  '{k}'  = '{v}'")
    return (",\n" + "\n".join(lines)) if lines else ""


def _pt_sink_props(s: dict[str, str]) -> str:
    """Return extra WITH-clause lines for Doris sink from pass-through keys."""
    lines = []
    for k, v in sorted(s.items()):
        if k.startswith("sink.properties.") and k not in ("sink.properties.format", "sink.properties.read_json_by_line"):
            lines.append(f"  '{k}'  = '{v}'")
    return (",\n" + "\n".join(lines)) if lines else ""


def _pt_table_create_props(s: dict[str, str]) -> str:
    """Return PROPERTIES clause additions for Doris table DDL from table.create.* keys."""
    lines = []
    for k, v in sorted(s.items()):
        if k.startswith("table.create.properties.") or k.startswith("table.create.auto-partition."):
            lines.append(f"  '{k}'  = '{v}'")
    return (",\n" + "\n".join(lines)) if lines else ""


async def _get_settings(session: AsyncSession, pipeline_id: int) -> dict[str, str]:
    """Merge workspace defaults < pipeline overrides and return a flat dict."""
    ws_rows = (await session.execute(select(Setting))).scalars().all()
    merged = {**_DEFAULTS, **{r.key: r.value for r in ws_rows}}
    ps_rows = (await session.execute(
        select(PipelineSetting).where(PipelineSetting.pipeline_id == pipeline_id)
    )).scalars().all()
    merged.update({r.key: r.value for r in ps_rows})
    return merged


async def _flink_post(path: str, body: dict, timeout: int = 60) -> dict:
    """POST to Flink REST (port 8081)."""
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(f"{FLINK_REST}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _flink_get(path: str, timeout: int = 30) -> dict:
    """GET from Flink REST (port 8081)."""
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


async def _gw_post(path: str, body: dict, timeout: int = 60) -> dict:
    """POST to SQL Gateway (port 9091)."""
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(f"{FLINK_GW}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _gw_get(path: str, timeout: int = 30) -> dict:
    """GET from SQL Gateway (port 9091)."""
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.get(f"{FLINK_GW}{path}")
        r.raise_for_status()
        return r.json()


# ─────────────────────────────────────────────────────────────────────────────
# Column introspection — build typed DDL from source schema
# ─────────────────────────────────────────────────────────────────────────────

def _map_oracle_type(col_type: str) -> str:
    t = col_type.upper().split("(")[0].strip()
    return {
        "NUMBER": "DECIMAL(38,10)", "VARCHAR2": "STRING", "NVARCHAR2": "STRING",
        "DATE": "TIMESTAMP(3)", "TIMESTAMP": "TIMESTAMP(3)", "CLOB": "STRING",
        "BLOB": "BYTES", "CHAR": "STRING", "NCHAR": "STRING",
        "FLOAT": "DOUBLE", "BINARY_FLOAT": "FLOAT", "BINARY_DOUBLE": "DOUBLE",
        "RAW": "BYTES", "LONG": "STRING", "INTEGER": "INT", "INT": "INT",
        "BIGINT": "BIGINT", "SMALLINT": "SMALLINT", "BOOLEAN": "BOOLEAN",
    }.get(t, "STRING")


def _map_pg_type(col_type: str) -> str:
    t = col_type.upper().split("(")[0].strip()
    return {
        "INT4": "INT", "INT8": "BIGINT", "INT2": "SMALLINT", "INT": "INT",
        "BIGINT": "BIGINT", "SMALLINT": "SMALLINT", "SERIAL": "INT", "BIGSERIAL": "BIGINT",
        "FLOAT4": "FLOAT", "FLOAT8": "DOUBLE", "NUMERIC": "DECIMAL(38,10)",
        "DECIMAL": "DECIMAL(38,10)", "TEXT": "STRING", "VARCHAR": "STRING",
        "CHAR": "STRING", "BPCHAR": "STRING", "BOOL": "BOOLEAN", "BOOLEAN": "BOOLEAN",
        "TIMESTAMP": "TIMESTAMP(3)", "TIMESTAMPTZ": "TIMESTAMP(3)",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP(3)",
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMP(3)",
        "DATE": "DATE", "TIME": "TIME(0)", "BYTEA": "BYTES",
        "JSONB": "STRING", "JSON": "STRING", "UUID": "STRING",
    }.get(t, "STRING")


def _map_mongo_type(col_type: str) -> str:
    t = (col_type or "").upper()
    return {
        "INT": "INT", "LONG": "BIGINT", "DOUBLE": "DOUBLE", "DECIMAL": "DECIMAL(38,10)",
        "BOOL": "BOOLEAN", "BOOLEAN": "BOOLEAN", "STRING": "STRING", "STR": "STRING",
        "DATE": "TIMESTAMP(3)", "TIMESTAMP": "TIMESTAMP(3)",
        "OBJECTID": "STRING", "LIST": "STRING", "DICT": "STRING",
        "NONETYPE": "STRING", "BYTES": "BYTES",
    }.get(t, "STRING")


async def _get_oracle_columns(conn: Connection, table: PipelineTable) -> list[tuple[str, str, bool]]:
    """Returns [(col_name, flink_type, is_pk), ...] for an Oracle table."""
    try:
        import cx_Oracle  # type: ignore
        schema = table.source_database.upper()
        tbl    = table.collection_name.upper()
        dsn    = cx_Oracle.makedsn(conn.host, conn.port, service_name=(conn.database or "XEPDB1"))
        c = cx_Oracle.connect(conn.username, conn.password, dsn)
        cur = c.cursor()

        # Get PK columns
        cur.execute("""
            SELECT col.column_name FROM all_constraints con
            JOIN all_cons_columns col ON con.owner=col.owner AND con.constraint_name=col.constraint_name
            WHERE con.owner=:s AND con.table_name=:t AND con.constraint_type='P'
        """, s=schema, t=tbl)
        pks = {r[0] for r in cur.fetchall()}

        # Get all columns
        cur.execute("""
            SELECT column_name, data_type FROM all_tab_columns
            WHERE owner=:s AND table_name=:t ORDER BY column_id
        """, s=schema, t=tbl)
        rows = cur.fetchall()
        c.close()
        return [(r[0].lower(), _map_oracle_type(r[1]), r[0] in pks) for r in rows]
    except Exception as e:
        log.warning("Oracle column introspection failed for %s.%s: %s", table.source_database, table.collection_name, e)
        return [("id", "BIGINT", True), ("created_at", "TIMESTAMP(3)", False)]


async def _get_pg_columns(conn: Connection, table: PipelineTable) -> list[tuple[str, str, bool]]:
    """Returns [(col_name, flink_type, is_pk), ...] for a PostgreSQL table."""
    try:
        import asyncpg  # type: ignore
        raw = table.collection_name
        schema, tbl = (raw.split(".", 1) if "." in raw else ("public", raw))
        pg = await asyncpg.connect(
            host=conn.host, port=conn.port, user=conn.username,
            password=conn.password, database=(conn.database or table.source_database),
            timeout=5
        )
        pks_rows = await pg.fetch("""
            SELECT a.attname FROM pg_index i
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=ANY(i.indkey)
            WHERE i.indrelid=$1::regclass AND i.indisprimary
        """, f"{schema}.{tbl}")
        pks = {r["attname"] for r in pks_rows}

        cols = await pg.fetch("""
            SELECT column_name, udt_name FROM information_schema.columns
            WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position
        """, schema, tbl)
        await pg.close()
        return [(r["column_name"].lower(), _map_pg_type(r["udt_name"]), r["column_name"] in pks) for r in cols]
    except Exception as e:
        log.warning("PG column introspection failed for %s: %s", table.collection_name, e)
        return [("id", "BIGINT", True), ("created_at", "TIMESTAMP(3)", False)]


async def _get_mongo_columns(conn: Connection, table: PipelineTable) -> list[tuple[str, str, bool]]:
    """Returns simplified columns for MongoDB (always uses _id + document string)."""
    # MongoDB CDC connector uses _id as the PK and full document as a JSON string
    return [
        ("_id", "STRING", True),
        ("document", "STRING", False),
    ]


async def _introspect_columns(
    conn: Connection, table: PipelineTable, source_type: str
) -> list[tuple[str, str, bool]]:
    """Get (name, flink_type, is_pk) list for the given table."""
    if source_type == "oracle":
        return await _get_oracle_columns(conn, table)
    elif source_type == "postgresql":
        return await _get_pg_columns(conn, table)
    else:
        return await _get_mongo_columns(conn, table)


# ─────────────────────────────────────────────────────────────────────────────
# Source DDL builders  (typed column versions)
# ─────────────────────────────────────────────────────────────────────────────

def _build_col_ddl(cols: list[tuple[str, str, bool]]) -> str:
    """Format column list for a CREATE TABLE statement."""
    return ",\n".join(f"  `{name}` {ftype}" for name, ftype, _ in cols)


def _oracle_source_ddl(table: PipelineTable, conn: Connection,
                        s: dict[str, str], cols: list[tuple]) -> str:
    pdb        = conn.database or "XEPDB1"
    schema     = table.source_database.upper()
    tbl_name   = table.collection_name.upper()
    flink_tbl  = f"`src_oracle_{schema}_{tbl_name}`.lower()"
    flink_tbl  = f"`src_oracle_{schema.lower()}_{tbl_name.lower()}`"

    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    chunk_rows   = int(float(s.get("snapshot_chunk_mb", "64"))) * 1000
    fetch_size   = s.get("snapshot_fetch_size", "1024")
    batch_size   = s.get("poll_max_batch_size", "2048")
    strategy     = s.get("log_mining_strategy", "online_catalog")
    parallelism  = s.get("parallelism", "2")

    col_ddl = _build_col_ddl(cols)
    pk_cols = [name for name, _, pk in cols if pk]
    pk_clause = f",\n  PRIMARY KEY ({', '.join(f'`{c}`' for c in pk_cols)}) NOT ENFORCED" if pk_cols else ""

    pt = _pt_source_props(s)
    return f"""CREATE TABLE {flink_tbl} (
{col_ddl}{pk_clause}
) WITH (
  'connector'                            = 'oracle-cdc',
  'hostname'                             = '{conn.host}',
  'port'                                 = '{conn.port}',
  'username'                             = '{conn.username}',
  'password'                             = '{conn.password}',
  'database-name'                        = 'XE',
  'schema-name'                          = '{schema}',
  'table-name'                           = '{tbl_name}',
  'debezium.database.pdb.name'           = '{pdb}',
  'debezium.log.mining.strategy'         = '{strategy}',
  'debezium.heartbeat.interval.ms'       = '{heartbeat_ms}',
  'debezium.max.batch.size'              = '{batch_size}',
  'scan.incremental.snapshot.enabled'    = 'true',
  'scan.incremental.snapshot.chunk.size' = '{chunk_rows}',
  'scan.snapshot.fetch.size'             = '{fetch_size}',
  'scan.startup.mode'                    = 'initial',
  'scan.parallelism'                     = '{parallelism}'{pt}
)"""


def _postgres_source_ddl(table: PipelineTable, conn: Connection,
                          s: dict[str, str], cols: list[tuple]) -> str:
    raw_col = table.collection_name
    schema, tbl = (raw_col.split(".", 1) if "." in raw_col else ("public", raw_col))
    flink_tbl   = f"`src_pg_{schema}_{tbl}`"
    slot_name   = f"stardata_{conn.name.lower().replace('-','_').replace(' ','_')}_{schema}_{tbl}"[:63]

    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size   = s.get("poll_max_batch_size", "2048")
    fetch_size   = s.get("snapshot_fetch_size", "1024")
    parallelism  = s.get("parallelism", "2")

    col_ddl = _build_col_ddl(cols)
    pk_cols = [name for name, _, pk in cols if pk]
    pk_clause = f",\n  PRIMARY KEY ({', '.join(f'`{c}`' for c in pk_cols)}) NOT ENFORCED" if pk_cols else ""

    pt = _pt_source_props(s)
    return f"""CREATE TABLE {flink_tbl} (
{col_ddl}{pk_clause}
) WITH (
  'connector'                   = 'postgres-cdc',
  'hostname'                    = '{conn.host}',
  'port'                        = '{conn.port}',
  'username'                    = '{conn.username}',
  'password'                    = '{conn.password}',
  'database-name'               = '{conn.database or table.source_database}',
  'schema-name'                 = '{schema}',
  'table-name'                  = '{tbl}',
  'slot.name'                   = '{slot_name}',
  'debezium.heartbeat.interval' = '{heartbeat_ms}',
  'debezium.max.batch.size'     = '{batch_size}',
  'scan.snapshot.fetch.size'    = '{fetch_size}',
  'scan.startup.mode'           = 'initial',
  'scan.parallelism'            = '{parallelism}'{pt}
)"""


def _mongodb_source_ddl(table: PipelineTable, conn: Connection,
                         s: dict[str, str], cols: list[tuple]) -> str:
    db  = table.source_database
    col = table.collection_name
    flink_tbl    = f"`src_mongo_{db}_{col}`"
    batch_size   = s.get("poll_max_batch_size", "2048")
    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    chunk_mb     = s.get("snapshot_chunk_mb", "64")
    fetch_size   = s.get("snapshot_fetch_size", "1024")
    parallelism  = s.get("parallelism", "2")
    full_cl      = "true" if s.get("full_changelog", "true").lower() == "true" else "false"

    col_ddl = _build_col_ddl(cols)

    pt = _pt_source_props(s)
    return f"""CREATE TABLE {flink_tbl} (
{col_ddl},
  PRIMARY KEY (`_id`) NOT ENFORCED
) WITH (
  'connector'                                       = 'mongodb-cdc',
  'hosts'                                           = '{conn.host}:{conn.port}',
  'username'                                        = '{conn.username}',
  'password'                                        = '{conn.password}',
  'database'                                        = '{db}',
  'collection'                                      = '{col}',
  'poll.max.batch.size'                             = '{batch_size}',
  'poll.await.time.ms'                              = '{heartbeat_ms}',
  'scan.incremental.snapshot.enabled'               = 'true',
  'scan.incremental.snapshot.chunk.size.mb'         = '{chunk_mb}',
  'scan.snapshot.fetch.size'                        = '{fetch_size}',
  'scan.full-changelog'                             = '{full_cl}',
  'scan.startup.mode'                               = 'initial',
  'scan.parallelism'                                = '{parallelism}'{pt}
)"""


def _doris_sink_ddl(table: PipelineTable, s: dict[str, str],
                    cols: list[tuple]) -> str:
    doris_db  = table.doris_db  or f"ods_{table.source_database.lower()}"
    doris_tbl = table.doris_table or table.collection_name.lower().replace("public.", "").replace(".", "_")
    flink_tbl = f"`sink_doris_{doris_db}_{doris_tbl}`"

    flush_ms   = s.get("sink_flush_interval_ms", "5000")
    flush_rows = s.get("sink_flush_max_rows", "500000")
    retries    = s.get("sink_max_retries", "3")

    col_ddl = _build_col_ddl(cols)
    pk_cols = [name for name, _, pk in cols if pk]
    pk_clause = f",\n  PRIMARY KEY ({', '.join(f'`{c}`' for c in pk_cols)}) NOT ENFORCED" if pk_cols else ""

    pt_sink  = _pt_sink_props(s)
    pt_table = _pt_table_create_props(s)
    return f"""CREATE TABLE {flink_tbl} (
{col_ddl}{pk_clause}
) WITH (
  'connector'                          = 'doris',
  'fenodes'                            = '{DORIS_HOST}:{DORIS_PORT}',
  'table.identifier'                   = '{doris_db}.{doris_tbl}',
  'username'                           = '{DORIS_USER}',
  'password'                           = '{DORIS_PASSWORD}',
  'sink.properties.format'             = 'json',
  'sink.properties.read_json_by_line'  = 'true',
  'sink.enable-delete'                 = 'true',
  'sink.buffer-flush.interval'         = '{flush_ms}ms',
  'sink.buffer-flush.max-rows'         = '{flush_rows}',
  'sink.max-retries'                   = '{retries}'{pt_sink}{pt_table}
)"""


# ─────────────────────────────────────────────────────────────────────────────
# Full SQL script builder
# ─────────────────────────────────────────────────────────────────────────────

async def build_job_sql(
    session: AsyncSession,
    pipeline: Pipeline,
    conn: Connection,
    tables: list[PipelineTable],
    s: dict[str, str],
) -> str:
    """
    Build the complete Flink SQL script:
      1. SET session properties
      2. CREATE TABLE source CDC  (CAPTURE)
      3. CREATE TABLE Doris sink  (APPLY)
      4. INSERT source → sink     (ROUTING)

    Returns the full SQL string.
    """
    source_type = pipeline.source_type.lower()
    chk_ms = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    restart_backoff_ms = int(float(s.get("max_restart_backoff_s", "600"))) * 1000

    sql_parts: list[str] = [
        f"-- StarData CDC job: {pipeline.name}  (pipeline_id={pipeline.id})",
        f"-- Source: {source_type}  Target: Doris",
        "",
        "SET 'execution.runtime-mode' = 'STREAMING';",
        f"SET 'parallelism.default' = '{s.get('parallelism', '2')}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'execution.checkpointing.timeout' = '120000';",
        f"SET 'restart-strategy' = '{s.get('restart_strategy', 'exponential-delay')}';",
        f"SET 'restart-strategy.exponential-delay.max-backoff' = '{restart_backoff_ms}ms';",
        "",
        "-- ═══ CAPTURE: source CDC tables ════════════════════════════════",
    ]

    all_cols: dict[str, list[tuple]] = {}
    for t in tables:
        cols = await _introspect_columns(conn, t, source_type)
        all_cols[t.collection_name] = cols

        if source_type == "oracle":
            sql_parts.append(_oracle_source_ddl(t, conn, s, cols))
        elif source_type == "postgresql":
            sql_parts.append(_postgres_source_ddl(t, conn, s, cols))
        else:
            sql_parts.append(_mongodb_source_ddl(t, conn, s, cols))
        sql_parts.append("")

    sql_parts.append("-- ═══ APPLY: Doris sink tables ═══════════════════════════════")
    for t in tables:
        cols = all_cols[t.collection_name]
        sql_parts.append(_doris_sink_ddl(t, s, cols))
        sql_parts.append("")

    sql_parts.append("-- ═══ ROUTING: INSERT source → sink ═══════════════════════════")
    for t in tables:
        col  = t.collection_name
        doris_db  = t.doris_db  or f"ods_{t.source_database.lower()}"
        doris_tbl = t.doris_table or col.lower().replace("public.", "").replace(".", "_")

        if source_type == "oracle":
            schema_up = t.source_database.upper()
            tbl_up    = col.upper()
            src_name  = f"`src_oracle_{schema_up.lower()}_{tbl_up.lower()}`"
        elif source_type == "postgresql":
            schema, tbl = (col.split(".", 1) if "." in col else ("public", col))
            src_name = f"`src_pg_{schema}_{tbl}`"
        else:
            db = t.source_database
            src_name = f"`src_mongo_{db}_{col}`"

        sink_name = f"`sink_doris_{doris_db}_{doris_tbl}`"
        sql_parts.append(f"INSERT INTO {sink_name} SELECT * FROM {src_name};")
        sql_parts.append("")

    return "\n".join(sql_parts)


# ─────────────────────────────────────────────────────────────────────────────
# SQL Gateway submission
# ─────────────────────────────────────────────────────────────────────────────

async def submit_flink_sql_job(
    session: AsyncSession,
    pipeline: Pipeline,
    conn: Connection,
    tables: list[PipelineTable],
    savepoint_path: Optional[str] = None,
) -> str:
    """
    Submit the CDC Flink SQL job via the Flink SQL Gateway REST API (port 9091).

    Flow:
      1. POST /v1/sessions  → get sessionHandle
      2. For each SQL statement: POST /v1/sessions/{handle}/statements
      3. For INSERT statements: poll /v1/sessions/{handle}/operations/{opHandle}
         until RUNNING, extract job ID
      4. Fall back to /jobs/overview scan if job ID not in operation result

    Returns the Flink job ID string.
    """
    s   = await _get_settings(session, pipeline.id)
    sql = await build_job_sql(session, pipeline, conn, tables, s)

    await _write_log(session, pipeline.id, "capture", "INFO",
                     f"Generated Flink SQL for {pipeline.source_type} source '{pipeline.name}' "
                     f"({len(tables)} table(s)). Submitting via SQL Gateway.")

    # Open a SQL Gateway session
    gw_resp = await _gw_post(
        "/v1/sessions",
        {
            "properties": {
                "execution.runtime-mode": "STREAMING",
                "parallelism.default": s.get("parallelism", "2"),
                "execution.checkpointing.interval":
                    str(int(float(s.get("checkpoint_interval_s", "30"))) * 1000),
            }
        },
    )
    session_handle = gw_resp.get("sessionHandle")
    if not session_handle:
        raise ValueError(f"No sessionHandle in SQL Gateway response: {gw_resp}")

    log.info("SQL Gateway session opened: %s", session_handle)

    job_id: Optional[str] = None
    stmts = [st.strip() for st in sql.split(";") if st.strip() and not st.strip().startswith("--")]

    for stmt in stmts:
        stmt_body = {"statement": stmt + ";"}
        op_resp = await _gw_post(
            f"/v1/sessions/{session_handle}/statements",
            stmt_body,
            timeout=120,
        )
        op_handle = op_resp.get("operationHandle")
        if not op_handle:
            log.debug("No operationHandle for stmt: %s...", stmt[:60])
            continue

        # For INSERT statements, poll for the job ID
        if stmt.upper().lstrip().startswith("INSERT"):
            for _ in range(30):
                await asyncio.sleep(2)
                try:
                    op_status = await _gw_get(
                        f"/v1/sessions/{session_handle}/operations/{op_handle}/status"
                    )
                    status_code = op_status.get("status", {}).get("statusCode", "")
                    if status_code in ("RUNNING", "FINISHED"):
                        # Try to get job ID from operation result
                        try:
                            result = await _gw_get(
                                f"/v1/sessions/{session_handle}/operations/{op_handle}/result/0"
                            )
                            for row in result.get("results", {}).get("data", []):
                                fields = row.get("fields", [])
                                if fields and fields[0]:
                                    job_id = str(fields[0])
                                    break
                        except Exception:
                            pass
                        break
                    elif status_code in ("ERROR", "CANCELED", "CLOSED"):
                        err_msg = op_status.get("status", {}).get("errorMessage", "Unknown error")
                        raise RuntimeError(f"SQL Gateway INSERT failed: {err_msg}")
                except httpx.HTTPStatusError:
                    break

    # Fallback: scan /jobs/overview for a newly started RUNNING job
    if not job_id:
        await asyncio.sleep(3)
        try:
            jobs_resp = await _flink_get("/jobs/overview")
            running = sorted(
                [j for j in jobs_resp.get("jobs", []) if j.get("state") in ("RUNNING", "CREATED")],
                key=lambda x: x.get("start-time", 0), reverse=True,
            )
            if running:
                job_id = running[0]["jid"]
        except Exception as e:
            log.warning("Could not poll /jobs/overview for job ID: %s", e)

    if not job_id:
        raise RuntimeError(
            "SQL submitted to Gateway but no job ID obtained. "
            "Check SQL Gateway logs: kubectl logs -n cdc <jm-pod> -c flink-sql-gateway"
        )

    await _write_log(session, pipeline.id, "routing", "INFO",
                     f"Flink job submitted via SQL Gateway. job_id={job_id}",
                     flink_job_id=job_id)
    return job_id


async def _write_log(
    session: AsyncSession,
    pipeline_id: int,
    phase: str,
    level: str,
    message: str,
    **kwargs,
) -> None:
    """Write a log line to the pipeline OS log file on the PVC."""
    import os as _os
    from pathlib import Path as _Path
    from datetime import datetime as _dt
    try:
        log_dir = _Path(_os.getenv("CDC_LOG_DIR",
                        _os.path.join(_os.getenv("CDC_STAGING_BASE", "/staging"), "logs")))
        log_dir.mkdir(parents=True, exist_ok=True)
        log_path = log_dir / f"pipeline-{pipeline_id}.log"
        ts = _dt.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"{ts} {level.upper():<5} [{phase}] {message}\n"
        with open(log_path, "a", encoding="utf-8") as _f:
            _f.write(line)
    except Exception as e:
        log.warning("Could not write pipeline log to file: %s", e)
