"""
Flink SQL generator — produces correct Flink 2.0 SQL for CDC pipelines and ETL canvas jobs.
Covers: oracle-cdc, mongodb-cdc, postgres-cdc source connectors + Doris sink connector.
"""
from __future__ import annotations

import os
from typing import Any

# ─── Connection parameters injected via env vars (from K8s secrets) ───────────
DORIS_FENODES = os.getenv("DORIS_FENODES", "stardata-fe.prod.svc.cluster.local:8030")
DORIS_USER = os.getenv("DORIS_USER", "root")
DORIS_PASS = os.getenv("DORIS_PASS", "")

ORACLE_HOST = os.getenv("ORACLE_HOST", "oracle-xe.prod.svc.cluster.local")
ORACLE_PORT = os.getenv("ORACLE_PORT", "1521")
# LogMiner requires a CDB root connection — connect to service XE (the CDB),
# not XEPDB1 (the PDB).  ORA-65040 fires when DBMS_LOGMNR is started from a PDB.
ORACLE_CDB   = os.getenv("ORACLE_CDB",  "XE")       # CDB root service name
ORACLE_PDB   = os.getenv("ORACLE_PDB",  "XEPDB1")   # kept for schema resolution
ORACLE_USER  = os.getenv("ORACLE_USER", "C##DBZUSER")
ORACLE_PASS  = os.getenv("ORACLE_PASS", "Priya1982")

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://root:PLACEHOLDER@mongodb.prod.svc.cluster.local:27017/?authSource=admin&replicaSet=rs0",
)

PG_HOST = os.getenv("PG_HOST", "postgresql.prod.svc.cluster.local")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "cache_testing")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASS = os.getenv("PG_PASS", "")


# ─────────────────────────────────────────────────────────────────────────────
# Python UDF registration DDL
# ─────────────────────────────────────────────────────────────────────────────

# mask_text is a pure-Python ScalarFunction (no JVM round-trip).
# mask.py is packaged as /opt/flink/lib/mask_udf.zip on every Flink node.
# The SET statements tell Flink's Python worker where to find the module.
# The CREATE FUNCTION statement is prepended to any canvas SQL that references
# a mask_text Function node so the UDF is always registered before the INSERT.
MASK = "\n".join([
    "SET 'python.files' = '/opt/flink/lib/mask_udf.zip';",
    "CREATE FUNCTION IF NOT EXISTS mask_text AS 'mask.mask_text' LANGUAGE PYTHON;",
])

# ─────────────────────────────────────────────────────────────────────────────
# Column DDL helpers
# ─────────────────────────────────────────────────────────────────────────────

def _flink_type(doris_type: str) -> str:
    """Convert a Doris column type to a Flink SQL type."""
    t = doris_type.upper().split("(")[0].strip()
    mapping = {
        "INT": "INT", "INTEGER": "INT",
        "BIGINT": "BIGINT", "LONG": "BIGINT",
        "SMALLINT": "SMALLINT", "TINYINT": "TINYINT",
        "FLOAT": "FLOAT", "DOUBLE": "DOUBLE",
        "DECIMAL": "DECIMAL(18, 6)", "NUMERIC": "DECIMAL(18, 6)",
        "VARCHAR": "STRING", "STRING": "STRING", "TEXT": "STRING",
        "CHAR": "STRING", "CLOB": "STRING",
        "DATE": "DATE",
        "DATETIME": "TIMESTAMP(3)", "TIMESTAMP": "TIMESTAMP(3)",
        "BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN",
        "JSON": "STRING",
    }
    return mapping.get(t, "STRING")


def _columns_to_flink_ddl(columns: list[dict], primary_keys: list[str]) -> str:
    """Build column definitions + PRIMARY KEY clause for a Flink CREATE TABLE."""
    pk_set = {k.lower() for k in primary_keys}
    lines: list[str] = []
    for c in columns:
        name = c["name"]
        ftype = _flink_type(c.get("type", "STRING"))
        lines.append(f"  `{name}` {ftype}")
    pk_def = ", ".join(f"`{k}`" for k in primary_keys)
    lines.append(f"  PRIMARY KEY ({pk_def}) NOT ENFORCED")
    return ",\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Source connector DDL
# ─────────────────────────────────────────────────────────────────────────────

def oracle_cdc_source_ddl(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
    startup_mode: str = "latest-offset",
    start_timestamp_ms: int | None = None,
    start_scn: int | None = None,
    # Dynamic connection overrides — when provided, take priority over env-var defaults
    conn_host: str | None = None,
    conn_port: str | None = None,
    conn_user: str | None = None,
    conn_pass: str | None = None,
    conn_cdb: str | None = None,
    conn_pdb: str | None = None,
    conn_schema: str | None = None,
) -> str:
    host   = conn_host   or ORACLE_HOST
    port   = conn_port   or ORACLE_PORT
    user   = conn_user   or ORACLE_USER
    passwd = conn_pass   if conn_pass is not None else ORACLE_PASS
    cdb    = conn_cdb    or ORACLE_CDB
    pdb    = conn_pdb    or ORACLE_PDB
    schema = conn_schema or "CACHE_TESTING"

    col_defs = _columns_to_flink_ddl(columns, primary_keys)
    src_id = f"src_oracle_{table_name}"
    # database-name must be the CDB name (XE), not the PDB (XEPDB1).
    # Debezium LogMiner requires a CDB root connection; ORA-65040 fires otherwise.
    # schema-name is qualified as PDB.SCHEMA so Debezium can locate the table.
    #
    # Schema history: SchemalessHistory extends MemoryDatabaseHistory and overrides
    # exists()/storageExists() to always return true.  This prevents
    # HistorizedRelationalDatabaseSchema.recover() from throwing:
    #   DebeziumException: The db history topic or its content is fully or partially missing
    # which fires when MemoryDatabaseHistory.exists() returns false on task restart
    # (the per-instance map is empty; the history was populated in the prior attempt).
    # SchemalessHistory is compiled from docker/flink-cdc/src/main/java/stardata/ and
    # deployed as /opt/flink/lib/stardata-history.jar in the flink-cdc image.
    # Oracle CDC SCN 0 fix is in SchemalessHistory.java (docker/flink-cdc/).
    # The original no-op storeRecord/recoverRecords meant the high-watermark SCN
    # written at end of snapshot was never persisted → streaming started at SCN 0.
    # Fixed: SchemalessHistory now stores records in a thread-safe in-memory list.
    extra_props: list[str] = []
    if startup_mode == "timestamp" and start_timestamp_ms is not None:
        extra_props.append(
            f"  'scan.startup.timestamp-millis' = '{start_timestamp_ms}'"
        )
    if startup_mode == "specific-offset" and start_scn is not None:
        extra_props.append(
            f"  'scan.startup.specific-offset.scn' = '{start_scn}'"
        )
    extra_block = (",\n" + ",\n".join(extra_props)) if extra_props else ""
    return f"""CREATE TABLE IF NOT EXISTS `{src_id}` (
{col_defs}
) WITH (
  'connector'          = 'oracle-cdc',
  'hostname'           = '{host}',
  'port'               = '{port}',
  'username'           = '{user}',
  'password'           = '{passwd}',
  'database-name'      = '{cdb}',
  'debezium.database.pdb.name'                       = '{pdb}',
  'schema-name'        = '{schema}',
  'table-name'         = '{table_name}',
  'scan.startup.mode'  = '{startup_mode}',
  'debezium.log.mining.strategy'                     = 'online_catalog',
  'debezium.database.history'                        = 'stardata.SchemalessHistory',
  'debezium.database.history.skip.unparseable.ddl'   = 'true',
  'debezium.database.history.store.only.monitored.tables.ddl' = 'true',
  'debezium.database.oracle.jdbc.socket.timeout.ms'  = '120000',
  'debezium.log.mining.session.max.range.size.mb'    = '500',
  'debezium.database.oracle.jdbc.socket.keepAlive'   = 'true',
  'debezium.database.oracle.net.CONNECT_TIMEOUT'     = '120000',
  'debezium.database.oracle.jdbc.ReadTimeout'        = '120000'{extra_block}
);"""


def mongodb_cdc_source_ddl(
    collection_name: str,
    columns: list[dict],
    primary_keys: list[str],
    startup_mode: str = "initial",
    start_timestamp_ms: int | None = None,
    start_optime: str | None = None,
    # Dynamic connection overrides
    conn_hosts: str | None = None,
    conn_user: str | None = None,
    conn_pass: str | None = None,
    conn_database: str | None = None,
    conn_replica_set: str | None = None,
    conn_auth_source: str | None = None,
) -> str:
    hosts       = conn_hosts    or "mongodb.prod.svc.cluster.local:27017"
    user        = conn_user     or "root"
    passwd      = conn_pass     if conn_pass is not None else os.getenv("MONGO_PASS", "")
    database    = conn_database or "cache_testing"
    auth_source = conn_auth_source or "admin"
    replica_set = conn_replica_set

    col_defs = _columns_to_flink_ddl(columns, primary_keys)
    src_id = f"src_mongo_{collection_name}"
    extra_props: list[str] = []
    if startup_mode == "timestamp" and start_timestamp_ms is not None:
        extra_props.append(
            f"  'scan.startup.timestamp-millis' = '{start_timestamp_ms}'"
        )
    if startup_mode == "specific-offset" and start_optime is not None:
        extra_props.append(
            f"  'scan.startup.specific-offset.timestamp' = '{start_optime}'"
        )
    if replica_set:
        extra_props.append(f"  'connection.options' = 'replicaSet={replica_set}&authSource={auth_source}'")
    extra_block = (",\n" + ",\n".join(extra_props)) if extra_props else ""
    return f"""CREATE TABLE IF NOT EXISTS `{src_id}` (
{col_defs}
) WITH (
  'connector'          = 'mongodb-cdc',
  'hosts'              = '{hosts}',
  'username'           = '{user}',
  'password'           = '{passwd}',
  'database'           = '{database}',
  'collection'         = '{collection_name}',
  'scan.startup.mode'  = '{startup_mode}',
  'copy.existing'      = '{str(startup_mode == "initial").lower()}'{extra_block}
);"""


def postgres_cdc_source_ddl(
    table_name: str,
    columns: list[dict],
    primary_keys: list[str],
    startup_mode: str = "initial",
    start_timestamp_ms: int | None = None,
    start_lsn: str | None = None,
    # Dynamic connection overrides
    conn_host: str | None = None,
    conn_port: str | None = None,
    conn_user: str | None = None,
    conn_pass: str | None = None,
    conn_database: str | None = None,
    conn_schema: str | None = None,
) -> str:
    host     = conn_host     or PG_HOST
    port     = conn_port     or PG_PORT
    user     = conn_user     or PG_USER
    passwd   = conn_pass     if conn_pass is not None else PG_PASS
    database = conn_database or PG_DB
    schema   = conn_schema   or "public"

    col_defs = _columns_to_flink_ddl(columns, primary_keys)
    src_id = f"src_pg_{table_name}"
    slot_name = f"etl_cdc_{table_name.lower()}"
    extra_props: list[str] = []
    if startup_mode == "timestamp" and start_timestamp_ms is not None:
        extra_props.append(
            f"  'scan.startup.timestamp-millis' = '{start_timestamp_ms}'"
        )
    if startup_mode == "specific-offset" and start_lsn is not None:
        extra_props.append(
            f"  'scan.startup.specific-offset.file' = '{start_lsn}'"
        )
    extra_block = (",\n" + ",\n".join(extra_props)) if extra_props else ""
    return f"""CREATE TABLE IF NOT EXISTS `{src_id}` (
{col_defs}
) WITH (
  'connector'              = 'postgres-cdc',
  'hostname'               = '{host}',
  'port'                   = '{port}',
  'username'               = '{user}',
  'password'               = '{passwd}',
  'database-name'          = '{database}',
  'schema-name'            = '{schema}',
  'table-name'             = '{table_name}',
  'slot.name'              = '{slot_name}',
  'scan.startup.mode'      = '{startup_mode}',
  'scan.incremental.snapshot.enabled' = 'true',
  'decoding.plugin.name'   = 'pgoutput'{extra_block}
);"""


# ─────────────────────────────────────────────────────────────────────────────
# Sink connector DDL (Doris)
# ─────────────────────────────────────────────────────────────────────────────

def doris_sink_ddl(
    sink_id: str,
    target_table: str,
    columns: list[dict],
    primary_keys: list[str],
    enable_delete: bool = True,
    table_type: str = "native",
) -> str:
    col_defs = _columns_to_flink_ddl(columns, primary_keys)
    delete_prop = "'true'" if enable_delete else "'false'"

    if table_type == "iceberg":
        # Iceberg sink via Flink Iceberg connector targeting Polaris
        return f"""CREATE TABLE IF NOT EXISTS `{sink_id}` (
{col_defs}
) WITH (
  'connector'              = 'iceberg',
  'catalog-type'           = 'rest',
  'uri'                    = 'http://polaris-rest.prod.svc.cluster.local:8181/api/catalog',
  'catalog-name'           = 'polaris',
  'warehouse'              = 's3://xdatatoiceberg1/warehouse',
  'database-name'          = 'ods_caching_iceberg',
  'table-name'             = '{target_table}',
  'write.format.default'   = 'parquet',
  'write.upsert.enabled'   = 'true'
);"""
    else:
        # DROP + CREATE (not IF NOT EXISTS) so each fresh session always uses
        # the current schema. Each job start opens a new SQL Gateway session so
        # the DROP only affects the in-session virtual table, not Doris data.
        return f"""DROP TABLE IF EXISTS `{sink_id}`;
CREATE TABLE `{sink_id}` (
{col_defs}
) WITH (
  'connector'              = 'doris',
  'fenodes'                = '{DORIS_FENODES}',
  'table.identifier'       = 'ODS_CACHING.{target_table}',
  'username'               = '{DORIS_USER}',
  'password'               = '{DORIS_PASS}',
  'sink.properties.format' = 'json',
  'sink.properties.read_json_by_line' = 'true',
  'sink.enable-delete'     = {delete_prop},
  'sink.label-prefix'      = 'etl_{target_table.lower()}',
  'sink.buffer-flush.max-rows' = '10000',
  'sink.buffer-flush.interval' = '5000'
);"""


def insert_into_statement(sink_id: str, src_id: str, columns: list[dict]) -> str:
    """Generate INSERT INTO sink SELECT * FROM src."""
    col_names = ", ".join(f"`{c['name']}`" for c in columns)
    return f"INSERT INTO `{sink_id}`\nSELECT {col_names} FROM `{src_id}`;"


# ─────────────────────────────────────────────────────────────────────────────
# Full CDC pipeline SQL generator
# ─────────────────────────────────────────────────────────────────────────────

def generate_cdc_sql(
    src_type: str,         # oracle / mongodb / postgres
    schema: str,           # CACHE_TESTING / cache_testing
    tables: list[str],
    columns_map: dict[str, list[dict]],   # table -> [{name, type, ...}]
    pk_map: dict[str, list[str]],         # table -> [pk_col, ...]
    target_prefix: str,
    table_type: str,       # native / iceberg
    change_mode: str,      # upsert / append
    startup_mode: str = "latest-offset",  # scan.startup.mode for all CDC sources in this pipeline
) -> dict[str, list[str]]:
    """
    Generate all Flink SQL statements for a CDC pipeline.
    Returns {"statements": [...], "table_sqls": {table: [stmts]}}

    startup_mode is forwarded to every source connector as scan.startup.mode.
    Oracle CDC valid values: initial | snapshot | latest-offset  (NOT "never").
    postgres-cdc also accepts "never".  Default "latest-offset" = stream from
    current log position without snapshot — safe for restarts.
    Pass "initial" to trigger a full table snapshot first.
    """
    all_statements: list[str] = []
    table_sqls: dict[str, list[str]] = {}

    enable_delete = change_mode == "upsert"

    # Enable checkpointing so Doris stream load commits periodically.
    # Without this, Doris buffers rows in memory but never commits them to storage.
    all_statements.append("SET 'execution.checkpointing.interval' = '5s';")

    for table in tables:
        cols = columns_map.get(table, [])
        pks = pk_map.get(table, [cols[0]["name"]] if cols else ["id"])
        target_tbl = f"{target_prefix}{table.lower()}"
        sink_id = f"sink_{target_tbl}"

        # Source DDL
        if src_type == "oracle":
            src_id = f"src_oracle_{table}"
            src_ddl = oracle_cdc_source_ddl(table, cols, pks, startup_mode=startup_mode)
        elif src_type == "mongodb":
            src_id = f"src_mongo_{table}"
            src_ddl = mongodb_cdc_source_ddl(table, cols, pks, startup_mode=startup_mode)
        else:  # postgres
            src_id = f"src_pg_{table}"
            src_ddl = postgres_cdc_source_ddl(table, cols, pks, startup_mode=startup_mode)

        # Sink DDL
        sink_ddl = doris_sink_ddl(sink_id, target_tbl, cols, pks, enable_delete, table_type)

        # INSERT
        insert = insert_into_statement(sink_id, src_id, cols)

        stmts = [src_ddl, sink_ddl, insert]
        all_statements.extend(stmts)
        table_sqls[table] = stmts

    return {"statements": all_statements, "table_sqls": table_sqls}


# ─────────────────────────────────────────────────────────────────────────────
# Flink ETL canvas SQL generator
# ─────────────────────────────────────────────────────────────────────────────

def _node_source_ddl(
    node: dict,
    columns: list[dict],
    pks: list[str],
    startup_mode: str = "never",
    start_timestamp_ms: int | None = None,
    start_log_position: str | None = None,
    conn_kwargs: dict | None = None,
) -> tuple[str, str]:
    """
    Generate source DDL for a canvas source node. Returns (src_id, ddl).
    conn_kwargs: optional dict of connector overrides extracted from a SourceConnection
                 (e.g. {"conn_host": "...", "conn_pass": "...", "conn_schema": "..."})
    """
    sub = node.get("sub", "oracle")
    label_parts = (node.get("label") or "").split("\n")
    table_name = label_parts[1].strip() if len(label_parts) > 1 else "unknown"
    ck = conn_kwargs or {}

    if sub == "oracle":
        src_id = f"src_oracle_{table_name}"
        scn = int(start_log_position) if startup_mode == "specific-offset" and start_log_position else None
        ddl = oracle_cdc_source_ddl(
            table_name, columns, pks,
            startup_mode=startup_mode,
            start_timestamp_ms=start_timestamp_ms,
            start_scn=scn,
            **ck,
        )
    elif sub == "mongodb":
        src_id = f"src_mongo_{table_name}"
        ddl = mongodb_cdc_source_ddl(
            table_name, columns, pks,
            startup_mode=startup_mode,
            start_timestamp_ms=start_timestamp_ms,
            start_optime=start_log_position if startup_mode == "specific-offset" else None,
            **ck,
        )
    elif sub == "postgres":
        src_id = f"src_pg_{table_name}"
        ddl = postgres_cdc_source_ddl(
            table_name, columns, pks,
            startup_mode=startup_mode,
            start_timestamp_ms=start_timestamp_ms,
            start_lsn=start_log_position if startup_mode == "specific-offset" else None,
            **ck,
        )
    else:
        src_id = f"src_catalog_{table_name}"
        ddl = f"-- Catalog source: {table_name} (configure manually)\n"
    return src_id, ddl


def _conn_to_kwargs(conn: Any) -> dict:
    """
    Convert a SourceConnection ORM object to the conn_kwargs dict understood by
    oracle/postgres/mongodb_cdc_source_ddl.  Returns an empty dict if conn is None.
    """
    if conn is None:
        return {}
    db_type = getattr(conn, "db_type", None)
    if db_type == "oracle":
        return {
            "conn_host":   conn.host,
            "conn_port":   conn.port,
            "conn_user":   conn.username,
            "conn_pass":   conn.password,
            "conn_cdb":    conn.oracle_cdb,
            "conn_pdb":    conn.oracle_pdb,
            "conn_schema": conn.oracle_schema,
        }
    elif db_type == "postgres":
        return {
            "conn_host":     conn.host,
            "conn_port":     conn.port,
            "conn_user":     conn.username,
            "conn_pass":     conn.password,
            "conn_database": conn.pg_database,
            "conn_schema":   conn.pg_schema,
        }
    elif db_type == "mongodb":
        return {
            "conn_hosts":       conn.mongo_hosts,
            "conn_user":        conn.username,
            "conn_pass":        conn.password,
            "conn_database":    conn.mongo_database,
            "conn_replica_set": conn.mongo_replica_set,
            "conn_auth_source": conn.mongo_auth_source,
        }
    return {}


def generate_canvas_sql(
    job_name: str,
    nodes: list[dict],
    edges: list[list[str]],
    target_table: str,
    table_type: str,
    src_columns: list[dict],
    src_pks: list[str],
    startup_mode: str = "never",
    start_timestamp_ms: int | None = None,
    start_log_position: str | None = None,
    conn: Any = None,   # optional SourceConnection ORM object
) -> str:
    """
    Generate Flink SQL from canvas node graph.
    Handles: source, filter, map, join, window, dedup, quality, target, rejects.
    Returns complete SQL string.
    """
    src_nodes = [n for n in nodes if n.get("kind") == "src"]
    trf_nodes = [n for n in nodes if n.get("kind") == "trf"]
    tgt_nodes = [n for n in nodes if n.get("kind") == "tgt"]
    rej_nodes = [n for n in nodes if n.get("kind") == "rej"]

    # Detect mask_text Function nodes so we can register the UDF once.
    # Nodes use sub="function" (kind="trf"); type field may or may not be set.
    _mask_nodes = [
        n for n in nodes
        if (n.get("sub") == "function" or n.get("type") == "function")
        and (n.get("data") or {}).get("fn", "mask_text") == "mask_text"
    ]
    _needs_mask_udf = bool(_mask_nodes)

    lines: list[str] = [
        f"-- Flink ETL Job: {job_name}",
        "-- Auto-generated by StarData ETL API",
        "",
        # Checkpointing must be enabled explicitly — without it the interval is
        # Long.MAX_VALUE and the Doris stream-load sink never commits.
        "SET 'execution.checkpointing.interval' = '5s';",
        "SET 'execution.checkpointing.mode' = 'AT_LEAST_ONCE';",
        "",
    ]

    # Register the mask_text Python UDF before any statement that uses it.
    if _needs_mask_udf:
        lines.append("-- Python UDF: mask_text (stateless, runs in Flink Python worker)")
        lines.append(MASK)
        lines.append("")

    # 1. Source DDL
    conn_kwargs = _conn_to_kwargs(conn)
    src_ids: list[str] = []
    for sn in src_nodes:
        src_id, ddl = _node_source_ddl(
            sn, src_columns, src_pks,
            startup_mode=startup_mode,
            start_timestamp_ms=start_timestamp_ms,
            start_log_position=start_log_position,
            conn_kwargs=conn_kwargs,
        )
        lines.append(ddl)
        lines.append("")
        src_ids.append(src_id)

    if not src_ids:
        lines.append("-- ERROR: No source nodes found in canvas")
        return "\n".join(lines)

    primary_src = src_ids[0]
    cols = src_columns

    # 2. Sink DDL — schema depends on transform type.
    # For group-agg: sink only needs (group_col, agg_col1, ...) not all source columns.
    # For custom SQL: sink schema is derived from the SELECT column list in the SQL.
    # For all others: sink mirrors source columns.
    sink_id = f"sink_{target_table}"
    if tgt_nodes:
        # Peek at transform nodes to determine sink schema
        _has_group_agg_peek = any(n.get("sub") == "group-agg" for n in trf_nodes)
        _has_custom_sql_peek = any(n.get("sub") == "customsql" for n in trf_nodes)
        if _has_group_agg_peek:
            # Derive sink columns from group-agg config
            _ga_node = next(n for n in trf_nodes if n.get("sub") == "group-agg")
            _ga_data = _ga_node.get("data") or {}
            _ga_label = (_ga_node.get("label") or "").split("\n")
            _group_col = _ga_data.get("groupBy") or (_ga_label[1].strip() if len(_ga_label) > 1 else (src_pks[0] if src_pks else "id"))
            _agg_expr = _ga_data.get("agg") or "COUNT(*) AS cnt"
            # Build narrow sink columns: group col + each agg output col
            # Doris key columns must not be STRING — use VARCHAR(255)
            _sink_cols: list[dict] = [{"name": _group_col, "type": "VARCHAR(255)"}]
            import re as _re_agg
            for _agg_part in _agg_expr.split(","):
                _agg_part = _agg_part.strip()
                _alias_match = _re_agg.search(r'\bAS\s+(\w+)\s*$', _agg_part, _re_agg.IGNORECASE)
                if _alias_match:
                    # SUM() on DECIMAL → DECIMAL(38,6); COUNT() → BIGINT
                    _is_sum = _re_agg.match(r'\s*SUM\s*\(', _agg_part, _re_agg.IGNORECASE)
                    _agg_type = "DECIMAL(38, 6)" if _is_sum else "BIGINT"
                    _sink_cols.append({"name": _alias_match.group(1), "type": _agg_type})
            _sink_pks = [_group_col]
            lines.append(doris_sink_ddl(sink_id, target_table, _sink_cols, _sink_pks, True, table_type))
        elif _has_custom_sql_peek:
            # Derive sink columns from the custom SQL SELECT list
            _cs_node = next(n for n in trf_nodes if n.get("sub") == "customsql")
            _cs_data = _cs_node.get("data") or {}
            _cs_sql = _cs_data.get("sql") or ""
            # Parse SELECT col_list FROM to extract output column names
            import re as _re
            _sel_match = _re.search(r'SELECT\s+(.*?)\s+FROM\b', _cs_sql, _re.IGNORECASE | _re.DOTALL)
            if _sel_match:
                _cs_cols: list[dict] = []
                for _col_expr in _sel_match.group(1).split(","):
                    _col_expr = _col_expr.strip()
                    # "UPPER(STATUS) AS STATUS_UPPER" → STATUS_UPPER; "ORDER_ID" → ORDER_ID
                    _alias = _re.search(r'\bAS\s+(\w+)\s*$', _col_expr, _re.IGNORECASE)
                    _col_name = _alias.group(1) if _alias else _re.sub(r'[^a-zA-Z0-9_]', '', _col_expr.split(".")[-1])
                    if _col_name:
                        # Infer type from source columns if available
                        _src_match = next((c for c in src_columns if c["name"].upper() == _col_name.upper()), None)
                        _col_type = _src_match["type"] if _src_match else "STRING"
                        _cs_cols.append({"name": _col_name, "type": _col_type})
                _cs_pks = [c["name"] for c in _cs_cols if c["name"].upper() in {p.upper() for p in src_pks}] or (src_pks if src_pks else ["id"])
                lines.append(doris_sink_ddl(sink_id, target_table, _cs_cols or cols, _cs_pks, True, table_type))
            else:
                lines.append(doris_sink_ddl(sink_id, target_table, cols, src_pks, True, table_type))
        else:
            lines.append(doris_sink_ddl(sink_id, target_table, cols, src_pks, True, table_type))
        lines.append("")

    # Rejects sink DDL
    rej_sink_id = f"sink_{target_table}_rejects"
    if rej_nodes:
        rej_cols = cols + [{"name": "_reject_reason", "type": "STRING"}]
        lines.append(doris_sink_ddl(rej_sink_id, f"{target_table}_rejects", rej_cols, src_pks, False, "native"))
        lines.append("")

    # 3. Build SELECT with transforms
    select_expr = ", ".join(f"`{c['name']}`" for c in cols)
    where_clauses: list[str] = []
    computed_cols: list[str] = []
    has_window = False
    has_dedup = False
    has_group_agg = False
    has_topn = False
    has_custom_sql = False
    quality_rule: str = ""
    # For group-agg
    group_by_cols: str = ""
    group_agg_expr: str = ""
    # For top-n
    topn_part_by: str = ""
    topn_order_by: str = "PROCTIME() DESC"
    topn_n: int = 10
    # For window aggregate
    window_size: str = "1 MINUTE"
    # For custom SQL
    custom_sql_expr: str = ""

    for tn in trf_nodes:
        sub = tn.get("sub", "")
        data = tn.get("data") or {}
        label = tn.get("label", "")
        label_lines = label.split("\n")
        condition = label_lines[1].strip() if len(label_lines) > 1 else ""

        if sub == "filter":
            # Prefer data.condition, fall back to label line 2
            cond = data.get("condition") or condition
            if cond:
                where_clauses.append(cond)
        elif sub in ("map", "columns"):
            # Prefer data.expr, fall back to label line 2
            expr = data.get("expr") or condition
            if expr:
                computed_cols.append(expr)
        elif sub == "function":
            # Function node: emit mask_text(col [, type]) AS col expressions.
            # data.fn  : UDF name selected in the UI (default "mask_text")
            # data.col : input column name
            # data.mask_type : optional mask strategy (full/partial/email/phone/hash)
            fn_name  = (data.get("fn")        or "mask_text").strip()
            col_name = (data.get("col")       or condition or "").strip()
            mtype    = (data.get("mask_type") or "full").strip()
            if col_name:
                if fn_name == "mask_text":
                    computed_cols.append(
                        f"mask_text(`{col_name}`, '{mtype}') AS `{col_name}`"
                    )
                else:
                    computed_cols.append(f"{fn_name}(`{col_name}`) AS `{col_name}`")
        elif sub == "join":
            # Lookup join placeholder
            lines.append("-- Lookup join: configure dimension table manually")
            lines.append("-- CREATE TABLE dim_table (...) WITH ('connector'='jdbc', ...);")
            lines.append("")
        elif sub == "window":
            has_window = True
            window_size = data.get("size") or condition or "1 MINUTE"
        elif sub == "dedup":
            has_dedup = True
        elif sub == "quality":
            quality_rule = data.get("rules") or condition or "1=1"
        elif sub == "group-agg":
            has_group_agg = True
            group_by_cols = data.get("groupBy") or condition or (src_pks[0] if src_pks else "id")
            group_agg_expr = data.get("agg") or "COUNT(*) AS cnt, SUM(`{}`".format(cols[0]["name"] if cols else "id") + "`) AS total_sum"
        elif sub == "topn":
            has_topn = True
            topn_part_by = data.get("partBy") or condition or (src_pks[0] if src_pks else "id")
            topn_order_by = data.get("orderBy") or "PROCTIME() DESC"
            try:
                topn_n = int(data.get("n") or 10)
            except (ValueError, TypeError):
                topn_n = 10
        elif sub == "customsql":
            has_custom_sql = True
            custom_sql_expr = data.get("sql") or condition

    # Build final SELECT
    # For function/map nodes that produce "expr AS `col`", substitute the
    # original column in-place so the SELECT width stays identical to the sink.
    # e.g. mask_text(`EMAIL`, 'email') AS `EMAIL` replaces `EMAIL` — not appends.
    if computed_cols:
        # Build a dict of col_name → replacement expression for in-place substitution
        import re as _re
        _replacements: dict[str, str] = {}
        _extra: list[str] = []
        for _expr in computed_cols:
            # Match "... AS `col_name`" or "... AS col_name" at end of expression
            _m = _re.search(r'\bAS\s+`?(\w+)`?\s*$', _expr, _re.IGNORECASE)
            if _m:
                _col = _m.group(1).upper()
                _replacements[_col] = _expr
            else:
                _extra.append(_expr)   # no alias — just append as before

        # Rebuild select_expr substituting masked expressions in-place
        _col_parts = []
        for c in cols:
            _up = c['name'].upper()
            if _up in _replacements:
                _col_parts.append(_replacements[_up])
            else:
                _col_parts.append(f"`{c['name']}`")
        select_expr = ", ".join(_col_parts)
        if _extra:
            select_expr += ", " + ", ".join(_extra)

    where_str = ""
    if where_clauses:
        where_str = "\nWHERE " + "\n  AND ".join(where_clauses)

    if has_custom_sql and custom_sql_expr:
        # Custom SQL: replace {input} placeholder with the source table id
        resolved = custom_sql_expr.replace("{input}", f"`{primary_src}`")
        lines.append("-- Custom SQL transform")
        lines.append(f"INSERT INTO `{sink_id}`")
        lines.append(resolved.rstrip(";") + ";")
    elif has_topn:
        # Top-N: ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) <= N
        pk_backtick = f"`{src_pks[0]}`" if src_pks else "`id`"
        lines.append(f"-- Top-N: top {topn_n} per partition of {topn_part_by}")
        lines.append(f"INSERT INTO `{sink_id}`")
        lines.append(f"SELECT {select_expr}")
        lines.append(f"FROM (")
        lines.append(f"  SELECT {select_expr},")
        lines.append(f"    ROW_NUMBER() OVER (")
        lines.append(f"      PARTITION BY `{topn_part_by}`")
        lines.append(f"      ORDER BY {topn_order_by}")
        lines.append(f"    ) AS _rn")
        lines.append(f"  FROM `{primary_src}`{where_str}")
        lines.append(f") WHERE _rn <= {topn_n};")
    elif has_group_agg:
        # Group aggregate: GROUP BY key columns
        lines.append(f"-- Group aggregate by {group_by_cols}")
        lines.append(f"INSERT INTO `{sink_id}`")
        lines.append(f"SELECT `{group_by_cols}`, {group_agg_expr}")
        lines.append(f"FROM `{primary_src}`{where_str}")
        lines.append(f"GROUP BY `{group_by_cols}`;")
    elif has_dedup:
        # Deduplication for CDC (changelog) streams.
        # ROW_NUMBER() OVER (...) requires an append-only stream and fails with:
        #   StreamPhysicalDeduplicate doesn't support consuming update+delete changes
        # Instead: SELECT DISTINCT deduplicates by projecting all columns — Flink's
        # planner folds this into a stateful aggregate that handles changelog streams.
        # The Doris sink's upsert-on-pk ensures only the latest version per PK is kept.
        pk_col = src_pks[0] if src_pks else "id"
        lines.append(f"-- Deduplication: DISTINCT on primary key (CDC changelog-safe)")
        lines.append(f"INSERT INTO `{sink_id}`")
        lines.append(f"SELECT DISTINCT {select_expr}")
        lines.append(f"FROM `{primary_src}`{where_str};")
    elif has_window:
        pk_col = src_pks[0] if src_pks else "id"
        # Parse window_size into an INTERVAL expression (e.g. "1 MINUTE" → INTERVAL '1' MINUTE)
        parts = window_size.strip().split()
        if len(parts) == 2 and parts[0].isdigit():
            interval_expr = f"INTERVAL '{parts[0]}' {parts[1]}"
        else:
            interval_expr = f"INTERVAL '1' MINUTE"
        lines.append(f"-- Tumbling window aggregate: {window_size}")
        lines.append(f"INSERT INTO `{sink_id}`")
        lines.append(f"SELECT `{pk_col}`, COUNT(*) AS event_count, TUMBLE_END(proc_time, {interval_expr}) AS window_end")
        lines.append(f"FROM TABLE(TUMBLE(TABLE `{primary_src}`, DESCRIPTOR(proc_time), {interval_expr})){where_str}")
        lines.append(f"GROUP BY `{pk_col}`, TUMBLE(proc_time, {interval_expr});")
    else:
        lines.append(f"INSERT INTO `{sink_id}`")
        lines.append(f"SELECT {select_expr}")
        lines.append(f"FROM `{primary_src}`{where_str};")

    # Quality rejects
    if rej_nodes and quality_rule:
        lines.append("")
        lines.append(f"-- Quality rejects: rows failing rule '{quality_rule}'")
        lines.append(f"INSERT INTO `{rej_sink_id}`")
        lines.append(f"SELECT {select_expr}, '{quality_rule}' AS _reject_reason")
        lines.append(f"FROM `{primary_src}`")
        lines.append(f"WHERE NOT ({quality_rule});")

    return "\n".join(lines)
