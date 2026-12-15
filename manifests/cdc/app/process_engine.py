"""
CDC Process Engine — GoldenGate/Fivetran-style Capture + Apply separation.

Architecture (mirrors GoldenGate Extract → Trail Files → Replicat):
  ┌────────────────────────────────────────────────────────────────────┐
  │  SOURCE DB                                                          │
  │  Oracle (redo/archive logs)  ──┐                                   │
  │  PostgreSQL (WAL)             ─┼─► CAPTURE process (Flink CDC job) │
  │  MongoDB (oplog)              ─┘      │                            │
  └───────────────────────────────────────│────────────────────────────┘
                                          │  writes JSON/CSV files
                                          ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  STAGING (worker8 PVC: /home/local-path-provisioner/cdc-staging/)   │
  │   oracle/cache_testing/CUSTOMERS/   ← partitioned by date/scn       │
  │   postgresql/cache_testing/public.customers/                         │
  │   mongodb/cache_testing/customers/                                   │
  └────────────────────────────────────────│────────────────────────────┘
                                           │  reads JSON/CSV files
                                           ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │  APPLY process (Flink FileSystem source → Doris StreamLoad sink)    │
  │   ods_oracle_cache_testing.customers                                 │
  │   ods_pg_cache_testing.customers                                     │
  │   ods_mongo_cache_testing.customers                                  │
  └─────────────────────────────────────────────────────────────────────┘

Each CAPTURE job is a separate Flink streaming job per source.
Each APPLY job is a separate Flink streaming job per source.
Both are submitted via kubectl exec into the Flink JM pod using sql-client.sh.

Add/remove tables: update pipeline_table rows + call resync endpoint.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
from datetime import datetime
from typing import Optional

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Connection, Event, Pipeline, PipelineLog, PipelineSetting, PipelineTable, Setting

log = logging.getLogger(__name__)

# ─── Environment ─────────────────────────────────────────────────────────────
FLINK_REST      = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
FLINK_JM_POD    = os.getenv("CDC_FLINK_JM_POD",  "")   # auto-detected if empty
FLINK_NAMESPACE = os.getenv("CDC_FLINK_NS",       "cdc")
STAGING_BASE    = os.getenv("CDC_STAGING_BASE",   "/staging")  # mounted PVC path
DORIS_HOST      = os.getenv("CDC_DORIS_HOST",     "stardata-fe.prod.svc.cluster.local")
DORIS_MYSQL_PORT= os.getenv("CDC_DORIS_MYSQL_PORT","9030")
DORIS_HTTP_PORT = os.getenv("CDC_DORIS_HTTP_PORT", "8030")
DORIS_USER      = os.getenv("CDC_DORIS_USER",     "root")
DORIS_PASSWORD  = os.getenv("CDC_DORIS_PASSWORD",  "")
KAFKA_BOOTSTRAP = os.getenv("CDC_KAFKA_BOOTSTRAP", "strimzi-kafka-kafka-bootstrap.prod.svc.cluster.local:9092")

# Default settings (can be overridden per pipeline)
_DEFAULTS: dict[str, str] = {
    "parallelism":             "2",
    "snapshot_chunk_mb":       "64",
    "snapshot_fetch_size":     "1024",
    "poll_max_batch_size":     "2048",
    "heartbeat_s":             "30",
    "checkpoint_interval_s":   "30",
    "sink_flush_interval_ms":  "5000",
    "sink_max_retries":        "3",
    "log_mining_strategy":     "online_catalog",
}


# ─── Helpers ─────────────────────────────────────────────────────────────────

async def _get_settings(session: AsyncSession, pipeline_id: int) -> dict[str, str]:
    ws = {r.key: r.value for r in (await session.execute(select(Setting))).scalars().all()}
    ps = {r.key: r.value for r in (await session.execute(
        select(PipelineSetting).where(PipelineSetting.pipeline_id == pipeline_id)
    )).scalars().all()}
    return {**_DEFAULTS, **ws, **ps}


async def _write_log(session: AsyncSession, pipeline_id: int,
                     phase: str, level: str, message: str, **kw) -> None:
    try:
        session.add(PipelineLog(pipeline_id=pipeline_id, phase=phase,
                                level=level, message=message, **kw))
    except Exception as e:
        log.debug("Could not write pipeline log: %s", e)


async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


async def _flink_post(path: str, body: dict) -> dict:
    async with httpx.AsyncClient(timeout=30) as c:
        r = await c.post(f"{FLINK_REST}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _get_jm_pod() -> str:
    """Return the Flink JM pod name."""
    if FLINK_JM_POD:
        return FLINK_JM_POD
    proc = await asyncio.create_subprocess_exec(
        "kubectl", "get", "pods", "-n", FLINK_NAMESPACE,
        "-l", "component=jobmanager",
        "-o", "jsonpath={.items[0].metadata.name}",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
    pod = out.decode().strip()
    if not pod:
        raise RuntimeError("No Flink JM pod found")
    return pod


async def _submit_sql_via_sqlclient(sql_script: str, job_name: str) -> str:
    """
    Write sql_script to a temp file inside the Flink JM container,
    then execute it via sql-client.sh -f.

    Returns the Flink job ID extracted from the output.
    """
    jm_pod = await _get_jm_pod()
    # Write SQL to temp file in JM pod
    remote_sql = f"/tmp/cdc_job_{job_name}_{int(datetime.utcnow().timestamp())}.sql"

    # Use printf to write (avoids shell quoting issues with heredoc)
    write_cmd = ["kubectl", "exec", "-n", FLINK_NAMESPACE, jm_pod,
                 "-c", "flink-main-container", "--",
                 "bash", "-c", f"cat > {remote_sql} << 'CDSQLEOF'\n{sql_script}\nCDSQLEOF"]
    # Use a simpler approach: write via python inside the container
    b64_sql = __import__("base64").b64encode(sql_script.encode()).decode()
    write_cmd = ["kubectl", "exec", "-n", FLINK_NAMESPACE, jm_pod,
                 "-c", "flink-main-container", "--",
                 "bash", "-c",
                 f"python3 -c \"import base64; open('{remote_sql}','w').write(base64.b64decode('{b64_sql}').decode())\""]

    proc = await asyncio.create_subprocess_exec(
        *write_cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    _, err = await asyncio.wait_for(proc.communicate(), timeout=15)
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to write SQL to JM pod: {err.decode()}")

    # Execute sql-client.sh -f <remote_sql>
    exec_cmd = ["kubectl", "exec", "-n", FLINK_NAMESPACE, jm_pod,
                "-c", "flink-main-container", "--",
                "/opt/flink/bin/sql-client.sh", "-f", remote_sql]

    proc = await asyncio.create_subprocess_exec(
        *exec_cmd,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await asyncio.wait_for(proc.communicate(), timeout=120)
    output = out.decode() + err.decode()
    log.info("sql-client output for %s:\n%s", job_name, output[:2000])

    if "Exception" in output and "job" not in output.lower():
        raise RuntimeError(f"SQL client error:\n{output[:1000]}")

    # Extract job ID from output  
    # Flink prints: Job ID: <uuid>
    import re
    m = re.search(r"[Jj]ob[\s_][Ii][Dd][:\s]+([0-9a-f]{32})", output)
    if m:
        return m.group(1)

    # Fallback: check /jobs endpoint for a new job
    await asyncio.sleep(3)
    jobs = await _flink_get("/jobs")
    running = [j for j in jobs.get("jobs", []) if j.get("status") in ("RUNNING", "CREATED")]
    if running:
        return running[-1]["id"]

    return "submitted"  # job submitted but id not captured


async def _cancel_flink_job(job_id: str) -> None:
    """Cancel a Flink job gracefully."""
    try:
        await _flink_post(f"/jobs/{job_id}", {})
    except Exception:
        pass
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            await c.patch(f"{FLINK_REST}/jobs/{job_id}", params={"mode": "cancel"})
    except Exception:
        pass


def _staging_path(source_type: str, source_database: str, table: str) -> str:
    """Return the staging directory path for a specific table."""
    return f"{STAGING_BASE}/{source_type.lower()}/{source_database.lower()}/{table.lower()}"


def _doris_db(source_type: str, source_database: str) -> str:
    prefix = {"oracle": "ods_oracle", "postgresql": "ods_pg", "mongodb": "ods_mongo"}.get(source_type.lower(), "ods")
    return f"{prefix}_{source_database.lower()}"


# ─── Doris DDL helper ────────────────────────────────────────────────────────

async def ensure_doris_table(session: AsyncSession, pipeline: Pipeline,
                              conn: Connection, table: PipelineTable) -> str:
    """
    Create Doris target DB + table if they don't exist.
    Uses pymysql to connect directly.
    Returns the full Doris table name.
    """
    import pymysql
    doris_db  = table.doris_db  or _doris_db(pipeline.source_type, table.source_database)
    doris_tbl = table.doris_table or table.collection_name.lower().replace("public.", "")
    full_name = f"{doris_db}.{doris_tbl}"

    try:
        db_conn = pymysql.connect(
            host=DORIS_HOST, port=int(DORIS_MYSQL_PORT),
            user=DORIS_USER, password=DORIS_PASSWORD,
            connect_timeout=5,
        )
        cur = db_conn.cursor()

        # Create database
        cur.execute(f"CREATE DATABASE IF NOT EXISTS `{doris_db}`")

        # Introspect source schema
        columns = await _get_source_columns(session, pipeline, conn, table)

        # Build Doris CREATE TABLE
        col_defs = []
        key_cols = []
        for col in columns:
            name = col["name"].lower()
            dtype = _map_to_doris_type(col["type"], pipeline.source_type)
            col_defs.append(f"  `{name}` {dtype} NULL")
            if col.get("key"):
                key_cols.append(f"`{name}`")

        # Metadata columns
        col_defs.extend([
            "  `__op` TINYINT NULL COMMENT 'CDC op: 0=insert,1=update,2=delete'",
            "  `__source_ts` DATETIME NULL COMMENT 'Source event timestamp'",
            "  `__ingested_at` DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT 'When row landed in Doris'",
            "  `__deleted` BOOLEAN DEFAULT FALSE COMMENT 'Soft-delete flag'",
        ])

        if not key_cols:
            # Use all non-metadata columns as key (Duplicate model)
            ddl = (
                f"CREATE TABLE IF NOT EXISTS `{doris_db}`.`{doris_tbl}` (\n"
                + ",\n".join(col_defs) + "\n"
                + ") ENGINE=OLAP\n"
                "DUPLICATE KEY(`__ingested_at`)\n"
                f"COMMENT 'CDC table from {pipeline.source_type}.{table.source_database}.{table.collection_name}'\n"
                "DISTRIBUTED BY HASH(`__ingested_at`) BUCKETS 4\n"
                "PROPERTIES('replication_num'='1','dynamic_partition.enable'='false')"
            )
        else:
            ddl = (
                f"CREATE TABLE IF NOT EXISTS `{doris_db}`.`{doris_tbl}` (\n"
                + ",\n".join(col_defs) + "\n"
                + ") ENGINE=OLAP\n"
                f"UNIQUE KEY({', '.join(key_cols)})\n"
                f"COMMENT 'CDC table from {pipeline.source_type}.{table.source_database}.{table.collection_name}'\n"
                f"DISTRIBUTED BY HASH({key_cols[0]}) BUCKETS 4\n"
                "PROPERTIES('replication_num'='1','enable_unique_key_merge_on_write'='true')"
            )

        cur.execute(ddl)
        db_conn.commit()
        db_conn.close()

        log.info("Ensured Doris table: %s", full_name)
        await _write_log(session, pipeline.id, "apply", "INFO",
                         f"Doris table {full_name} ready (created or already exists)",
                         table_name=doris_tbl)
    except Exception as e:
        log.warning("Could not ensure Doris table %s: %s", full_name, e)
        await _write_log(session, pipeline.id, "apply", "WARN",
                         f"Could not ensure Doris table {full_name}: {e}",
                         table_name=doris_tbl)

    return full_name


async def _get_source_columns(session: AsyncSession, pipeline: Pipeline,
                               conn: Connection, table: PipelineTable) -> list[dict]:
    """Introspect columns from source database."""
    from app.source_check import get_source_check
    checker = get_source_check(conn)
    try:
        raw = await checker.sample_collection(table.source_database, table.collection_name)
        return [{"name": r.get("field_name") or r.get("name", ""),
                 "type": r.get("bson_types") or r.get("type", "VARCHAR"),
                 "key": r.get("key", False)} for r in raw]
    except Exception as e:
        log.warning("Could not introspect columns for %s.%s: %s",
                    table.source_database, table.collection_name, e)
        return [{"name": "id", "type": "BIGINT", "key": True},
                {"name": "data", "type": "TEXT", "key": False}]


def _map_to_doris_type(src_type: str, source_type: str) -> str:
    """Map source column type to Doris type."""
    t = src_type.upper().split("(")[0].strip()
    mapping = {
        # Oracle
        "NUMBER": "DECIMAL(38,10)", "VARCHAR2": "VARCHAR(65533)", "NVARCHAR2": "VARCHAR(65533)",
        "DATE": "DATETIME", "TIMESTAMP": "DATETIME", "CLOB": "TEXT", "BLOB": "TEXT",
        "CHAR": "CHAR(1)", "NCHAR": "CHAR(1)", "FLOAT": "DOUBLE", "BINARY_FLOAT": "FLOAT",
        "BINARY_DOUBLE": "DOUBLE", "RAW": "TEXT", "LONG": "TEXT", "INTEGER": "INT",
        # PostgreSQL
        "INT4": "INT", "INT8": "BIGINT", "INT2": "SMALLINT", "FLOAT4": "FLOAT",
        "FLOAT8": "DOUBLE", "BOOL": "BOOLEAN", "TEXT": "TEXT", "VARCHAR": "VARCHAR(65533)",
        "TIMESTAMP WITHOUT TIME ZONE": "DATETIME", "TIMESTAMP WITH TIME ZONE": "DATETIME",
        "DATE": "DATE", "NUMERIC": "DECIMAL(38,10)", "JSONB": "TEXT", "JSON": "TEXT",
        "UUID": "VARCHAR(36)", "BIGINT": "BIGINT", "INTEGER": "INT", "SMALLINT": "SMALLINT",
        # MongoDB (BSON types)
        "STR": "TEXT", "INT": "INT", "FLOAT": "DOUBLE", "BOOL": "BOOLEAN",
        "DATETIME": "DATETIME", "OBJECTID": "VARCHAR(24)", "LIST": "TEXT", "DICT": "TEXT",
        "NONETYPE": "TEXT",
        # Common
        "BIGINT": "BIGINT", "INT": "INT", "DOUBLE": "DOUBLE", "BOOLEAN": "BOOLEAN",
        "STRING": "TEXT",
    }
    return mapping.get(t, "TEXT")


# ─── CAPTURE SQL generators ───────────────────────────────────────────────────

def build_oracle_capture_sql(pipeline: Pipeline, conn: Connection,
                              tables: list[PipelineTable], s: dict[str, str]) -> str:
    """
    Flink SQL: Oracle CDC source → File sink (JSON, one file per table).
    Uses oracle-cdc connector (Debezium LogMiner under hood).

    GoldenGate equivalent: Extract process reading Oracle redo logs.
    """
    pdb         = conn.database or "XEPDB1"
    parallelism = s.get("parallelism", "2")
    chk_ms      = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    heartbeat   = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size  = s.get("poll_max_batch_size", "2048")
    chunk_size  = int(float(s.get("snapshot_chunk_mb", "64"))) * 1000
    fetch_size  = s.get("snapshot_fetch_size", "1024")
    strategy    = s.get("log_mining_strategy", "online_catalog")

    lines = [
        f"-- StarData CDC CAPTURE: Oracle → Staging",
        f"-- Pipeline: {pipeline.name} (id={pipeline.id})",
        f"-- Tables: {', '.join(t.collection_name for t in tables)}",
        f"-- Generated: {datetime.utcnow().isoformat()}",
        "",
        f"SET 'pipeline.name' = 'cdc-capture-oracle-{pipeline.id}';",
        f"SET 'parallelism.default' = '{parallelism}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'restart-strategy' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.max-backoff' = '600000ms';",
        "",
    ]

    for t in tables:
        schema   = t.source_database.upper()
        tbl_name = t.collection_name.upper()
        src_id   = f"src_{schema}_{tbl_name}".lower()
        sink_id  = f"sink_stage_{schema}_{tbl_name}".lower()
        stage_path = _staging_path("oracle", t.source_database, t.collection_name)

        lines += [
            f"-- ═══ {schema}.{tbl_name} ═══════════════════",
            f"CREATE TABLE `{src_id}` (",
            f"  `__db`     STRING METADATA FROM 'database_name' VIRTUAL,",
            f"  `__schema` STRING METADATA FROM 'schema_name'   VIRTUAL,",
            f"  `__table`  STRING METADATA FROM 'table_name'    VIRTUAL,",
            f"  `__op`     STRING METADATA FROM 'op-type'       VIRTUAL,",
            f"  `__ts`     TIMESTAMP(3) METADATA FROM 'op-ts'   VIRTUAL,",
            f"  `__scn`    BIGINT METADATA FROM 'op-scn'        VIRTUAL,",
            f"  `__data`   STRING",
            f") WITH (",
            f"  'connector'                            = 'oracle-cdc',",
            f"  'hostname'                             = '{conn.host}',",
            f"  'port'                                 = '{conn.port}',",
            f"  'username'                             = '{conn.username}',",
            f"  'password'                             = '{conn.password}',",
            f"  'database-name'                        = 'XE',",
            f"  'schema-name'                          = '{schema}',",
            f"  'table-name'                           = '{tbl_name}',",
            f"  'debezium.database.pdb.name'           = '{pdb}',",
            f"  'debezium.log.mining.strategy'         = '{strategy}',",
            f"  'debezium.heartbeat.interval.ms'       = '{heartbeat}',",
            f"  'debezium.max.batch.size'              = '{batch_size}',",
            f"  'scan.incremental.snapshot.enabled'    = 'true',",
            f"  'scan.incremental.snapshot.chunk.size' = '{chunk_size}',",
            f"  'scan.snapshot.fetch.size'             = '{fetch_size}',",
            f"  'scan.startup.mode'                    = 'initial',",
            f"  'scan.parallelism'                     = '{parallelism}'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__db`     STRING,",
            f"  `__schema` STRING,",
            f"  `__table`  STRING,",
            f"  `__op`     STRING,",
            f"  `__ts`     TIMESTAMP(3),",
            f"  `__scn`    BIGINT,",
            f"  `__data`   STRING",
            f") WITH (",
            f"  'connector'       = 'filesystem',",
            f"  'path'            = 'file://{stage_path}',",
            f"  'format'          = 'json',",
            f"  'sink.rolling-policy.file-size'     = '128MB',",
            f"  'sink.rolling-policy.rollover-interval' = '60s',",
            f"  'sink.rolling-policy.check-interval'    = '10s'",
            f");",
            "",
            f"INSERT INTO `{sink_id}` SELECT `__db`,`__schema`,`__table`,`__op`,`__ts`,`__scn`,`__data` FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


def build_postgres_capture_sql(pipeline: Pipeline, conn: Connection,
                                tables: list[PipelineTable], s: dict[str, str]) -> str:
    """
    Flink SQL: PostgreSQL CDC source → File sink.
    Uses postgres-cdc connector (Debezium WAL / pgoutput).

    GoldenGate equivalent: Extract process reading PostgreSQL WAL.
    """
    parallelism = s.get("parallelism", "2")
    chk_ms      = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    heartbeat   = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size  = s.get("poll_max_batch_size", "2048")
    fetch_size  = s.get("snapshot_fetch_size", "1024")

    lines = [
        f"-- StarData CDC CAPTURE: PostgreSQL → Staging",
        f"-- Pipeline: {pipeline.name} (id={pipeline.id})",
        f"-- Generated: {datetime.utcnow().isoformat()}",
        "",
        f"SET 'pipeline.name' = 'cdc-capture-postgresql-{pipeline.id}';",
        f"SET 'parallelism.default' = '{parallelism}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'restart-strategy' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.max-backoff' = '600000ms';",
        "",
    ]

    for t in tables:
        raw_name = t.collection_name  # e.g. "public.customers"
        schema, tbl_name = (raw_name.split(".", 1) if "." in raw_name else ("public", raw_name))
        src_id  = f"src_pg_{schema}_{tbl_name}".lower()
        sink_id = f"sink_stage_pg_{schema}_{tbl_name}".lower()
        slot    = f"stardata_{pipeline.name.lower().replace('-','_')}_{schema}_{tbl_name}"[:63]
        stage_path = _staging_path("postgresql", t.source_database, t.collection_name.replace(".", "_"))

        lines += [
            f"-- ═══ {schema}.{tbl_name} ═══════════════════",
            f"CREATE TABLE `{src_id}` (",
            f"  `__db`    STRING METADATA FROM 'database_name' VIRTUAL,",
            f"  `__schema`STRING METADATA FROM 'schema_name'   VIRTUAL,",
            f"  `__table` STRING METADATA FROM 'table_name'    VIRTUAL,",
            f"  `__op`    STRING METADATA FROM 'op-type'       VIRTUAL,",
            f"  `__ts`    TIMESTAMP(3) METADATA FROM 'op-ts'   VIRTUAL,",
            f"  `__lsn`   BIGINT METADATA FROM 'op-lsn'        VIRTUAL,",
            f"  `__data`  STRING",
            f") WITH (",
            f"  'connector'          = 'postgres-cdc',",
            f"  'hostname'           = '{conn.host}',",
            f"  'port'               = '{conn.port}',",
            f"  'username'           = '{conn.username}',",
            f"  'password'           = '{conn.password}',",
            f"  'database-name'      = '{conn.database or t.source_database}',",
            f"  'schema-name'        = '{schema}',",
            f"  'table-name'         = '{tbl_name}',",
            f"  'slot.name'          = '{slot}',",
            f"  'debezium.heartbeat.interval' = '{heartbeat}',",
            f"  'debezium.max.batch.size'     = '{batch_size}',",
            f"  'scan.snapshot.fetch.size'    = '{fetch_size}',",
            f"  'scan.startup.mode'           = 'initial',",
            f"  'scan.parallelism'            = '{parallelism}'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__db`    STRING,",
            f"  `__schema`STRING,",
            f"  `__table` STRING,",
            f"  `__op`    STRING,",
            f"  `__ts`    TIMESTAMP(3),",
            f"  `__lsn`   BIGINT,",
            f"  `__data`  STRING",
            f") WITH (",
            f"  'connector'       = 'filesystem',",
            f"  'path'            = 'file://{stage_path}',",
            f"  'format'          = 'json',",
            f"  'sink.rolling-policy.file-size'          = '128MB',",
            f"  'sink.rolling-policy.rollover-interval'  = '60s',",
            f"  'sink.rolling-policy.check-interval'     = '10s'",
            f");",
            "",
            f"INSERT INTO `{sink_id}` SELECT `__db`,`__schema`,`__table`,`__op`,`__ts`,`__lsn`,`__data` FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


def build_mongodb_capture_sql(pipeline: Pipeline, conn: Connection,
                               tables: list[PipelineTable], s: dict[str, str]) -> str:
    """
    Flink SQL: MongoDB CDC source → File sink.
    Uses mongodb-cdc connector reading the MongoDB oplog / change streams.

    GoldenGate equivalent: Extract process reading MongoDB oplog.
    """
    parallelism  = s.get("parallelism", "2")
    chk_ms       = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size   = s.get("poll_max_batch_size", "2048")
    chunk_mb     = s.get("snapshot_chunk_mb", "64")
    fetch_size   = s.get("snapshot_fetch_size", "1024")

    lines = [
        f"-- StarData CDC CAPTURE: MongoDB → Staging",
        f"-- Pipeline: {pipeline.name} (id={pipeline.id})",
        f"-- Generated: {datetime.utcnow().isoformat()}",
        "",
        f"SET 'pipeline.name' = 'cdc-capture-mongodb-{pipeline.id}';",
        f"SET 'parallelism.default' = '{parallelism}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'restart-strategy' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.max-backoff' = '600000ms';",
        "",
    ]

    for t in tables:
        db  = t.source_database
        col = t.collection_name
        src_id  = f"src_mongo_{db}_{col}".lower()
        sink_id = f"sink_stage_mongo_{db}_{col}".lower()
        stage_path = _staging_path("mongodb", db, col)

        lines += [
            f"-- ═══ {db}.{col} ═══════════════════",
            f"CREATE TABLE `{src_id}` (",
            f"  `_id`     STRING,",
            f"  `__op`    STRING METADATA FROM 'op-type'  VIRTUAL,",
            f"  `__ts`    TIMESTAMP(3) METADATA FROM 'op-ts' VIRTUAL,",
            f"  `__data`  STRING",
            f") WITH (",
            f"  'connector'    = 'mongodb-cdc',",
            f"  'hosts'        = '{conn.host}:{conn.port}',",
            f"  'username'     = '{conn.username}',",
            f"  'password'     = '{conn.password}',",
            f"  'database'     = '{db}',",
            f"  'collection'   = '{col}',",
            f"  'poll.max.batch.size' = '{batch_size}',",
            f"  'poll.await.time.ms'  = '{heartbeat_ms}',",
            f"  'scan.incremental.snapshot.enabled'              = 'true',",
            f"  'scan.incremental.snapshot.chunk.size.mb'        = '{chunk_mb}',",
            f"  'scan.snapshot.fetch.size'                       = '{fetch_size}',",
            f"  'scan.full-changelog'                            = 'true',",
            f"  'scan.startup.mode'                              = 'initial',",
            f"  'scan.parallelism'                               = '{parallelism}'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `_id`    STRING,",
            f"  `__op`   STRING,",
            f"  `__ts`   TIMESTAMP(3),",
            f"  `__data` STRING",
            f") WITH (",
            f"  'connector'       = 'filesystem',",
            f"  'path'            = 'file://{stage_path}',",
            f"  'format'          = 'json',",
            f"  'sink.rolling-policy.file-size'          = '128MB',",
            f"  'sink.rolling-policy.rollover-interval'  = '60s',",
            f"  'sink.rolling-policy.check-interval'     = '10s'",
            f");",
            "",
            f"INSERT INTO `{sink_id}` SELECT `_id`,`__op`,`__ts`,`__data` FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ─── APPLY SQL generators ────────────────────────────────────────────────────

def build_apply_sql(pipeline: Pipeline, tables: list[PipelineTable],
                    s: dict[str, str]) -> str:
    """
    Flink SQL: Staging file source → Doris StreamLoad sink.
    One INSERT per table.

    GoldenGate equivalent: Replicat process applying trail files to target.
    """
    source_type = pipeline.source_type.lower()
    flush_ms    = s.get("sink_flush_interval_ms", "5000")
    max_retries = s.get("sink_max_retries", "3")
    parallelism = s.get("parallelism", "2")
    chk_ms      = int(float(s.get("checkpoint_interval_s", "30"))) * 1000

    lines = [
        f"-- StarData CDC APPLY: Staging → Doris",
        f"-- Pipeline: {pipeline.name} (id={pipeline.id})",
        f"-- Source type: {source_type}",
        f"-- Generated: {datetime.utcnow().isoformat()}",
        "",
        f"SET 'pipeline.name' = 'cdc-apply-{source_type}-{pipeline.id}';",
        f"SET 'parallelism.default' = '{parallelism}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'restart-strategy' = 'exponential-delay';",
        "",
    ]

    for t in tables:
        doris_db  = t.doris_db  or _doris_db(source_type, t.source_database)
        doris_tbl = t.doris_table or t.collection_name.lower().replace("public.", "").replace(".", "_")

        # Determine stage path and schema
        if source_type == "oracle":
            stage_path = _staging_path("oracle", t.source_database, t.collection_name)
            src_id     = f"src_stage_oracle_{t.source_database}_{t.collection_name}".lower()
            src_ddl = [
                f"  `__db`     STRING,",
                f"  `__schema` STRING,",
                f"  `__table`  STRING,",
                f"  `__op`     STRING,",
                f"  `__ts`     TIMESTAMP(3),",
                f"  `__scn`    BIGINT,",
                f"  `__data`   STRING",
            ]
        elif source_type == "postgresql":
            stage_path = _staging_path("postgresql", t.source_database, t.collection_name.replace(".", "_"))
            src_id     = f"src_stage_pg_{t.source_database}_{t.collection_name}".lower().replace(".", "_")
            src_ddl = [
                f"  `__db`     STRING,",
                f"  `__schema` STRING,",
                f"  `__table`  STRING,",
                f"  `__op`     STRING,",
                f"  `__ts`     TIMESTAMP(3),",
                f"  `__lsn`    BIGINT,",
                f"  `__data`   STRING",
            ]
        else:  # mongodb
            stage_path = _staging_path("mongodb", t.source_database, t.collection_name)
            src_id     = f"src_stage_mongo_{t.source_database}_{t.collection_name}".lower()
            src_ddl = [
                f"  `_id`    STRING,",
                f"  `__op`   STRING,",
                f"  `__ts`   TIMESTAMP(3),",
                f"  `__data` STRING",
            ]

        sink_id = f"sink_doris_{doris_db}_{doris_tbl}".lower()

        lines += [
            f"-- ═══ {t.source_database}.{t.collection_name} → {doris_db}.{doris_tbl} ═══",
            f"CREATE TABLE `{src_id}` (",
        ] + src_ddl + [
            f") WITH (",
            f"  'connector'   = 'filesystem',",
            f"  'path'        = 'file://{stage_path}',",
            f"  'format'      = 'json'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__op`         TINYINT,",
            f"  `__source_ts`  TIMESTAMP(3),",
            f"  `__data`       STRING",
            f") WITH (",
            f"  'connector'                         = 'doris',",
            f"  'fenodes'                           = '{DORIS_HOST}:{DORIS_HTTP_PORT}',",
            f"  'table.identifier'                  = '{doris_db}.{doris_tbl}',",
            f"  'username'                          = '{DORIS_USER}',",
            f"  'password'                          = '{DORIS_PASSWORD}',",
            f"  'sink.properties.format'            = 'json',",
            f"  'sink.properties.read_json_by_line' = 'true',",
            f"  'sink.enable-delete'                = 'true',",
            f"  'sink.buffer-flush.interval'        = '{flush_ms}ms',",
            f"  'sink.max-retries'                  = '{max_retries}'",
            f");",
            "",
        ]

        # Build INSERT mapping __data→Doris (store raw JSON for now, DDL auto-extracts)
        if source_type in ("oracle", "postgresql"):
            lines.append(
                f"INSERT INTO `{sink_id}` "
                f"SELECT CASE __op WHEN 'INSERT' THEN 0 WHEN 'UPDATE' THEN 1 WHEN 'DELETE' THEN 2 ELSE 0 END, "
                f"`__ts`, `__data` FROM `{src_id}`;"
            )
        else:
            lines.append(
                f"INSERT INTO `{sink_id}` "
                f"SELECT CASE __op WHEN 'INSERT' THEN 0 WHEN 'UPDATE' THEN 1 WHEN 'DELETE' THEN 2 ELSE 0 END, "
                f"`__ts`, `__data` FROM `{src_id}`;"
            )
        lines.append("")

    return "\n".join(lines)


# ─── Main process submission API ─────────────────────────────────────────────

async def start_capture_process(session: AsyncSession, pipeline: Pipeline,
                                 conn: Connection, tables: list[PipelineTable]) -> str:
    """
    Submit the CAPTURE Flink job for a pipeline.
    Returns the Flink job ID.
    """
    s = await _get_settings(session, pipeline.id)
    stype = pipeline.source_type.lower()

    if stype == "oracle":
        sql = build_oracle_capture_sql(pipeline, conn, tables, s)
    elif stype == "postgresql":
        sql = build_postgres_capture_sql(pipeline, conn, tables, s)
    else:
        sql = build_mongodb_capture_sql(pipeline, conn, tables, s)

    await _write_log(session, pipeline.id, "capture", "INFO",
                     f"Submitting CAPTURE job for {stype} source '{pipeline.name}' "
                     f"({len(tables)} tables) → staging:{STAGING_BASE}/{stype}")
    await session.commit()

    job_id = await _submit_sql_via_sqlclient(sql, f"capture-{stype}-{pipeline.id}")

    await _write_log(session, pipeline.id, "capture", "INFO",
                     f"CAPTURE job submitted: {job_id}",
                     flink_job_id=job_id)
    return job_id


async def start_apply_process(session: AsyncSession, pipeline: Pipeline,
                               tables: list[PipelineTable]) -> str:
    """
    Submit the APPLY Flink job for a pipeline (reads staging → writes Doris).
    Returns the Flink job ID.
    """
    s = await _get_settings(session, pipeline.id)
    sql = build_apply_sql(pipeline, tables, s)

    await _write_log(session, pipeline.id, "apply", "INFO",
                     f"Submitting APPLY job for {pipeline.source_type} source '{pipeline.name}' "
                     f"({len(tables)} tables) staging:{STAGING_BASE}/{pipeline.source_type.lower()} → Doris")
    await session.commit()

    job_id = await _submit_sql_via_sqlclient(sql, f"apply-{pipeline.source_type.lower()}-{pipeline.id}")

    await _write_log(session, pipeline.id, "apply", "INFO",
                     f"APPLY job submitted: {job_id}",
                     flink_job_id=job_id)
    return job_id
