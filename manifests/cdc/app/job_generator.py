"""
CDC API — Flink job generator.

Translates a Pipeline row + its PipelineTable rows + PipelineSettings into
a Flink SQL job submitted via the Flink REST API (session cluster).

Architecture mirrors GoldenGate / Debezium / Fivetran:
  CAPTURE  — Flink CDC source connector reads Oracle redo/archive logs
             (OracleDB via Debezium LogMiner), PostgreSQL WAL, or MongoDB oplog.
  ROUTING  — Flink operators fan-out each change event to the target table.
  APPLY    — Doris StreamLoad sink (Flink Doris Connector) writes to Doris.

The generator:
  1. Reads all PipelineSettings (source overrides > workspace defaults).
  2. Maps them to Flink/Debezium connector properties.
  3. Builds a CREATE TABLE … WITH (…) DDL for the source (CDC connector).
  4. Builds a CREATE TABLE … WITH (…) DDL for each target table (Doris sink).
  5. Submits the whole job as a SQL script via POST /v1/sessions/{sid}/statements
     on the Flink REST session-cluster endpoint.

For Oracle, the Debezium LogMiner parameters are configured according to
the screenshot settings the user provided:
  debezium.log.mining.strategy    = online_catalog | redo_log_catalog
  debezium.database.pdb.name      = <pdb>
  debezium.heartbeat.interval.ms  = <heartbeat_s * 1000>
  debezium.max.batch.size         = <poll_max_batch_size>
  scan.incremental.snapshot.chunk.size = <snapshot_chunk_mb (rows for oracle)>
"""
from __future__ import annotations

import json
import logging
import os
from typing import Optional

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Connection, Pipeline, PipelineLog, PipelineSetting, PipelineTable, Setting

log = logging.getLogger(__name__)

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
DORIS_HOST = os.getenv("CDC_DORIS_HOST", "stardata-fe.prod.svc.cluster.local")
DORIS_PORT = os.getenv("CDC_DORIS_PORT", "8030")        # Stream Load HTTP port
DORIS_MYSQL_PORT = os.getenv("CDC_DORIS_MYSQL_PORT", "9030")
DORIS_USER = os.getenv("CDC_DORIS_USER", "root")
DORIS_PASSWORD = os.getenv("CDC_DORIS_PASSWORD", "")
KAFKA_BOOTSTRAP = os.getenv("CDC_KAFKA_BOOTSTRAP", "strimzi-kafka-kafka-bootstrap.prod.svc.cluster.local:9092")

# ─── Default setting values (mirrors SETTING_REGISTRY in settings.py) ────────
_DEFAULTS: dict[str, str] = {
    "parallelism":             "4",
    "snapshot_chunk_mb":       "64",
    "snapshot_fetch_size":     "1024",
    "poll_max_batch_size":     "2048",
    "heartbeat_s":             "30",
    "read_from":               "secondary_preferred",
    "full_changelog":          "true",
    "checkpoint_interval_s":   "60",
    "restart_strategy":        "exponential-delay",
    "max_restart_backoff_s":   "300",
    "sink_flush_interval_ms":  "10000",
    "sink_flush_max_rows":     "50000",
    "sink_max_retries":        "3",
    "log_mining_strategy":     "online_catalog",
}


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
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(f"{FLINK_REST}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _flink_get(path: str, timeout: int = 30) -> dict:
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


# ─────────────────────────────────────────────────────────────────────────────
# Source DDL builders
# ─────────────────────────────────────────────────────────────────────────────

def _oracle_source_ddl(
    table: PipelineTable,
    conn: Connection,
    s: dict[str, str],
) -> str:
    """
    BUILD: Flink SQL CREATE TABLE for one Oracle table using the
    oracle-cdc connector (Debezium LogMiner under the hood).

    Parameters map from the settings screen:
      • parallelism            → scan.parallelism
      • snapshot_chunk_mb      → scan.incremental.snapshot.chunk.size (rows for oracle)
      • snapshot_fetch_size    → scan.snapshot.fetch.size
      • poll_max_batch_size    → debezium.max.batch.size
      • heartbeat_s            → debezium.heartbeat.interval.ms
      • full_changelog         → supplemental logging ALL (prereq) + scan.full-changelog
      • log_mining_strategy    → debezium.log.mining.strategy
    """
    pdb         = conn.database or "XEPDB1"
    schema      = table.source_database.upper()
    tbl_name    = table.collection_name.upper()
    flink_tbl   = f"`src_{schema}_{tbl_name}`"

    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    chunk_rows   = int(float(s.get("snapshot_chunk_mb", "64"))) * 1000  # rows ≈ MB * 1000
    fetch_size   = s.get("snapshot_fetch_size", "1024")
    batch_size   = s.get("poll_max_batch_size", "2048")
    strategy     = s.get("log_mining_strategy", "online_catalog")
    parallelism  = s.get("parallelism", "4")

    return f"""
CREATE TABLE {flink_tbl} (
  _metadata_op    STRING METADATA FROM 'op-type',
  _metadata_ts    TIMESTAMP(3) METADATA FROM 'op-ts',
  _metadata_scn   BIGINT METADATA FROM 'op-scn' VIRTUAL
  -- columns are discovered at runtime via catalog
) WITH (
  'connector'                           = 'oracle-cdc',
  'hostname'                            = '{conn.host}',
  'port'                                = '{conn.port}',
  'username'                            = '{conn.username}',
  'password'                            = '{conn.password}',
  'database-name'                       = 'XE',
  'schema-name'                         = '{schema}',
  'table-name'                          = '{tbl_name}',
  'debezium.database.pdb.name'          = '{pdb}',
  'debezium.log.mining.strategy'        = '{strategy}',
  'debezium.heartbeat.interval.ms'      = '{heartbeat_ms}',
  'debezium.max.batch.size'             = '{batch_size}',
  'scan.incremental.snapshot.enabled'   = 'true',
  'scan.incremental.snapshot.chunk.size'= '{chunk_rows}',
  'scan.snapshot.fetch.size'            = '{fetch_size}',
  'scan.startup.mode'                   = 'initial',
  'scan.parallelism'                    = '{parallelism}'
)
""".strip()


def _postgres_source_ddl(
    table: PipelineTable,
    conn: Connection,
    s: dict[str, str],
) -> str:
    """Flink SQL CREATE TABLE for one PostgreSQL table using postgres-cdc."""
    schema_tbl  = table.collection_name   # already "schema.table"
    schema, tbl = (schema_tbl.split(".", 1) if "." in schema_tbl else ("public", schema_tbl))
    flink_tbl   = f"`src_{schema}_{tbl}`"
    slot_name   = f"stardata_{conn.name.lower().replace('-','_').replace(' ','_')}_{schema}_{tbl}"[:63]

    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size   = s.get("poll_max_batch_size", "2048")
    fetch_size   = s.get("snapshot_fetch_size", "1024")
    parallelism  = s.get("parallelism", "4")

    return f"""
CREATE TABLE {flink_tbl} WITH (
  'connector'                           = 'postgres-cdc',
  'hostname'                            = '{conn.host}',
  'port'                                = '{conn.port}',
  'username'                            = '{conn.username}',
  'password'                            = '{conn.password}',
  'database-name'                       = '{conn.database or table.source_database}',
  'schema-name'                         = '{schema}',
  'table-name'                          = '{tbl}',
  'slot.name'                           = '{slot_name}',
  'debezium.heartbeat.interval'         = '{heartbeat_ms}',
  'debezium.max.batch.size'             = '{batch_size}',
  'scan.snapshot.fetch.size'            = '{fetch_size}',
  'scan.startup.mode'                   = 'initial',
  'scan.parallelism'                    = '{parallelism}'
)
""".strip()


def _mongodb_source_ddl(
    table: PipelineTable,
    conn: Connection,
    s: dict[str, str],
) -> str:
    """Flink SQL CREATE TABLE for one MongoDB collection using mongodb-cdc."""
    db  = table.source_database
    col = table.collection_name
    flink_tbl = f"`src_{db}_{col}`"
    batch_size = s.get("poll_max_batch_size", "2048")
    fetch_size = s.get("snapshot_fetch_size", "1024")
    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    parallelism  = s.get("parallelism", "4")
    full_cl = "true" if s.get("full_changelog", "true").lower() == "true" else "false"

    uri = f"mongodb://{conn.username}:{conn.password}@{conn.host}:{conn.port}/"

    return f"""
CREATE TABLE {flink_tbl} (
  _id STRING,
  document STRING,
  _op_type STRING METADATA FROM 'op-type',
  _op_ts   TIMESTAMP(3) METADATA FROM 'op-ts'
) WITH (
  'connector'                       = 'mongodb-cdc',
  'hosts'                           = '{conn.host}:{conn.port}',
  'username'                        = '{conn.username}',
  'password'                        = '{conn.password}',
  'database'                        = '{db}',
  'collection'                      = '{col}',
  'poll.max.batch.size'             = '{batch_size}',
  'poll.await.time.ms'              = '{heartbeat_ms}',
  'scan.incremental.snapshot.enabled' = 'true',
  'scan.incremental.snapshot.chunk.size.mb' = '{s.get("snapshot_chunk_mb", "64")}',
  'scan.snapshot.fetch.size'        = '{fetch_size}',
  'scan.full-changelog'             = '{full_cl}',
  'scan.startup.mode'               = 'initial',
  'scan.parallelism'                = '{parallelism}'
)
""".strip()


def _doris_sink_ddl(
    table: PipelineTable,
    s: dict[str, str],
) -> str:
    """Flink SQL CREATE TABLE for the Doris sink (stream load)."""
    doris_db  = table.doris_db or f"ods_{table.source_database}"
    doris_tbl = table.doris_table or table.collection_name
    flink_tbl = f"`sink_{doris_db}_{doris_tbl}`"

    flush_ms   = s.get("sink_flush_interval_ms", "10000")
    flush_rows = s.get("sink_flush_max_rows", "50000")
    retries    = s.get("sink_max_retries", "3")

    return f"""
CREATE TABLE {flink_tbl} (
  `__op` TINYINT,
  `__event_ts` TIMESTAMP(3)
  -- remaining columns are set dynamically by Doris connector schema evolution
) WITH (
  'connector'                        = 'doris',
  'fenodes'                          = '{DORIS_HOST}:{DORIS_PORT}',
  'table.identifier'                 = '{doris_db}.{doris_tbl}',
  'username'                         = '{DORIS_USER}',
  'password'                         = '{DORIS_PASSWORD}',
  'sink.properties.format'           = 'json',
  'sink.properties.read_json_by_line' = 'true',
  'sink.enable-delete'               = 'true',
  'sink.buffer-flush.interval'       = '{flush_ms}ms',
  'sink.buffer-flush.max-rows'       = '{flush_rows}',
  'sink.max-retries'                 = '{retries}'
)
""".strip()


# ─────────────────────────────────────────────────────────────────────────────
# Full SQL script builder
# ─────────────────────────────────────────────────────────────────────────────

def build_job_sql(
    pipeline: Pipeline,
    conn: Connection,
    tables: list[PipelineTable],
    s: dict[str, str],
) -> str:
    """
    Build the complete Flink SQL script that:
      1. Creates all source CDC tables (CAPTURE phase).
      2. Creates all Doris sink tables   (APPLY phase).
      3. Inserts from each source into its sink (ROUTING phase).

    Returns the full SQL string ready for submission.
    """
    source_type = pipeline.source_type.lower()
    chk_ms = int(float(s.get("checkpoint_interval_s", "60"))) * 1000
    restart_backoff_ms = int(float(s.get("max_restart_backoff_s", "300"))) * 1000
    sql_parts: list[str] = [
        f"-- StarData CDC job: {pipeline.name}  (pipeline_id={pipeline.id})",
        f"-- Source: {source_type}  Target: Doris",
        "-- Generated at runtime — do not edit manually",
        "",
        "SET 'execution.runtime-mode' = 'STREAMING';",
        f"SET 'parallelism.default' = '{s.get('parallelism', '4')}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        f"SET 'restart-strategy' = '{s.get('restart_strategy', 'exponential-delay')}';",
        f"SET 'restart-strategy.exponential-delay.max-backoff' = '{restart_backoff_ms}ms';",
        "",
        "-- ═══ CAPTURE: source CDC tables ════════════════════════════════",
    ]

    for t in tables:
        if source_type == "oracle":
            sql_parts.append(_oracle_source_ddl(t, conn, s))
        elif source_type == "postgresql":
            sql_parts.append(_postgres_source_ddl(t, conn, s))
        else:
            sql_parts.append(_mongodb_source_ddl(t, conn, s))
        sql_parts.append("")

    sql_parts.append("-- ═══ APPLY: Doris sink tables ═══════════════════════════════")
    for t in tables:
        sql_parts.append(_doris_sink_ddl(t, s))
        sql_parts.append("")

    sql_parts.append("-- ═══ ROUTING: INSERT source → sink ═══════════════════════════")
    for t in tables:
        source_type_lower = source_type
        db  = t.source_database
        col = t.collection_name
        doris_db  = t.doris_db or f"ods_{db}"
        doris_tbl = t.doris_table or col

        if source_type_lower == "oracle":
            schema = db.upper()
            tbl    = col.upper()
            src_name = f"`src_{schema}_{tbl}`"
        elif source_type_lower == "postgresql":
            schema, tbl = (col.split(".", 1) if "." in col else ("public", col))
            src_name = f"`src_{schema}_{tbl}`"
        else:
            src_name = f"`src_{db}_{col}`"

        sink_name = f"`sink_{doris_db}_{doris_tbl}`"
        sql_parts.append(f"INSERT INTO {sink_name} SELECT * FROM {src_name};")
        sql_parts.append("")

    return "\n".join(sql_parts)


# ─────────────────────────────────────────────────────────────────────────────
# Flink job submission
# ─────────────────────────────────────────────────────────────────────────────

async def submit_flink_sql_job(
    session: AsyncSession,
    pipeline: Pipeline,
    conn: Connection,
    tables: list[PipelineTable],
    savepoint_path: Optional[str] = None,
) -> str:
    """
    Submit the CDC Flink SQL job via the Flink session cluster REST API.

    Uses the Flink SQL Gateway (/v1/sessions) if available, otherwise
    falls back to the SQL client endpoint (/jars).

    Returns the Flink job ID string.
    Raises on failure.
    """
    s = await _get_settings(session, pipeline.id)
    sql = build_job_sql(pipeline, conn, tables, s)

    # Write a log entry showing the generated SQL (capture phase init)
    await _write_log(session, pipeline.id, "capture", "INFO",
                     f"Generated Flink CDC SQL for {pipeline.source_type} source '{pipeline.name}' "
                     f"({len(tables)} table(s)). Submitting to Flink cluster.")

    # Try the SQL Gateway first (available on Flink 1.16+)
    job_id: Optional[str] = None
    try:
        # 1. Open a SQL Gateway session
        gw_resp = await _flink_post(
            "/v1/sessions",
            {
                "properties": {
                    "execution.runtime-mode": "STREAMING",
                    "parallelism.default": s.get("parallelism", "4"),
                }
            },
        )
        session_handle = gw_resp.get("sessionHandle")
        if not session_handle:
            raise ValueError(f"No sessionHandle in response: {gw_resp}")

        # 2. Submit each SQL statement
        for stmt in [st.strip() for st in sql.split(";") if st.strip() and not st.strip().startswith("--")]:
            await _flink_post(
                f"/v1/sessions/{session_handle}/statements",
                {"statement": stmt + ";"},
            )

        # 3. Poll for running job
        ops_resp = await _flink_get(f"/v1/sessions/{session_handle}/operations")
        for op in ops_resp.get("operations", []):
            if op.get("status", {}).get("statusCode") == "RUNNING":
                job_id = op.get("resultSet", {}).get("jobID")
                if job_id:
                    break

        # Fallback: check /jobs for a new RUNNING job
        if not job_id:
            jobs_resp = await _flink_get("/jobs")
            for j in jobs_resp.get("jobs", []):
                if j.get("status") == "RUNNING":
                    job_id = j.get("id")

        if job_id:
            await _write_log(session, pipeline.id, "routing", "INFO",
                             f"Flink job submitted via SQL Gateway. job_id={job_id}")
            return job_id

    except Exception as e:
        log.warning("SQL Gateway submission failed for pipeline %d: %s — trying JAR fallback", pipeline.id, e)
        await _write_log(session, pipeline.id, "capture", "WARN",
                         f"SQL Gateway failed: {e}. Trying JAR-based submission.")

    # Fallback: JAR-based submission (pre-uploaded runner jar)
    try:
        # List jars
        jars_resp = await _flink_get("/jars")
        jars = jars_resp.get("files", [])
        runner_jar = next(
            (j for j in jars if "stardata-cdc-runner" in j.get("name", "") or
             "flink-cdc" in j.get("name", "")),
            None,
        )
        if not runner_jar:
            raise ValueError("No CDC runner JAR found in Flink cluster. Upload stardata-cdc-runner.jar first.")

        jar_id = runner_jar["id"]

        # Encode SQL as programArgs
        import base64
        encoded_sql = base64.b64encode(sql.encode()).decode()
        run_body: dict = {
            "programArgs": f"--sql-b64 {encoded_sql} --pipeline-id {pipeline.id}",
            "parallelism": int(s.get("parallelism", "4")),
        }
        if savepoint_path:
            run_body["savepointPath"] = savepoint_path
            run_body["allowNonRestoredState"] = True

        run_resp = await _flink_post(f"/jars/{jar_id}/run", run_body)
        job_id = run_resp.get("jobid")

        if not job_id:
            raise ValueError(f"No jobid in JAR run response: {run_resp}")

        await _write_log(session, pipeline.id, "routing", "INFO",
                         f"Flink job submitted via JAR runner. job_id={job_id}")
        return job_id

    except Exception as e:
        await _write_log(session, pipeline.id, "capture", "ERROR",
                         f"All Flink submission methods failed: {e}")
        raise


async def _write_log(
    session: AsyncSession,
    pipeline_id: int,
    phase: str,
    level: str,
    message: str,
    **kwargs,
) -> None:
    """Write a PipelineLog row (fire-and-forget style — errors are swallowed)."""
    try:
        session.add(PipelineLog(
            pipeline_id=pipeline_id,
            phase=phase,
            level=level,
            message=message,
            **kwargs,
        ))
        # We don't commit here — caller commits after all changes
    except Exception as e:
        log.warning("Could not write pipeline log: %s", e)
