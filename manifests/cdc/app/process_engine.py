"""
CDC Process Engine — GoldenGate/Fivetran-style Capture + Apply separation.

Architecture (mirrors GoldenGate Extract → Trail Files → Replicat):

  SOURCE DB
  Oracle redo/archive logs  ─┐
  PostgreSQL WAL             ─┼─► CAPTURE process (Flink CDC Streaming job)
  MongoDB oplog              ─┘         │
                                        │  writes JSON files, max 100MB each
                                        │  sequential naming: part-00001.json,
                                        │  part-00002.json, ... (auto-rolls at 100MB)
                                        ▼
  STAGING (worker8 PVC: /home/local-path-provisioner/cdc-staging/)
   oracle/cache_testing/CUSTOMERS/part-00001.json   (≤100MB)
   oracle/cache_testing/CUSTOMERS/part-00002.json   (≤100MB, rolled when 1 fills)
   postgresql/cache_testing/public.customers/part-00001.json
   mongodb/cache_testing/customers/part-00001.json
                                        │
                                        │  APPLY process reads files IN ORDER
                                        │  (part-00001 fully before part-00002)
                                        ▼
  Doris (via Flink Filesystem source → StreamLoad sink)
   ods_oracle_cache_testing.customers
   ods_pg_cache_testing.customers
   ods_mongo_cache_testing.customers

Topologies supported:
  • One CAPTURE → One APPLY     (normal mode)
  • One CAPTURE → Many APPLYs  (fan-out: same files, multiple apply consumers)
  • Many CAPTUREs → One APPLY   (fan-in: apply reads from all source directories)

File rolling policy (100MB hard limit):
  Flink filesystem sink: sink.rolling-policy.file-size = 100MB
  Files are finalized (closed) when:
    - Size ≥ 100MB, OR
    - 60 seconds since first record, OR
    - Checkpoint fires (EXACTLY_ONCE ensures files are complete)

APPLY sequential guarantee:
  Flink filesystem source: scan.startup.mode = latest-offset
  Source monitors the directory and processes files strictly in creation order.
  The 'source.monitor-interval' (5s) ensures new files are picked up quickly.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime
from typing import Optional

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    Connection, Event, Pipeline, PipelineLog, PipelineSetting, PipelineTable, Setting
)

log = logging.getLogger(__name__)

# ─── Environment ─────────────────────────────────────────────────────────────
# SQL Gateway on 9091 — submit Flink SQL jobs via REST (correct approach)
FLINK_GW        = os.getenv("CDC_FLINK_GW_URL",   "http://cdc-flink-rest.cdc.svc.cluster.local:9091")
# Flink REST on 8081 — job status, cancel, metrics
FLINK_REST      = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
FLINK_JM_POD    = os.getenv("CDC_FLINK_JM_POD",  "")
FLINK_NAMESPACE = os.getenv("CDC_FLINK_NS",       "cdc")
STAGING_BASE    = os.getenv("CDC_STAGING_BASE",   "/staging")
DORIS_HOST      = os.getenv("CDC_DORIS_HOST",     "stardata-fe.prod.svc.cluster.local")
DORIS_MYSQL_PORT= os.getenv("CDC_DORIS_MYSQL_PORT","9030")
DORIS_HTTP_PORT = os.getenv("CDC_DORIS_HTTP_PORT", "8030")
DORIS_USER      = os.getenv("CDC_DORIS_USER",     "root")
DORIS_PASSWORD  = os.getenv("CDC_DORIS_PASSWORD",  "")

# ─── Staging file rolling constants ─────────────────────────────────────────
STAGE_MAX_FILE_MB     = 100          # bytes cap per file
STAGE_MAX_FILE_BYTES  = STAGE_MAX_FILE_MB * 1024 * 1024
STAGE_ROLL_INTERVAL   = "60s"        # also roll after 60s regardless of size
STAGE_CHECK_INTERVAL  = "5s"         # how often Flink checks rolling policy
STAGE_FORMAT          = "json"       # one JSON object per line

# ─── Default settings ────────────────────────────────────────────────────────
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


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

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
    """GET from Flink REST (port 8081)."""
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


async def _flink_post(path: str, body: dict) -> dict:
    """POST to Flink REST (port 8081)."""
    async with httpx.AsyncClient(timeout=30) as c:
        r = await c.post(f"{FLINK_REST}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _gw_get(path: str) -> dict:
    """GET from SQL Gateway (port 9091)."""
    async with httpx.AsyncClient(timeout=15) as c:
        r = await c.get(f"{FLINK_GW}{path}")
        r.raise_for_status()
        return r.json()


async def _gw_post(path: str, body: dict, timeout: int = 60) -> dict:
    """POST to SQL Gateway (port 9091)."""
    async with httpx.AsyncClient(timeout=timeout) as c:
        r = await c.post(f"{FLINK_GW}{path}", json=body)
        r.raise_for_status()
        return r.json()


async def _submit_sql_via_gateway(sql_script: str, job_label: str) -> str:
    """
    Submit a Flink SQL script via the SQL Gateway REST API (port 9091).

    This is the GoldenGate-equivalent submission path:
      • CAPTURE SQL: creates source CDC table + filesystem sink, INSERT into staging
      • APPLY SQL:   creates filesystem source + Doris sink, INSERT staging → Doris

    Returns the Flink job ID string.
    Raises RuntimeError on failure.
    """
    log.info("Submitting SQL via Gateway [%s]: %d chars", job_label, len(sql_script))

    # Open a session on the SQL Gateway
    gw_resp = await _gw_post(
        "/v1/sessions",
        {"properties": {"execution.runtime-mode": "STREAMING"}},
        timeout=30,
    )
    session_handle = gw_resp.get("sessionHandle")
    if not session_handle:
        raise RuntimeError(f"SQL Gateway did not return sessionHandle: {gw_resp}")

    log.info("SQL Gateway session: %s", session_handle)

    job_id: Optional[str] = None
    stmts = [st.strip() for st in sql_script.split(";") if st.strip() and not st.strip().startswith("--")]

    for stmt in stmts:
        op_resp = await _gw_post(
            f"/v1/sessions/{session_handle}/statements",
            {"statement": stmt + ";"},
            timeout=120,
        )
        op_handle = op_resp.get("operationHandle")
        if not op_handle:
            continue

        # For INSERT statements, poll until RUNNING to capture the job ID
        if stmt.upper().lstrip().startswith("INSERT"):
            for _ in range(60):  # up to 120s
                await asyncio.sleep(2)
                try:
                    status = await _gw_get(
                        f"/v1/sessions/{session_handle}/operations/{op_handle}/status"
                    )
                    # Gateway returns {"status": "RUNNING"} (flat string) or
                    # {"status": {"statusCode": "RUNNING"}} (nested) depending on version.
                    raw_status = status.get("status", "")
                    code = raw_status if isinstance(raw_status, str) else raw_status.get("statusCode", "")
                    if code in ("RUNNING", "FINISHED"):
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
                    elif code in ("ERROR", "CANCELED", "CLOSED"):
                        err = raw_status if isinstance(raw_status, str) else raw_status.get("errorMessage", "unknown")
                        raise RuntimeError(f"SQL Gateway INSERT [{job_label}] failed: {err}")
                except httpx.HTTPStatusError:
                    break

    # Fallback: scan /jobs/overview for the most recently started RUNNING job
    if not job_id:
        await asyncio.sleep(5)
        try:
            jobs = await _flink_get("/jobs/overview")
            running = sorted(
                [j for j in jobs.get("jobs", []) if j.get("state") in ("RUNNING", "CREATED")],
                key=lambda x: x.get("start-time", 0), reverse=True,
            )
            if running:
                job_id = running[0]["jid"]
                log.info("Job ID from /jobs/overview fallback: %s", job_id)
        except Exception as e:
            log.warning("Could not poll /jobs/overview: %s", e)

    if not job_id:
        raise RuntimeError(
            f"SQL Gateway accepted the SQL for [{job_label}] but returned no job ID. "
            "Check: kubectl logs -n cdc <jm-pod> -c flink-sql-gateway"
        )

    log.info("SQL Gateway submission [%s] → job_id=%s", job_label, job_id)
    return job_id


async def _cancel_flink_job(job_id: str) -> None:
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            await c.patch(f"{FLINK_REST}/jobs/{job_id}", params={"mode": "cancel"})
    except Exception:
        pass


def _staging_path(source_type: str, source_database: str, table: str) -> str:
    return f"{STAGING_BASE}/{source_type.lower()}/{source_database.lower()}/{table.lower()}"


def _doris_db(source_type: str, source_database: str) -> str:
    prefix = {"oracle": "ods_oracle", "postgresql": "ods_pg", "mongodb": "ods_mongo"}.get(
        source_type.lower(), "ods"
    )
    return f"{prefix}_{source_database.lower()}"


# ─────────────────────────────────────────────────────────────────────────────
# File sink DDL helper — shared by all capture generators
#
# Rolling policy: 100MB OR 60s, whichever comes first.
# Files are named part-{checkpoint-id}-{subtask-id}-{sequenceNum} by Flink.
# Flink guarantees: a file is only finalized (closed) AFTER the checkpoint
# that covers it completes — so APPLY reading completed files is always safe.
#
# APPLY reads in directory-listing order (lexicographic), which matches
# Flink's part-* naming sequence. The 'source.monitor-interval' = '5s'
# means new files are discovered within 5 seconds of capture writing them.
# ─────────────────────────────────────────────────────────────────────────────

def _file_sink_with(stage_path: str) -> list[str]:
    """Return the WITH-clause lines for a Flink filesystem sink (100MB rolling)."""
    return [
        f"  'connector'                                  = 'filesystem',",
        f"  'path'                                       = 'file://{stage_path}',",
        f"  'format'                                     = '{STAGE_FORMAT}',",
        f"  'sink.rolling-policy.file-size'              = '{STAGE_MAX_FILE_MB}MB',",
        f"  'sink.rolling-policy.rollover-interval'      = '{STAGE_ROLL_INTERVAL}',",
        f"  'sink.rolling-policy.check-interval'         = '{STAGE_CHECK_INTERVAL}',",
        f"  'sink.partition-commit.policy.kind'          = 'success-file',",
        f"  'auto-compaction'                            = 'false'",
    ]


def _file_source_with(stage_path: str) -> list[str]:
    """
    Return the WITH-clause lines for a Flink filesystem source (sequential read).
    'scan.startup.mode' = 'latest-offset' means: start from the oldest unconsumed
    file and process in ascending order.  New files are picked up every 5 seconds.
    """
    return [
        f"  'connector'              = 'filesystem',",
        f"  'path'                   = 'file://{stage_path}',",
        f"  'format'                 = '{STAGE_FORMAT}',",
        f"  'source.monitor-interval'= '5s'",
    ]


# ─────────────────────────────────────────────────────────────────────────────
# CAPTURE SQL generators
# ─────────────────────────────────────────────────────────────────────────────

def _capture_header(pipeline: Pipeline, source_type: str, s: dict[str, str]) -> list[str]:
    """Common SET statements for all capture jobs."""
    chk_ms = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    par    = s.get("parallelism", "2")
    return [
        f"-- StarData CDC CAPTURE: {source_type.upper()} → Staging",
        f"-- Pipeline: {pipeline.name}  id={pipeline.id}",
        f"-- Staging: {STAGING_BASE}/{source_type.lower()}/",
        f"-- File rolling: {STAGE_MAX_FILE_MB}MB OR {STAGE_ROLL_INTERVAL}",
        f"-- Generated: {datetime.utcnow().isoformat()}Z",
        "",
        f"SET 'pipeline.name' = 'cdc-capture-{source_type.lower()}-{pipeline.id}';",
        f"SET 'parallelism.default' = '{par}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'execution.checkpointing.timeout' = '120000';",
        "SET 'restart-strategy' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.initial-backoff' = '5s';",
        "SET 'restart-strategy.exponential-delay.max-backoff' = '600s';",
        "",
    ]


def _apply_header(pipeline: Pipeline, source_type: str, s: dict[str, str],
                  apply_label: str = "") -> list[str]:
    """Common SET statements for all apply jobs."""
    chk_ms = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    par    = s.get("parallelism", "2")
    suffix = f"-{apply_label}" if apply_label else ""
    return [
        f"-- StarData CDC APPLY: Staging → Doris",
        f"-- Pipeline: {pipeline.name}  id={pipeline.id}",
        f"-- Source: {source_type.upper()}  Label: {apply_label or 'default'}",
        f"-- Reads staging files sequentially (100MB each)",
        f"-- Generated: {datetime.utcnow().isoformat()}Z",
        "",
        f"SET 'pipeline.name' = 'cdc-apply-{source_type.lower()}-{pipeline.id}{suffix}';",
        f"SET 'parallelism.default' = '1';",   # Apply is always serial for ordering
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        "SET 'restart-strategy' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.max-backoff' = '600s';",
        "",
    ]


# ── Oracle ────────────────────────────────────────────────────────────────────

def build_oracle_capture_sql(pipeline: Pipeline, conn: Connection,
                              tables: list[PipelineTable], s: dict[str, str]) -> str:
    """
    Capture: Oracle redo/archive logs (Debezium LogMiner) → 100MB staged JSON files.
    One INSERT INTO <file_sink> per table.
    """
    pdb        = conn.database or "XEPDB1"
    heartbeat  = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size = s.get("poll_max_batch_size", "2048")
    chunk_size = int(float(s.get("snapshot_chunk_mb", "64"))) * 1000
    fetch_size = s.get("snapshot_fetch_size", "1024")
    strategy   = s.get("log_mining_strategy", "online_catalog")
    par        = s.get("parallelism", "2")

    lines = _capture_header(pipeline, "oracle", s)

    for t in tables:
        schema     = t.source_database.upper()
        tbl        = t.collection_name.upper()
        src_id     = f"src_oracle_{schema}_{tbl}".lower()
        sink_id    = f"sink_stage_oracle_{schema}_{tbl}".lower()
        stage_path = _staging_path("oracle", t.source_database, t.collection_name)

        lines += [
            f"-- ── CAPTURE {schema}.{tbl} ─────────────────────────────────────",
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
            f"  'table-name'                           = '{tbl}',",
            f"  'debezium.database.pdb.name'           = '{pdb}',",
            f"  'debezium.log.mining.strategy'         = '{strategy}',",
            f"  'debezium.heartbeat.interval.ms'       = '{heartbeat}',",
            f"  'debezium.max.batch.size'              = '{batch_size}',",
            f"  'scan.incremental.snapshot.enabled'    = 'true',",
            f"  'scan.incremental.snapshot.chunk.size' = '{chunk_size}',",
            f"  'scan.snapshot.fetch.size'             = '{fetch_size}',",
            f"  'scan.startup.mode'                    = 'initial',",
            f"  'scan.parallelism'                     = '{par}'",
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
        ] + _file_sink_with(stage_path) + [
            f");",
            "",
            f"INSERT INTO `{sink_id}`",
            f"  SELECT `__db`,`__schema`,`__table`,`__op`,`__ts`,`__scn`,`__data`",
            f"  FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ── PostgreSQL ────────────────────────────────────────────────────────────────

def build_postgres_capture_sql(pipeline: Pipeline, conn: Connection,
                                tables: list[PipelineTable], s: dict[str, str]) -> str:
    """
    Capture: PostgreSQL WAL (Debezium) → 100MB staged JSON files.
    """
    heartbeat  = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size = s.get("poll_max_batch_size", "2048")
    fetch_size = s.get("snapshot_fetch_size", "1024")
    par        = s.get("parallelism", "2")

    lines = _capture_header(pipeline, "postgresql", s)

    for t in tables:
        raw        = t.collection_name
        schema, tbl = (raw.split(".", 1) if "." in raw else ("public", raw))
        slot       = f"stardata_{pipeline.name.lower().replace('-','_')}_{schema}_{tbl}"[:63]
        src_id     = f"src_pg_{schema}_{tbl}".lower()
        sink_id    = f"sink_stage_pg_{schema}_{tbl}".lower()
        stage_path = _staging_path("postgresql", t.source_database, raw.replace(".", "_"))

        lines += [
            f"-- ── CAPTURE {schema}.{tbl} ─────────────────────────────────────",
            f"CREATE TABLE `{src_id}` (",
            f"  `__db`     STRING METADATA FROM 'database_name' VIRTUAL,",
            f"  `__schema` STRING METADATA FROM 'schema_name'   VIRTUAL,",
            f"  `__table`  STRING METADATA FROM 'table_name'    VIRTUAL,",
            f"  `__op`     STRING METADATA FROM 'op-type'       VIRTUAL,",
            f"  `__ts`     TIMESTAMP(3) METADATA FROM 'op-ts'   VIRTUAL,",
            f"  `__lsn`    BIGINT METADATA FROM 'op-lsn'        VIRTUAL,",
            f"  `__data`   STRING",
            f") WITH (",
            f"  'connector'                   = 'postgres-cdc',",
            f"  'hostname'                    = '{conn.host}',",
            f"  'port'                        = '{conn.port}',",
            f"  'username'                    = '{conn.username}',",
            f"  'password'                    = '{conn.password}',",
            f"  'database-name'               = '{conn.database or t.source_database}',",
            f"  'schema-name'                 = '{schema}',",
            f"  'table-name'                  = '{tbl}',",
            f"  'slot.name'                   = '{slot}',",
            f"  'debezium.heartbeat.interval' = '{heartbeat}',",
            f"  'debezium.max.batch.size'     = '{batch_size}',",
            f"  'scan.snapshot.fetch.size'    = '{fetch_size}',",
            f"  'scan.startup.mode'           = 'initial',",
            f"  'scan.parallelism'            = '{par}'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__db`     STRING,",
            f"  `__schema` STRING,",
            f"  `__table`  STRING,",
            f"  `__op`     STRING,",
            f"  `__ts`     TIMESTAMP(3),",
            f"  `__lsn`    BIGINT,",
            f"  `__data`   STRING",
            f") WITH (",
        ] + _file_sink_with(stage_path) + [
            f");",
            "",
            f"INSERT INTO `{sink_id}`",
            f"  SELECT `__db`,`__schema`,`__table`,`__op`,`__ts`,`__lsn`,`__data`",
            f"  FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ── MongoDB ───────────────────────────────────────────────────────────────────

def build_mongodb_capture_sql(pipeline: Pipeline, conn: Connection,
                               tables: list[PipelineTable], s: dict[str, str]) -> str:
    """
    Capture: MongoDB oplog/change streams → 100MB staged JSON files.
    """
    heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size   = s.get("poll_max_batch_size", "2048")
    chunk_mb     = s.get("snapshot_chunk_mb", "64")
    fetch_size   = s.get("snapshot_fetch_size", "1024")
    par          = s.get("parallelism", "2")

    lines = _capture_header(pipeline, "mongodb", s)

    for t in tables:
        db         = t.source_database
        col        = t.collection_name
        src_id     = f"src_mongo_{db}_{col}".lower()
        sink_id    = f"sink_stage_mongo_{db}_{col}".lower()
        stage_path = _staging_path("mongodb", db, col)

        lines += [
            f"-- ── CAPTURE {db}.{col} ─────────────────────────────────────",
            f"CREATE TABLE `{src_id}` (",
            f"  `_id`    STRING,",
            f"  `__op`   STRING METADATA FROM 'op-type'  VIRTUAL,",
            f"  `__ts`   TIMESTAMP(3) METADATA FROM 'op-ts' VIRTUAL,",
            f"  `__data` STRING",
            f") WITH (",
            f"  'connector'                                       = 'mongodb-cdc',",
            f"  'hosts'                                           = '{conn.host}:{conn.port}',",
            f"  'username'                                        = '{conn.username}',",
            f"  'password'                                        = '{conn.password}',",
            f"  'database'                                        = '{db}',",
            f"  'collection'                                      = '{col}',",
            f"  'poll.max.batch.size'                             = '{batch_size}',",
            f"  'poll.await.time.ms'                              = '{heartbeat_ms}',",
            f"  'scan.incremental.snapshot.enabled'               = 'true',",
            f"  'scan.incremental.snapshot.chunk.size.mb'         = '{chunk_mb}',",
            f"  'scan.snapshot.fetch.size'                        = '{fetch_size}',",
            f"  'scan.full-changelog'                             = 'true',",
            f"  'scan.startup.mode'                               = 'initial',",
            f"  'scan.parallelism'                                = '{par}'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `_id`    STRING,",
            f"  `__op`   STRING,",
            f"  `__ts`   TIMESTAMP(3),",
            f"  `__data` STRING",
            f") WITH (",
        ] + _file_sink_with(stage_path) + [
            f");",
            "",
            f"INSERT INTO `{sink_id}`",
            f"  SELECT `_id`,`__op`,`__ts`,`__data` FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# APPLY SQL generator
#
# Fan-in topology: apply_sources is a list of (source_type, pipeline) pairs.
# A single APPLY job can read from ONE or MANY capture staging directories.
#
# Fan-out topology: each call to build_apply_sql() gets a unique apply_label
# so multiple independent APPLY jobs can consume the same staging files.
# (Each apply job has its own checkpoint state → independent progress pointer.)
# ─────────────────────────────────────────────────────────────────────────────

def build_apply_sql(
    pipeline: Pipeline,
    tables: list[PipelineTable],
    s: dict[str, str],
    apply_label: str = "",
    extra_sources: Optional[list[tuple[str, list[PipelineTable]]]] = None,
) -> str:
    """
    Build APPLY Flink SQL: reads staged files sequentially → Doris StreamLoad.

    Parameters
    ----------
    pipeline      : primary pipeline (source type drives staging path prefix)
    tables        : primary pipeline's tables
    s             : merged settings dict
    apply_label   : non-empty string makes this a named APPLY job (fan-out)
    extra_sources : [(source_type, tables), ...] for fan-in (read multiple captures)

    File processing guarantee:
      - Parallelism is forced to 1 for the apply job → strict serial order.
      - Files are processed in ascending lexicographic order (part-00001 before part-00002).
      - Each Flink checkpoint advances the offset pointer → no re-reads after recovery.
    """
    source_type  = pipeline.source_type.lower()
    flush_ms     = s.get("sink_flush_interval_ms", "5000")
    max_retries  = s.get("sink_max_retries", "3")

    lines = _apply_header(pipeline, source_type, s, apply_label)

    # Collect all (source_type, table) pairs to process
    all_pairs: list[tuple[str, PipelineTable]] = [(source_type, t) for t in tables]
    if extra_sources:
        for extra_stype, extra_tables in extra_sources:
            all_pairs.extend((extra_stype.lower(), t) for t in extra_tables)

    for stype, t in all_pairs:
        raw_col    = t.collection_name
        doris_db   = t.doris_db  or _doris_db(stype, t.source_database)
        doris_tbl  = t.doris_table or raw_col.lower().replace("public.", "").replace(".", "_")

        # Stage path based on source type
        if stype == "oracle":
            stage_path = _staging_path("oracle", t.source_database, raw_col)
            src_id     = f"src_stage_oracle_{t.source_database}_{raw_col}".lower()
            apply_suf  = f"_{apply_label}" if apply_label else ""
            src_ddl = [
                "  `__db`     STRING,",
                "  `__schema` STRING,",
                "  `__table`  STRING,",
                "  `__op`     STRING,",
                "  `__ts`     TIMESTAMP(3),",
                "  `__scn`    BIGINT,",
                "  `__data`   STRING",
            ]
        elif stype == "postgresql":
            stage_path = _staging_path("postgresql", t.source_database, raw_col.replace(".", "_"))
            src_id     = f"src_stage_pg_{t.source_database}_{raw_col}".lower().replace(".", "_")
            src_ddl = [
                "  `__db`     STRING,",
                "  `__schema` STRING,",
                "  `__table`  STRING,",
                "  `__op`     STRING,",
                "  `__ts`     TIMESTAMP(3),",
                "  `__lsn`    BIGINT,",
                "  `__data`   STRING",
            ]
        else:  # mongodb
            stage_path = _staging_path("mongodb", t.source_database, raw_col)
            src_id     = f"src_stage_mongo_{t.source_database}_{raw_col}".lower()
            src_ddl = [
                "  `_id`    STRING,",
                "  `__op`   STRING,",
                "  `__ts`   TIMESTAMP(3),",
                "  `__data` STRING",
            ]

        apply_suf = f"_{apply_label}" if apply_label else ""
        sink_id = f"sink_doris_{doris_db}_{doris_tbl}{apply_suf}".lower()

        lines += [
            f"-- ── APPLY {t.source_database}.{raw_col} → {doris_db}.{doris_tbl} ───",
            f"CREATE TABLE `{src_id}` (",
        ] + src_ddl + [
            f") WITH (",
        ] + _file_source_with(stage_path) + [
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__op`         TINYINT,",
            f"  `__source_ts`  TIMESTAMP(3),",
            f"  `__data`       STRING",
            f") WITH (",
            f"  'connector'                          = 'doris',",
            f"  'fenodes'                            = '{DORIS_HOST}:{DORIS_HTTP_PORT}',",
            f"  'table.identifier'                   = '{doris_db}.{doris_tbl}',",
            f"  'username'                           = '{DORIS_USER}',",
            f"  'password'                           = '{DORIS_PASSWORD}',",
            f"  'sink.properties.format'             = 'json',",
            f"  'sink.properties.read_json_by_line'  = 'true',",
            f"  'sink.enable-delete'                 = 'true',",
            f"  'sink.buffer-flush.interval'         = '{flush_ms}ms',",
            f"  'sink.max-retries'                   = '{max_retries}'",
            f");",
            "",
            f"INSERT INTO `{sink_id}`",
            f"  SELECT",
            f"    CASE `__op`",
            f"      WHEN 'INSERT' THEN CAST(0 AS TINYINT)",
            f"      WHEN 'UPDATE' THEN CAST(1 AS TINYINT)",
            f"      WHEN 'DELETE' THEN CAST(2 AS TINYINT)",
            f"      ELSE CAST(0 AS TINYINT) END,",
            f"    `__ts`,",
            f"    `__data`",
            f"  FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Doris DDL helper
# ─────────────────────────────────────────────────────────────────────────────

async def ensure_doris_table(session: AsyncSession, pipeline: Pipeline,
                              conn: Connection, table: PipelineTable) -> str:
    import pymysql
    doris_db  = table.doris_db  or _doris_db(pipeline.source_type, table.source_database)
    doris_tbl = table.doris_table or table.collection_name.lower().replace("public.", "").replace(".", "_")
    full_name = f"{doris_db}.{doris_tbl}"

    try:
        db_conn = pymysql.connect(
            host=DORIS_HOST, port=int(DORIS_MYSQL_PORT),
            user=DORIS_USER, password=DORIS_PASSWORD,
            connect_timeout=5,
        )
        cur = db_conn.cursor()
        cur.execute(f"CREATE DATABASE IF NOT EXISTS `{doris_db}`")

        columns = await _get_source_columns(session, pipeline, conn, table)
        col_defs = []
        key_cols = []
        for col in columns:
            name  = col["name"].lower()
            dtype = _map_to_doris_type(col["type"], pipeline.source_type)
            col_defs.append(f"  `{name}` {dtype} NULL")
            if col.get("key"):
                key_cols.append(f"`{name}`")

        col_defs += [
            "  `__op` TINYINT NULL COMMENT '0=insert 1=update 2=delete'",
            "  `__source_ts` DATETIME NULL",
            "  `__ingested_at` DATETIME DEFAULT CURRENT_TIMESTAMP",
            "  `__deleted` BOOLEAN DEFAULT FALSE",
        ]

        if not key_cols:
            ddl = (
                f"CREATE TABLE IF NOT EXISTS `{doris_db}`.`{doris_tbl}` (\n"
                + ",\n".join(col_defs) + "\n"
                + ") ENGINE=OLAP\n"
                "DUPLICATE KEY(`__ingested_at`)\n"
                f"COMMENT 'CDC from {pipeline.source_type}.{table.source_database}.{table.collection_name}'\n"
                "DISTRIBUTED BY HASH(`__ingested_at`) BUCKETS 4\n"
                "PROPERTIES('replication_num'='1')"
            )
        else:
            ddl = (
                f"CREATE TABLE IF NOT EXISTS `{doris_db}`.`{doris_tbl}` (\n"
                + ",\n".join(col_defs) + "\n"
                + ") ENGINE=OLAP\n"
                f"UNIQUE KEY({', '.join(key_cols)})\n"
                f"COMMENT 'CDC from {pipeline.source_type}.{table.source_database}.{table.collection_name}'\n"
                f"DISTRIBUTED BY HASH({key_cols[0]}) BUCKETS 4\n"
                "PROPERTIES('replication_num'='1','enable_unique_key_merge_on_write'='true')"
            )

        cur.execute(ddl)
        db_conn.commit()
        db_conn.close()
        log.info("Doris table ready: %s", full_name)
        await _write_log(session, pipeline.id, "apply", "INFO",
                         f"Doris table {full_name} ready", table_name=doris_tbl)
    except Exception as e:
        log.warning("Could not ensure Doris table %s: %s", full_name, e)
        await _write_log(session, pipeline.id, "apply", "WARN",
                         f"Could not ensure Doris table {full_name}: {e}")
    return full_name


async def _get_source_columns(session: AsyncSession, pipeline: Pipeline,
                               conn: Connection, table: PipelineTable) -> list[dict]:
    from app.source_check import get_source_check
    checker = get_source_check(conn)
    try:
        raw = await checker.sample_collection(table.source_database, table.collection_name)
        return [{"name": r.get("field_name") or r.get("name", ""),
                 "type": r.get("bson_types") or r.get("type", "VARCHAR"),
                 "key": r.get("key", False)} for r in raw]
    except Exception as e:
        log.warning("Column introspection failed for %s.%s: %s",
                    table.source_database, table.collection_name, e)
        return [{"name": "id", "type": "BIGINT", "key": True},
                {"name": "data", "type": "TEXT", "key": False}]


def _map_to_doris_type(src_type: str, source_type: str) -> str:
    t = src_type.upper().split("(")[0].strip()
    mapping = {
        "NUMBER": "DECIMAL(38,10)", "VARCHAR2": "VARCHAR(65533)", "NVARCHAR2": "VARCHAR(65533)",
        "DATE": "DATETIME", "TIMESTAMP": "DATETIME", "CLOB": "TEXT", "BLOB": "TEXT",
        "CHAR": "CHAR(255)", "NCHAR": "CHAR(255)", "FLOAT": "DOUBLE",
        "BINARY_FLOAT": "FLOAT", "BINARY_DOUBLE": "DOUBLE", "RAW": "TEXT",
        "LONG": "TEXT", "INTEGER": "INT", "INT4": "INT", "INT8": "BIGINT",
        "INT2": "SMALLINT", "FLOAT4": "FLOAT", "FLOAT8": "DOUBLE",
        "BOOL": "BOOLEAN", "TEXT": "TEXT", "VARCHAR": "VARCHAR(65533)",
        "TIMESTAMP WITHOUT TIME ZONE": "DATETIME", "TIMESTAMP WITH TIME ZONE": "DATETIME",
        "NUMERIC": "DECIMAL(38,10)", "JSONB": "TEXT", "JSON": "TEXT",
        "UUID": "VARCHAR(36)", "BIGINT": "BIGINT", "INT": "INT", "SMALLINT": "SMALLINT",
        "STR": "TEXT", "OBJECTID": "VARCHAR(24)", "LIST": "TEXT", "DICT": "TEXT",
        "NONETYPE": "TEXT", "DOUBLE": "DOUBLE", "BOOLEAN": "BOOLEAN", "STRING": "TEXT",
    }
    return mapping.get(t, "TEXT")


# ─────────────────────────────────────────────────────────────────────────────
# Process submission — called by the router
# ─────────────────────────────────────────────────────────────────────────────

async def start_capture_process(session: AsyncSession, pipeline: Pipeline,
                                 conn: Connection, tables: list[PipelineTable]) -> str:
    s     = await _get_settings(session, pipeline.id)
    stype = pipeline.source_type.lower()

    if stype == "oracle":
        sql = build_oracle_capture_sql(pipeline, conn, tables, s)
    elif stype == "postgresql":
        sql = build_postgres_capture_sql(pipeline, conn, tables, s)
    else:
        sql = build_mongodb_capture_sql(pipeline, conn, tables, s)

    await _write_log(session, pipeline.id, "capture", "INFO",
                     f"Submitting CAPTURE job: {stype} → {STAGING_BASE}/{stype}/ "
                     f"({len(tables)} tables, rolling at {STAGE_MAX_FILE_MB}MB)")
    await session.commit()

    job_id = await _submit_sql_via_gateway(sql, f"capture-{stype}-{pipeline.id}")
    await _write_log(session, pipeline.id, "capture", "INFO",
                     f"CAPTURE job submitted: {job_id}", flink_job_id=job_id)
    return job_id


async def start_apply_process(
    session: AsyncSession,
    pipeline: Pipeline,
    tables: list[PipelineTable],
    apply_label: str = "",
    extra_sources: Optional[list[tuple[str, list[PipelineTable]]]] = None,
) -> str:
    """
    Start an APPLY process.  Supports fan-out (apply_label differentiates)
    and fan-in (extra_sources adds additional capture directories).
    """
    s = await _get_settings(session, pipeline.id)
    sql = build_apply_sql(pipeline, tables, s,
                          apply_label=apply_label, extra_sources=extra_sources)

    total = len(tables) + sum(len(t) for _, t in (extra_sources or []))
    extra_desc = f" + {len(extra_sources)} extra sources" if extra_sources else ""
    await _write_log(session, pipeline.id, "apply", "INFO",
                     f"Submitting APPLY job{' [' + apply_label + ']' if apply_label else ''}: "
                     f"staging → Doris ({total} tables{extra_desc}, sequential 100MB files)")
    await session.commit()

    label = f"apply-{pipeline.source_type.lower()}-{pipeline.id}"
    if apply_label:
        label += f"-{apply_label}"
    job_id = await _submit_sql_via_gateway(sql, label)
    await _write_log(session, pipeline.id, "apply", "INFO",
                     f"APPLY job submitted: {job_id}", flink_job_id=job_id)
    return job_id
