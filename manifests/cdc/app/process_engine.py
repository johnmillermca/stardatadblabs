"""
CDC Process Engine — Direct CDC → Doris streaming (no staging files).

Architecture:

  SOURCE DB
  Oracle redo/archive logs  ─┐
  PostgreSQL WAL             ─┼─► Flink CDC SQL job ──► Doris (StreamLoad)
  MongoDB oplog              ─┘

  One Flink job per source pipeline.
  Each table in the pipeline = one CDC source table + one Doris sink table.
  Multiple INSERT statements in a single gateway session → Flink StatementSet
  runs all INSERTs as one job sharing a single checkpoint.

  Checkpoints: RocksDB + local-path PVC (cdc-flink-jm-state) in Flink JM.
  No shared filesystem / staging PVC required.

  Doris target schema (per table):
    - __source_ts  DATETIME       — CDC event timestamp
    - __data       TEXT           — full CDC row as JSON
    - __ingested_at DATETIME DEFAULT CURRENT_TIMESTAMP

  The flink-doris-connector uses StreamLoad with 2PC (EXACTLY_ONCE) so records
  are written to Doris only after the Flink checkpoint completes.

Connector versions confirmed in image (v20261216-035515):
  flink-sql-connector-postgres-cdc-3.0.1.jar   (postgres-cdc)
  flink-sql-connector-oracle-cdc-3.0.1.jar     (oracle-cdc)
  flink-sql-connector-mongodb-cdc-3.0.1.jar    (mongodb-cdc)
  flink-doris-connector-1.20-26.3.0.jar        (doris)

Supported metadata keys:
  oracle-cdc 3.0.1   : database_name, schema_name, table_name, op_ts, row_kind
  postgres-cdc 3.0.1 : database_name, schema_name, table_name, op_ts, row_kind
  mongodb-cdc 3.0.1  : op_type, op_ts

PARAMETER USAGE (all dynamic from pipeline settings):
  parallelism            → SET 'parallelism.default'
  checkpoint_interval_s  → SET 'execution.checkpointing.interval'
  max_restart_backoff_s  → SET 'restart-strategy.exponential-delay.max-backoff'
  heartbeat_s            → debezium.heartbeat.interval.ms (oracle/pg), poll.await.time.ms (mongo)
  poll_max_batch_size    → debezium.max.batch.size (oracle/pg), poll.max.batch.size (mongo)
  snapshot_fetch_size    → scan.snapshot.fetch.size (oracle/pg only)
  snapshot_chunk_mb      → scan.incremental.snapshot.chunk.size.mb (mongo)
  log_mining_strategy    → debezium.log.mining.strategy (oracle only)
  log_mining_buffer_type → debezium.log.buffer.location (oracle only)
  sink_flush_interval_ms → sink.buffer-flush.interval
  sink_flush_max_rows    → sink.buffer-flush.max-rows
  sink_flush_max_bytes   → sink.buffer-flush.max-bytes
  sink_max_retries       → sink.max-retries
"""
from __future__ import annotations

import asyncio
import logging
import os
import threading
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Optional

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    Connection, Pipeline, PipelineSetting, PipelineTable, Setting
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

# ─── Default settings ────────────────────────────────────────────────────────
_DEFAULTS: dict[str, str] = {
    "parallelism":              "4",     # matches SETTING_REGISTRY default
    "snapshot_chunk_mb":        "64",
    "snapshot_fetch_size":      "1024",
    "poll_max_batch_size":      "2048",
    "heartbeat_s":              "30",
    "checkpoint_interval_s":    "30",
    "sink_flush_interval_ms":   "5000",
    "sink_flush_max_rows":      "500000",
    "sink_flush_max_bytes":     "104857600",
    "sink_max_retries":         "3",
    "log_mining_strategy":      "online_catalog",
    "log_mining_buffer_type":   "MEMORY",
    "max_restart_backoff_s":    "600",
    "full_changelog":           "true",
    "read_from":                "secondary_preferred",
}


# ─────────────────────────────────────────────────────────────────────────────
# OS log file helpers — writes to /staging/logs/pipeline-{id}.log on PVC
# ─────────────────────────────────────────────────────────────────────────────

LOG_DIR     = Path(os.getenv("CDC_LOG_DIR",
                              os.path.join(os.getenv("CDC_STAGING_BASE", "/staging"), "logs")))
_file_lock  = threading.Lock()
MAX_BYTES   = 50 * 1024 * 1024   # rotate at 50 MB


def _log_path(pipeline_id: int) -> Path:
    return LOG_DIR / f"pipeline-{pipeline_id}.log"


def write_log_line(pipeline_id: int, phase: str, level: str, message: str) -> None:
    """Append one log line to the pipeline's OS log file on the PVC."""
    try:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        path = _log_path(pipeline_id)
        ts   = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        line = f"{ts} {level:<5} [{phase}] {message}\n"
        with _file_lock:
            if path.exists() and path.stat().st_size > MAX_BYTES:
                bak = path.with_suffix(".log.1")
                bak.unlink(missing_ok=True)
                path.rename(bak)
            with path.open("a", encoding="utf-8") as f:
                f.write(line)
    except Exception as exc:
        log.debug("Could not write pipeline log file: %s", exc)


async def _write_log(session, pipeline_id: int,
                     phase: str, level: str, message: str, **kw) -> None:
    """Write a log line to the OS log file (session arg kept for call-site compat)."""
    write_log_line(pipeline_id, phase, level, message)


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

async def _get_settings(session: AsyncSession, pipeline_id: int) -> dict[str, str]:
    ws = {r.key: r.value for r in (await session.execute(select(Setting))).scalars().all()}
    ps = {r.key: r.value for r in (await session.execute(
        select(PipelineSetting).where(PipelineSetting.pipeline_id == pipeline_id)
    )).scalars().all()}
    return {**_DEFAULTS, **ws, **ps}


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
    jobs_snapshot_before: list[str] = []  # snapshot of job IDs before INSERT submit
    # Split on ";" but strip leading comment lines from each fragment before filtering.
    # A fragment may start with "-- comment\nCREATE TABLE ..." — we keep it if it
    # contains a real SQL statement after stripping comment lines.
    def _strip_leading_comments(s: str) -> str:
        lines = s.splitlines()
        for i, ln in enumerate(lines):
            if ln.strip() and not ln.strip().startswith("--"):
                return "\n".join(lines[i:]).strip()
        return ""

    raw_parts = [_strip_leading_comments(st) for st in sql_script.split(";")]
    stmts = [st for st in raw_parts if st]

    for stmt in stmts:
        op_resp = await _gw_post(
            f"/v1/sessions/{session_handle}/statements",
            {"statement": stmt + ";"},
            timeout=120,
        )
        op_handle = op_resp.get("operationHandle")
        if not op_handle:
            continue

        # For INSERT statements, poll until RUNNING/FINISHED/ERROR to capture the job ID.
        # For STREAMING inserts Flink starts a long-running job. The SQL Gateway operation
        # may transition to ERROR when /result/0 is called (the fetch itself fails because
        # a streaming job has no terminal result), but the Flink job IS running.
        # Strategy:
        #   1. Poll operation status (up to 120 s).
        #   2. On RUNNING/FINISHED: try /result/0 for the job_id; ignore errors.
        #   3. On ERROR: check /result/0 for a meaningful Doris/connector error.
        #      If the error is a real validation failure (table not found, slot conflict, etc.)
        #      → raise immediately.  If it is a gateway-internal fetchResults failure (which
        #      happens on streaming jobs that started successfully) → fall through to
        #      the /jobs/overview fallback below.
        if stmt.upper().lstrip().startswith("INSERT"):
            try:
                snap = await _flink_get("/jobs/overview")
                jobs_snapshot_before = [j["jid"] for j in snap.get("jobs", [])]
            except Exception:
                pass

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
                        # Fetch the actual error from /result/0 for diagnostics
                        err_detail = ""
                        is_gateway_internal_error = False
                        try:
                            err_resp = await _gw_get(
                                f"/v1/sessions/{session_handle}/operations/{op_handle}/result/0"
                            )
                            errs = err_resp.get("errors", [])
                            if errs:
                                full_err = "\n".join(errs)
                                # Distinguish real connector errors from gateway fetch failures.
                                # Gateway-internal errors occur when the streaming job STARTED
                                # successfully but the GW can't fetch results from a running job.
                                gateway_internal_markers = [
                                    "Failed to fetchResults",
                                    "FetchResultsHandler",
                                    "Cannot resolve path parameter",
                                    "SqlGatewayException: org.apache.flink.table.gateway",
                                ]
                                is_gateway_internal_error = any(
                                    m in full_err for m in gateway_internal_markers
                                ) and not any(
                                    m in full_err for m in [
                                        "tablenotfound", "table not found",
                                        "DorisRuntimeException", "DorisException",
                                        "slot.*already exists", "replication slot",
                                        "Cannot find connector", "DynamicTableFactory",
                                        "ValidationException",
                                    ]
                                )
                                if not is_gateway_internal_error:
                                    # Extract root cause from Java stack trace
                                    for e in errs:
                                        if "Caused by:" in e:
                                            for line in e.split("\n"):
                                                if "Caused by:" in line and "SqlGatewayException" not in line:
                                                    err_detail = line.strip()
                                                    break
                                    if not err_detail:
                                        err_detail = errs[-1][:400] if errs else ""
                        except Exception:
                            is_gateway_internal_error = True

                        if is_gateway_internal_error:
                            # Gateway fetch failed but the Flink job likely started —
                            # fall through to /jobs/overview lookup below.
                            log.info(
                                "SQL Gateway INSERT [%s]: operation ERROR is a gateway-internal "
                                "fetch failure (streaming job may have started). "
                                "Falling back to /jobs/overview.", job_label
                            )
                            break

                        if not err_detail:
                            err_detail = raw_status if isinstance(raw_status, str) else str(raw_status)
                        log.error("SQL Gateway INSERT [%s] ERROR: %s", job_label, err_detail)
                        raise RuntimeError(f"SQL Gateway INSERT [{job_label}] failed: {err_detail}")
                except httpx.HTTPStatusError:
                    break

    # Fallback: scan /jobs/overview for a RUNNING job started after our INSERT submission.
    # This handles streaming inserts where the SQL Gateway returns no job_id via /result/0.
    if not job_id:
        await asyncio.sleep(5)
        try:
            jobs = await _flink_get("/jobs/overview")
            # Prefer jobs that did NOT exist before our INSERT (newly started jobs)
            new_running = sorted(
                [
                    j for j in jobs.get("jobs", [])
                    if j.get("state") in ("RUNNING", "CREATED")
                    and j.get("jid") not in jobs_snapshot_before
                    and job_label.replace("capture-", "cdc-capture-") in j.get("name", "")
                ],
                key=lambda x: x.get("start-time", 0), reverse=True,
            )
            if new_running:
                job_id = new_running[0]["jid"]
                log.info("Job ID from /jobs/overview (new job for label): %s", job_id)
            else:
                # Wider fallback: any RUNNING job matching the pipeline label
                all_running = sorted(
                    [
                        j for j in jobs.get("jobs", [])
                        if j.get("state") in ("RUNNING", "CREATED")
                        and job_label.replace("capture-", "cdc-capture-") in j.get("name", "")
                    ],
                    key=lambda x: x.get("start-time", 0), reverse=True,
                )
                if all_running:
                    job_id = all_running[0]["jid"]
                    log.info("Job ID from /jobs/overview (name match): %s", job_id)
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


def _doris_db(source_type: str, source_database: str) -> str:
    prefix = {"oracle": "ods_oracle", "postgresql": "ods_pg", "mongodb": "ods_mongo"}.get(
        source_type.lower(), "ods"
    )
    return f"{prefix}_{source_database.lower()}"


# ─────────────────────────────────────────────────────────────────────────────
# SQL generators  — direct CDC → Doris (no staging files)
#
# Each pipeline produces one Flink SQL job:
#   • SET statements (pipeline name, checkpoint, restart)
#   • For each table:
#       CREATE TABLE <cdc_src>  WITH (connector = '<type>-cdc', ...)
#       CREATE TABLE <doris_sink> WITH (connector = 'doris', ...)
#       INSERT INTO <doris_sink> SELECT ... FROM <cdc_src>
#
# Multiple INSERTs in one gateway session become a single Flink job via
# StatementSet, sharing one checkpoint.  Flink checkpoints state to the
# cdc-flink-jm-state PVC (RocksDB).
# ─────────────────────────────────────────────────────────────────────────────

def _job_header(pipeline: Pipeline, source_type: str, s: dict[str, str]) -> list[str]:
    """SET statements shared by all direct-to-Doris CDC jobs.
    All values read dynamically from pipeline settings (s).
    """
    chk_ms      = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    chk_timeout = chk_ms * 4           # timeout = 4× interval, minimum 120 s
    par         = s.get("parallelism", "2")
    max_backoff = s.get("max_restart_backoff_s", "600")
    return [
        f"-- StarData CDC: {source_type.upper()} → Doris  (direct, no staging)",
        f"-- Pipeline: {pipeline.name}  id={pipeline.id}",
        f"-- Generated: {datetime.utcnow().isoformat()}Z",
        "",
        f"SET 'pipeline.name' = 'cdc-capture-{source_type.lower()}-{pipeline.id}';",
        f"SET 'parallelism.default' = '{par}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        f"SET 'execution.checkpointing.timeout' = '{max(chk_timeout, 120000)}';",
        "SET 'restart-strategy.type' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.initial-backoff' = '5s';",
        f"SET 'restart-strategy.exponential-delay.max-backoff' = '{max_backoff}s';",
        "",
    ]


def _doris_sink_with(doris_db: str, doris_tbl: str, s: dict[str, str]) -> list[str]:
    """WITH-clause for the Doris sink table (flink-doris-connector 26.3.0).

    sink.enable-delete=true: flink-doris-connector reads RowKind from the
    Flink changelog stream (INSERT/UPDATE_BEFORE/UPDATE_AFTER/DELETE) and
    translates it to Doris StreamLoad __DORIS_DELETE_SIGN__ automatically.
    No explicit __op or row_kind column needed in the DDL.

    All values are read dynamically from pipeline settings (s).
    sink.buffer-flush.max-rows is clamped to the connector minimum of 10000.
    """
    flush_ms    = s.get("sink_flush_interval_ms", "5000")
    max_retries = s.get("sink_max_retries", "3")
    # Read from settings; flink-doris-connector enforces >= 10000 rows, >= 10485760 bytes
    max_rows    = max(int(s.get("sink_flush_max_rows",  "10000")),   10000)
    max_bytes   = max(int(s.get("sink_flush_max_bytes", "10485760")), 10485760)
    return [
        f"  'connector'                         = 'doris',",
        f"  'fenodes'                           = '{DORIS_HOST}:{DORIS_HTTP_PORT}',",
        f"  'table.identifier'                  = '{doris_db}.{doris_tbl}',",
        f"  'username'                          = '{DORIS_USER}',",
        f"  'password'                          = '{DORIS_PASSWORD}',",
        f"  'sink.properties.format'            = 'json',",
        f"  'sink.properties.read_json_by_line' = 'true',",
        f"  'sink.enable-delete'                = 'true',",
        f"  'sink.buffer-flush.max-rows'        = '{max_rows}',",
        f"  'sink.buffer-flush.max-bytes'       = '{max_bytes}',",
        f"  'sink.buffer-flush.interval'        = '{flush_ms}ms',",
        f"  'sink.max-retries'                  = '{max_retries}'",
    ]


# ── Oracle ────────────────────────────────────────────────────────────────────

def _chunk_opts(t: PipelineTable, enable_incremental: bool = False) -> list[str]:
    """Per-table incremental-snapshot chunking options (Oracle / PostgreSQL CDC).

      snapshot_chunk_size → scan.incremental.snapshot.chunk.size (rows per chunk)
      pk_column           → scan.incremental.snapshot.chunk.key-column (split column)
    Both are omitted when unset so the connector uses its defaults / detected PK.
    enable_incremental: PostgreSQL CDC ignores the chunk options unless
    scan.incremental.snapshot.enabled=true, so it is emitted (only when a chunk
    option is set) for PostgreSQL. Oracle already enables it unconditionally.
    """
    opts = []
    if enable_incremental and (t.snapshot_chunk_size or t.pk_column):
        opts.append("  'scan.incremental.snapshot.enabled'          = 'true',")
    if t.snapshot_chunk_size:
        opts.append(f"  'scan.incremental.snapshot.chunk.size'       = '{int(t.snapshot_chunk_size)}',")
    if t.pk_column:
        col = t.pk_column.strip().replace("'", "")
        opts.append(f"  'scan.incremental.snapshot.chunk.key-column' = '{col}',")
    return opts


def _oracle_pdb(conn: Connection) -> str:
    """Resolve PDB from extra_opts.pdb → conn.database → XEPDB1."""
    try:
        import json
        eo = json.loads(conn.extra_opts or "{}")
        if eo.get("pdb"):
            return eo["pdb"]
    except Exception:
        pass
    return conn.database or "XEPDB1"


def build_oracle_capture_sql(pipeline: Pipeline, conn: Connection,
                              tables: list[PipelineTable], s: dict[str, str]) -> str:
    """Oracle redo logs (Debezium LogMiner) → Doris StreamLoad, one job.

    Parameters used (all from settings dict s):
      heartbeat_s            → debezium.heartbeat.interval.ms
      poll_max_batch_size    → debezium.max.batch.size
      snapshot_fetch_size    → scan.snapshot.fetch.size
      log_mining_strategy    → debezium.log.mining.strategy
      log_mining_buffer_type → debezium.log.mining.buffer.type
      snapshot_chunk_size    → scan.incremental.snapshot.chunk.size (per-table override)
    """
    pdb         = _oracle_pdb(conn)
    heartbeat   = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size  = s.get("poll_max_batch_size", "2048")
    fetch_size  = s.get("snapshot_fetch_size", "1024")
    strategy    = s.get("log_mining_strategy", "online_catalog")
    buf_type    = s.get("log_mining_buffer_type", "MEMORY")

    lines = _job_header(pipeline, "oracle", s)

    for t in tables:
        schema    = t.source_database.upper()
        tbl       = t.collection_name.upper()
        doris_db  = t.doris_db  or _doris_db("oracle", t.source_database)
        doris_tbl = t.doris_table or tbl.lower()
        src_id    = f"src_oracle_{schema}_{tbl}".lower()
        sink_id   = f"sink_doris_oracle_{schema}_{tbl}".lower()

        # Snapshot chunk size / chunk key: use per-table values if set; otherwise
        # omit so the connector auto-sizes based on the detected PK range.
        chunk_opts = _chunk_opts(t)

        lines += [
            f"-- ── {schema}.{tbl} → {doris_db}.{doris_tbl} ──────────────────────",
            f"-- params: heartbeat={heartbeat}ms batch={batch_size} fetch={fetch_size} strategy={strategy} buf={buf_type}",
            f"CREATE TABLE `{src_id}` (",
            # oracle-cdc 3.0.1 confirmed metadata keys: database_name, schema_name, table_name, op_ts
            # row_kind is NOT available as a metadata key — RowKind comes via Flink changelog stream
            f"  `__db`     STRING METADATA FROM 'database_name' VIRTUAL,",
            f"  `__schema` STRING METADATA FROM 'schema_name'   VIRTUAL,",
            f"  `__table`  STRING METADATA FROM 'table_name'    VIRTUAL,",
            f"  `__ts`     TIMESTAMP(3) METADATA FROM 'op_ts'   VIRTUAL,",
            f"  `__data`   STRING",
            f") WITH (",
            f"  'connector'                              = 'oracle-cdc',",
            f"  'hostname'                               = '{conn.host}',",
            f"  'port'                                   = '{conn.port}',",
            f"  'username'                               = '{conn.username}',",
            f"  'password'                               = '{conn.password}',",
            # Tables live in the PDB, so the connector must be pointed at the PDB
            # (conn.database / extra_opts.pdb), not the CDB root 'XE': against 'XE' it
            # discovers no tables, skips the snapshot and fails with "db history topic missing".
            f"  'database-name'                          = '{pdb}',",
            f"  'schema-name'                            = '{schema}',",
            f"  'table-name'                             = '{tbl}',",
            f"  'debezium.database.pdb.name'             = '{pdb}',",
            f"  'debezium.log.mining.strategy'           = '{strategy}',",
            f"  'debezium.log.mining.buffer.type'        = '{buf_type}',",
            f"  'debezium.heartbeat.interval.ms'         = '{heartbeat}',",
            f"  'debezium.max.batch.size'                = '{batch_size}',",
            # NOTE: do NOT override debezium.database.history here. The incremental-snapshot
            # source registers its own EmbeddedFlinkDatabaseHistory; forcing
            # MemoryDatabaseHistory makes validateAndLoadDatabaseHistory() throw
            # "db history topic missing" on every attempt (verified on Flink CDC 3.0.1).
            f"  'scan.incremental.snapshot.enabled'      = 'true',",
        ] + chunk_opts + [
            f"  'scan.snapshot.fetch.size'               = '{fetch_size}',",
            f"  'scan.startup.mode'                      = 'initial'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__source_ts` TIMESTAMP(3),",
            f"  `__data`      STRING",
            f") WITH (",
        ] + _doris_sink_with(doris_db, doris_tbl, s) + [
            f");",
            "",
            f"INSERT INTO `{sink_id}`",
            f"  SELECT `__ts`, `__data`",
            f"  FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ── PostgreSQL ────────────────────────────────────────────────────────────────

def build_postgres_capture_sql(pipeline: Pipeline, conn: Connection,
                                tables: list[PipelineTable], s: dict[str, str]) -> str:
    """PostgreSQL WAL (Debezium) → Doris StreamLoad, one job.

    Parameters used (all from settings dict s):
      heartbeat_s         → debezium.heartbeat.interval.ms
      poll_max_batch_size → debezium.max.batch.size
      snapshot_fetch_size → scan.snapshot.fetch.size
    """
    heartbeat  = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size = s.get("poll_max_batch_size", "2048")
    fetch_size = s.get("snapshot_fetch_size", "1024")

    lines = _job_header(pipeline, "postgresql", s)

    for t in tables:
        raw         = t.collection_name
        schema, tbl = (raw.split(".", 1) if "." in raw else ("public", raw))
        # Slot name: max 63 chars, letters/digits/underscore only
        slot_base   = f"stardata_{pipeline.name.lower().replace('-','_').replace('.','_')}_{schema}_{tbl}"
        slot        = "".join(c if c.isalnum() or c == "_" else "_" for c in slot_base)[:63]
        chunk_opts  = _chunk_opts(t, enable_incremental=True)
        doris_db    = t.doris_db  or _doris_db("postgresql", t.source_database)
        doris_tbl   = t.doris_table or tbl.lower()
        src_id      = f"src_pg_{schema}_{tbl}".lower()
        sink_id     = f"sink_doris_pg_{schema}_{tbl}".lower()

        lines += [
            f"-- ── {schema}.{tbl} → {doris_db}.{doris_tbl} ──────────────────────",
            f"-- params: heartbeat={heartbeat}ms batch={batch_size} fetch={fetch_size} slot={slot}",
            f"CREATE TABLE `{src_id}` (",
            # postgres-cdc 3.0.1 confirmed metadata keys: database_name, schema_name, table_name, op_ts
            # row_kind NOT available as metadata key — RowKind via Flink changelog stream
            f"  `__db`     STRING METADATA FROM 'database_name' VIRTUAL,",
            f"  `__schema` STRING METADATA FROM 'schema_name'   VIRTUAL,",
            f"  `__table`  STRING METADATA FROM 'table_name'    VIRTUAL,",
            f"  `__ts`     TIMESTAMP(3) METADATA FROM 'op_ts'   VIRTUAL,",
            f"  `__data`   STRING",
            f") WITH (",
            f"  'connector'                       = 'postgres-cdc',",
            f"  'hostname'                        = '{conn.host}',",
            f"  'port'                            = '{conn.port}',",
            f"  'username'                        = '{conn.username}',",
            f"  'password'                        = '{conn.password}',",
            f"  'database-name'                   = '{conn.database or t.source_database}',",
            f"  'schema-name'                     = '{schema}',",
            f"  'table-name'                      = '{tbl}',",
            f"  'slot.name'                       = '{slot}',",
            f"  'debezium.heartbeat.interval.ms'  = '{heartbeat}',",
            f"  'debezium.max.batch.size'         = '{batch_size}',",
            f"  'scan.snapshot.fetch.size'        = '{fetch_size}',",
        ] + chunk_opts + [
            f"  'scan.startup.mode'               = 'initial'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__source_ts` TIMESTAMP(3),",
            f"  `__data`      STRING",
            f") WITH (",
        ] + _doris_sink_with(doris_db, doris_tbl, s) + [
            f");",
            "",
            f"INSERT INTO `{sink_id}`",
            f"  SELECT `__ts`, `__data`",
            f"  FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ── MongoDB ───────────────────────────────────────────────────────────────────

def build_mongodb_capture_sql(pipeline: Pipeline, conn: Connection,
                               tables: list[PipelineTable], s: dict[str, str]) -> str:
    """MongoDB oplog/change streams → Doris StreamLoad, one job.

    Parameters used (all from settings dict s):
      heartbeat_s         → poll.await.time.ms
      poll_max_batch_size → poll.max.batch.size
      snapshot_chunk_mb   → scan.incremental.snapshot.chunk.size.mb
      full_changelog      → scan.full-changelog
      read_from           → readPreference (connection URI level, not connector param)
    MongoDB CDC 3.0.1 notes:
    - Supported metadata keys: op_ts (no full_document key)
    - PRIMARY KEY (non-enforced) on _id is REQUIRED
    - scan.snapshot.fetch.size is NOT supported (oracle/pg only)
    """
    heartbeat_ms   = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size     = s.get("poll_max_batch_size", "2048")
    chunk_mb       = s.get("snapshot_chunk_mb", "64")
    full_changelog = s.get("full_changelog", "true").lower()

    lines = _job_header(pipeline, "mongodb", s)

    for t in tables:
        db        = t.source_database
        col       = t.collection_name
        doris_db  = t.doris_db  or _doris_db("mongodb", db)
        doris_tbl = t.doris_table or col.lower()
        src_id    = f"src_mongo_{db}_{col}".lower()
        sink_id   = f"sink_doris_mongo_{db}_{col}".lower()

        lines += [
            f"-- ── {db}.{col} → {doris_db}.{doris_tbl} ───────────────────────────",
            f"-- params: heartbeat={heartbeat_ms}ms batch={batch_size} chunk={chunk_mb}MB full_changelog={full_changelog}",
            f"CREATE TABLE `{src_id}` (",
            # _id is the MongoDB document key (ObjectId as hex string)
            f"  `_id`  STRING,",
            # op_ts: change event timestamp (confirmed metadata key for mongodb-cdc 3.0.1)
            f"  `__ts` TIMESTAMP(3) METADATA FROM 'op_ts' VIRTUAL,",
            # mongodb-cdc 3.0.1 requires PRIMARY KEY declared — _id is the natural PK
            f"  PRIMARY KEY (`_id`) NOT ENFORCED",
            f") WITH (",
            f"  'connector'                               = 'mongodb-cdc',",
            f"  'hosts'                                   = '{conn.host}:{conn.port}',",
            f"  'username'                                = '{conn.username}',",
            f"  'password'                                = '{conn.password}',",
            f"  'database'                                = '{db}',",
            f"  'collection'                              = '{col}',",
            f"  'poll.max.batch.size'                     = '{batch_size}',",
            f"  'poll.await.time.ms'                      = '{heartbeat_ms}',",
            f"  'scan.incremental.snapshot.enabled'       = 'true',",
            f"  'scan.incremental.snapshot.chunk.size.mb' = '{chunk_mb}',",
            # scan.snapshot.fetch.size is NOT supported by mongodb-cdc 3.0.1
            f"  'scan.full-changelog'                     = '{full_changelog}',",
            f"  'scan.startup.mode'                       = 'initial'",
            f");",
            "",
            f"CREATE TABLE `{sink_id}` (",
            f"  `__source_ts` TIMESTAMP(3),",
            f"  `__data`      STRING",
            f") WITH (",
        ] + _doris_sink_with(doris_db, doris_tbl, s) + [
            f");",
            "",
            # mongodb-cdc 3.0.1 does not expose full_document as a metadata key;
            # _id is the document key (ObjectId hex string). JSON_OBJECT wraps it.
            f"INSERT INTO `{sink_id}`",
            f"  SELECT `__ts`,",
            f"         JSON_OBJECT(KEY '_id' VALUE `_id`)",
            f"  FROM `{src_id}`;",
            "",
        ]

    return "\n".join(lines)


# ── build_apply_sql kept for API compatibility (returns empty — apply is now
#    embedded in capture).  The /apply/start endpoint is a no-op.
# ─────────────────────────────────────────────────────────────────────────────

def build_apply_sql(
    pipeline: Pipeline,
    tables: list[PipelineTable],
    s: dict[str, str],
    apply_label: str = "",
    extra_sources: Optional[list[tuple[str, list[PipelineTable]]]] = None,
) -> str:
    """Apply is now embedded in the capture job (direct CDC → Doris).
    This stub is kept so the /apply/sql preview endpoint still responds."""
    return (
        f"-- Apply is now embedded in the capture job (direct CDC → Doris).\n"
        f"-- Pipeline: {pipeline.name}  id={pipeline.id}\n"
        f"-- Use POST /process/{pipeline.id}/capture/start to start the combined job.\n"
        f"-- Checkpoints are managed by Flink (RocksDB, cdc-flink-jm-state PVC).\n"
    )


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

        # The Flink CDC→Doris job writes exactly: __source_ts, __data.
        # The Doris table must match this schema precisely.
        # DUPLICATE KEY on __source_ts (first column) → append-style CDC log.
        # The flink-doris-connector handles deletes via __DORIS_DELETE_SIGN__
        # appended automatically when sink.enable-delete=true.
        ddl = (
            f"CREATE TABLE IF NOT EXISTS `{doris_db}`.`{doris_tbl}` (\n"
            f"  `__source_ts`   DATETIME NULL COMMENT 'CDC event timestamp',\n"
            f"  `__data`        TEXT NULL COMMENT 'full CDC row as JSON',\n"
            f"  `__ingested_at` DATETIME DEFAULT CURRENT_TIMESTAMP\n"
            f") ENGINE=OLAP\n"
            f"DUPLICATE KEY(`__source_ts`)\n"
            f"COMMENT 'CDC from {pipeline.source_type}.{table.source_database}.{table.collection_name}'\n"
            f"DISTRIBUTED BY HASH(`__source_ts`) BUCKETS 4\n"
            f"PROPERTIES('replication_num'='1')"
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

async def _flink_free_slots() -> int:
    """Return total free TM slots from the live Flink cluster."""
    try:
        data = await _flink_get("/taskmanagers")
        return sum(tm.get("freeSlots", 0) for tm in data.get("taskmanagers", []))
    except Exception:
        return 0


async def _flink_slot_cap() -> Optional[int]:
    """Cluster-wide ceiling on task slots (slotmanager.number-of-slots.max), read live
    from the JobManager config. None = no cap configured / Flink unreachable.

    Flink native-K8s creates TM pods on demand, so a job that asks for more slots
    than the cluster may ever have makes the ResourceManager keep requesting pods.
    """
    try:
        cfg = await _flink_get("/jobmanager/config")
        cap = next((int(c["value"]) for c in cfg
                    if c.get("key") == "slotmanager.number-of-slots.max"), None)
        return cap or None
    except Exception:
        return None


async def start_capture_process(session: AsyncSession, pipeline: Pipeline,
                                 conn: Connection, tables: list[PipelineTable]) -> str:
    """Build and submit the CDC→Doris Flink SQL job.

    Logs ALL parameters used (settings, TM assignment, parallelism derivation,
    SCN/LSN position, connector-specific options) so the log file is a complete
    record of exactly how the job was configured.

    Parallelism derivation:
      requested = max(sum(t.tm_replicas * t.tm_slots), pipeline 'parallelism' setting)
      effective = min(requested, free TM slots)   [clamped to available capacity]
    """
    s     = await _get_settings(session, pipeline.id)
    stype = pipeline.source_type.lower()

    # ── Parallelism derivation ────────────────────────────────────────────────
    tm_par      = sum((t.tm_replicas or 1) * (t.tm_slots or 1) for t in tables)
    setting_par = int(s.get("parallelism", "4"))
    # Use per-table TM assignment only when user has set at least one table differently
    all_default_tm = all((t.tm_replicas or 1) == 1 and (t.tm_slots or 1) == 1 for t in tables)
    requested_par  = setting_par if all_default_tm else max(tm_par, setting_par)

    free_slots    = await _flink_free_slots()
    slot_cap      = await _flink_slot_cap()         # None = no max-slots cap configured
    if slot_cap is not None:
        # Capped cluster: every active table runs as its own Flink job, so the cap is
        # shared fairly across ALL active tables of ALL sources (not just this one);
        # otherwise one source could take every slot and starve the rest, or ask for
        # more than can exist (NoResourceAvailableException → Flink keeps requesting
        # TM pods).  Each job still gets at least 1 slot.
        n_active = (await session.execute(
            select(func.count()).select_from(PipelineTable).where(
                PipelineTable.paused == False,
                PipelineTable.status != "configured",
            ))).scalar() or 0
        n_active      = max(n_active, len(tables))
        fair_share    = max(1, slot_cap // max(1, n_active))
        effective_par = max(1, min(requested_par, fair_share))
    elif free_slots > 0:
        effective_par = max(1, min(requested_par, free_slots))
    else:
        effective_par = requested_par   # Flink unreachable — submit as-is

    clamped = effective_par != requested_par
    s = {**s, "parallelism": str(effective_par)}

    # ── Log comprehensive job start parameters ────────────────────────────────
    chk_ms      = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    max_backoff = s.get("max_restart_backoff_s", "600")
    flush_ms    = s.get("sink_flush_interval_ms", "5000")
    max_rows    = s.get("sink_flush_max_rows", "500000")
    max_bytes   = s.get("sink_flush_max_bytes", "104857600")
    max_retries = s.get("sink_max_retries", "3")

    # Connector-specific params for the log — every setting that maps to a Flink param
    if stype == "oracle":
        heartbeat = int(float(s.get("heartbeat_s", "30"))) * 1000
        connector_params = (
            f"heartbeat={heartbeat}ms (debezium.heartbeat.interval.ms), "
            f"batch={s.get('poll_max_batch_size','2048')} (debezium.max.batch.size), "
            f"fetch={s.get('snapshot_fetch_size','1024')} (scan.snapshot.fetch.size), "
            f"chunk_mb={s.get('snapshot_chunk_mb','64')} (scan.incremental.snapshot.chunk.size), "
            f"strategy={s.get('log_mining_strategy','online_catalog')} (debezium.log.mining.strategy), "
            f"buf={s.get('log_mining_buffer_type','MEMORY')} (debezium.log.mining.buffer.type), "
            f"full_changelog={s.get('full_changelog','true')} (scan.full-changelog)"
        )
    elif stype == "postgresql":
        heartbeat = int(float(s.get("heartbeat_s", "30"))) * 1000
        connector_params = (
            f"heartbeat={heartbeat}ms (debezium.heartbeat.interval.ms), "
            f"batch={s.get('poll_max_batch_size','2048')} (debezium.max.batch.size), "
            f"fetch={s.get('snapshot_fetch_size','1024')} (scan.snapshot.fetch.size), "
            f"full_changelog={s.get('full_changelog','true')} (scan.full-changelog)"
        )
    else:  # mongodb
        heartbeat_ms = int(float(s.get("heartbeat_s", "30"))) * 1000
        connector_params = (
            f"heartbeat={heartbeat_ms}ms (poll.await.time.ms), "
            f"batch={s.get('poll_max_batch_size','2048')} (poll.max.batch.size), "
            f"chunk={s.get('snapshot_chunk_mb','64')}MB (scan.incremental.snapshot.chunk.size.mb), "
            f"full_changelog={s.get('full_changelog','true')} (scan.full-changelog)"
        )

    # Per-table TM assignment summary
    table_tm_summary = ", ".join(
        f"{t.collection_name}(TM={t.tm_replicas or 1}×slots={t.tm_slots or 1})"
        for t in tables
    )

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] {stype.upper()} → Doris | pipeline={pipeline.name} id={pipeline.id} | "
        f"tables={len(tables)}: {', '.join(t.collection_name for t in tables)}")

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] Parallelism: tm_par={tm_par}, setting_par={setting_par}, "
        f"free_slots={free_slots}, effective={effective_par}"
        + (f" [CLAMPED from {requested_par}]" if clamped else ""))

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] TM assignment: {table_tm_summary}")

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] Flink: parallelism={effective_par}, "
        f"checkpoint={chk_ms}ms, restart_backoff_max={max_backoff}s, mode=EXACTLY_ONCE")

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] Connector ({stype}): {connector_params}")

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] Doris sink: flush_interval={flush_ms}ms, "
        f"max_rows={max_rows}, max_bytes={max_bytes}B, retries={max_retries}, "
        f"enable_delete=true, format=json")

    # ── Capture current source position (SCN/LSN/oplog) before snapshot ───────
    try:
        from app.source_check import get_source_check
        checker  = get_source_check(conn)
        pos_info = await checker.get_current_position()
        pos_type = pos_info.get("position_type", "unknown")
        pos_val  = pos_info.get("position_value", "unknown")
        await _write_log(session, pipeline.id, "capture", "INFO",
            f"[JOB START] Source position before initial load: "
            f"{pos_type}={pos_val} (captured at {pos_info.get('captured_at','')}). "
            f"CDC incremental will resume from this position after snapshot.")
    except Exception as pos_err:
        await _write_log(session, pipeline.id, "capture", "WARN",
            f"[JOB START] Could not capture source position: {pos_err}")

    await session.commit()

    # ── Build SQL ────────────────────────────────────────────────────────────
    if stype == "oracle":
        sql = build_oracle_capture_sql(pipeline, conn, tables, s)
    elif stype == "postgresql":
        sql = build_postgres_capture_sql(pipeline, conn, tables, s)
    else:
        sql = build_mongodb_capture_sql(pipeline, conn, tables, s)

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] Submitting to SQL Gateway: {len(sql)} chars, "
        f"gateway={FLINK_GW}")
    await session.commit()

    # ── Submit ───────────────────────────────────────────────────────────────
    job_id = await _submit_sql_via_gateway(sql, f"capture-{stype}-{pipeline.id}")

    await _write_log(session, pipeline.id, "capture", "INFO",
        f"[JOB START] Flink job submitted successfully: job_id={job_id} | "
        f"status=RUNNING | mode=direct_CDC_to_Doris | "
        f"source={stype}, tables={len(tables)}, parallelism={effective_par}")
    return job_id


async def start_apply_process(
    session: AsyncSession,
    pipeline: Pipeline,
    tables: list[PipelineTable],
    apply_label: str = "",
    extra_sources: Optional[list[tuple[str, list[PipelineTable]]]] = None,
) -> str:
    """Apply is now embedded in the capture job (direct CDC → Doris).
    Returns the existing capture job ID if running, else raises."""
    capture_job_id = pipeline.flink_job_id
    if capture_job_id and capture_job_id.startswith("capture:"):
        job_id = capture_job_id[8:]
        await _write_log(session, pipeline.id, "apply", "INFO",
                         f"Apply is embedded in capture job {job_id} (direct CDC → Doris)")
        return job_id
    raise RuntimeError(
        "Apply is embedded in the capture job. "
        "Start capture first via POST /process/{id}/capture/start"
    )
