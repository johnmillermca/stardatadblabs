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
import json
import logging
import os
import re
import threading
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Optional

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    Alert, Connection, FieldMap, Pipeline, PipelineSetting, PipelineTable, Savepoint, Setting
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
    # An EXECUTE STATEMENT SET BEGIN … END block holds several ';'-terminated INSERTs but must be
    # sent to the Gateway as ONE statement (one job); re-join the fragments up to its END.
    stmts: list[str] = []
    in_set = False
    for st in raw_parts:
        if not st:
            continue
        if in_set:
            stmts[-1] += ";\n" + st
            in_set = st.upper() != "END"
        else:
            stmts.append(st)
            in_set = st.upper().startswith("EXECUTE STATEMENT SET")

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
        if stmt.upper().lstrip().startswith(("INSERT", "EXECUTE STATEMENT SET")):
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
    # The job name is exactly the label with "cdc-" prefixed.  Match it EXACTLY: a substring match
    # also hits a sibling job (cdcdev_lob vs cdcdev_lob2, cdcdev_h vs cdcdev_h__hist).  A job that
    # restores from a savepoint spends a few seconds INITIALIZING, so poll for up to 60 s.
    if not job_id:
        job_name = job_label.replace("capture-", "cdc-capture-", 1)
        live_states = ("RUNNING", "CREATED", "INITIALIZING")
        for _ in range(12):
            await asyncio.sleep(5)
            try:
                jobs = await _flink_get("/jobs/overview")
                same_name = sorted(
                    [j for j in jobs.get("jobs", [])
                     if j.get("state") in live_states and j.get("name") == job_name],
                    key=lambda x: x.get("start-time", 0), reverse=True,
                )
                # Prefer a job that did NOT exist before our INSERT (the one we just started)
                fresh = [j for j in same_name if j.get("jid") not in jobs_snapshot_before]
                pick = (fresh or same_name or [None])[0]
                if pick:
                    job_id = pick["jid"]
                    log.info("Job ID from /jobs/overview (%s job %s): %s",
                             "new" if fresh else "existing", job_name, job_id)
                    break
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


# ─────────────────────────────────────────────────────────────────────────────
# Per-table job control — stop-with-savepoint / restore-from-savepoint
#
# Every table runs as its OWN Flink job (the SQL Gateway submits each INSERT as a
# separate job).  Stopping or starting one table therefore never has to touch the
# others, and a table can resume exactly where it stopped:
#
#   STOP  → Flink "stop with savepoint": the source offset (Oracle SCN / PG LSN /
#           Mongo resume token) and the Doris sink transactions are saved; the path is
#           recorded in the `savepoint` table under  <SAVEPOINT_DIR>/<pipeline>/<table>/.
#   START → the job is resubmitted with  SET 'execution.savepoint.path'  so the CDC
#           connector resumes from the saved offset: no initial snapshot, and every
#           INSERT / UPDATE / DELETE made while the table was stopped is replayed.
#           An initial snapshot only happens when there is no usable savepoint, when
#           the Doris table had to be (re)created, or when it is requested explicitly.
# ─────────────────────────────────────────────────────────────────────────────

SAVEPOINT_DIR = os.getenv("CDC_SAVEPOINT_DIR", "file:///opt/flink/savepoints")
_LIVE_JOB_STATES = ("RUNNING", "CREATED", "RESTARTING", "INITIALIZING", "RECONCILING")


def _slug(t: PipelineTable) -> str:
    """Stable, filesystem/job-name safe table identifier."""
    return re.sub(r"[^a-z0-9_]+", "_", t.collection_name.lower()).strip("_")


def _src_table_id(source_type: str, t: PipelineTable, role: str = "main") -> str:
    """Name of the Flink CDC source table generated for `t` (also shown in the job graph).

    role="hist" is the second job of a "current state + history" table; its source gets an
    `_h` suffix so the two jobs of one table can be told apart from the job graph."""
    st = source_type.lower()
    if st == "oracle":
        base = f"src_oracle_{t.source_database.upper()}_{t.collection_name.upper()}".lower()
    elif st == "postgresql":
        raw = t.collection_name
        schema, tbl = (raw.split(".", 1) if "." in raw else ("public", raw))
        base = f"src_pg_{schema}_{tbl}".lower()
    else:
        base = f"src_mongo_{t.source_database}_{t.collection_name}".lower()
    return base + ("_h" if role == "hist" else "")


def _job_prefix(pipeline: Pipeline) -> str:
    return f"cdc-capture-{pipeline.source_type.lower()}-{pipeline.id}"


async def table_jobs(pipeline: Pipeline, tables: list[PipelineTable],
                     states: tuple = _LIVE_JOB_STATES, role: str = "main") -> dict[int, dict]:
    """{table.id: {jid, state, name}} for the live Flink job of every table of this pipeline.

    The table is identified from the job graph (its CDC source vertex), not from the job
    name, so jobs submitted before per-table naming existed are mapped correctly too.
    """
    prefix = _job_prefix(pipeline)
    try:
        overview = (await _flink_get("/jobs/overview")).get("jobs", [])
    except Exception:
        return {}
    out: dict[int, dict] = {}
    for j in sorted(overview, key=lambda x: x.get("start-time", 0)):
        nm = j.get("name", "")
        if j.get("state") not in states or not (nm == prefix or nm.startswith(prefix + "-")):
            continue
        try:
            detail = await _flink_get(f"/jobs/{j['jid']}")
        except Exception:
            continue
        graph = " ".join(v.get("name", "") for v in detail.get("vertices", [])).lower()
        for t in tables:
            if f"source: {_src_table_id(pipeline.source_type, t, role)}[" in graph:
                out[t.id] = {"jid": j["jid"], "state": j["state"], "name": nm}
    return out


async def _wait_savepoint(job_id: str, trigger_id: str, timeout_s: int = 180) -> str:
    """Poll a savepoint trigger until it completes; returns the savepoint location."""
    deadline = asyncio.get_event_loop().time() + timeout_s
    while asyncio.get_event_loop().time() < deadline:
        r = await _flink_get(f"/jobs/{job_id}/savepoints/{trigger_id}")
        if (r.get("status") or {}).get("id") == "COMPLETED":
            op = r.get("operation") or {}
            if op.get("location"):
                return op["location"]
            raise RuntimeError(f"savepoint failed: {op.get('failure-cause') or r}")
        await asyncio.sleep(1)
    raise RuntimeError("savepoint timed out")


async def _wait_job_end(job_id: str, timeout_s: int = 60) -> str:
    """Wait until the job left RUNNING; returns the final state."""
    deadline = asyncio.get_event_loop().time() + timeout_s
    state = "RUNNING"
    while asyncio.get_event_loop().time() < deadline:
        try:
            state = (await _flink_get(f"/jobs/{job_id}")).get("state", "")
        except Exception:
            return "GONE"
        if state not in ("RUNNING", "CANCELLING", "RESTARTING", "FAILING"):
            return state
        await asyncio.sleep(1)
    return state


async def _stop_job_with_savepoint(job_id: str, target_dir: str) -> tuple[Optional[str], str]:
    """Stop one job and return (savepoint_location | None, method).

    1. stop-with-savepoint  — graceful: sources stop, sink transactions are committed.
    2. savepoint + cancel   — fallback when the sources do not support a graceful stop.
    3. cancel               — last resort; the caller records that no savepoint exists,
                              so the next start is an explicit, logged initial snapshot.
    """
    try:
        r = await _flink_post(f"/jobs/{job_id}/stop", {"targetDirectory": target_dir, "drain": False})
        loc = await _wait_savepoint(job_id, r["request-id"])
        await _wait_job_end(job_id)
        return loc, "stop-with-savepoint"
    except Exception as e:
        log.warning("stop-with-savepoint failed for job %s: %s", job_id, e)
    try:
        r = await _flink_post(f"/jobs/{job_id}/savepoints",
                              {"target-directory": target_dir, "cancel-job": True})
        loc = await _wait_savepoint(job_id, r["request-id"])
        await _wait_job_end(job_id)
        return loc, "savepoint+cancel"
    except Exception as e:
        log.warning("savepoint+cancel failed for job %s: %s", job_id, e)
    await _cancel_flink_job(job_id)
    await _wait_job_end(job_id)
    return None, "cancel (no savepoint)"


def _role_slug(t: PipelineTable, role: str = "main") -> str:
    return _slug(t) + ("__hist" if role == "hist" else "")


def _sp_marker(pipeline: Pipeline, t: PipelineTable, role: str = "main") -> str:
    """Path recorded when a table has NO usable savepoint (same layout as a real one)."""
    return f"none:/{pipeline.id}/{_role_slug(t, role)}/savepoint-none"


async def latest_table_savepoint(session: AsyncSession, pipeline: Pipeline,
                                 t: PipelineTable, role: str = "main") -> Optional[str]:
    """Newest recorded savepoint for this table, or None if the newest record is a 'none' marker."""
    slug, pid = _role_slug(t, role), str(pipeline.id)
    rows = (await session.execute(
        select(Savepoint).where(Savepoint.pipeline_id == pipeline.id).order_by(Savepoint.id.desc()).limit(500)
    )).scalars().all()
    for r in rows:
        parts = r.path.rstrip("/").split("/")
        if len(parts) >= 3 and parts[-2] == slug and parts[-3] == pid:
            return None if r.path.startswith("none:") else r.path
    return None


async def all_table_jobs(pipeline: Pipeline, tables: list[PipelineTable]) -> list[dict]:
    """Every live Flink job of `tables` — the main job and, for "current state + history"
    tables, the history job — as [{jid, state, name, table_id, role}]."""
    out = []
    for role in ("main", "hist"):
        for tid, j in (await table_jobs(pipeline, tables, role=role)).items():
            out.append({**j, "table_id": tid, "role": role})
    return out


async def stop_table_jobs(session: AsyncSession, pipeline: Pipeline,
                          tables: list[PipelineTable]) -> list[dict]:
    """Stop ONLY the jobs of `tables`, each with a savepoint, and record the savepoint paths.

    A table in "current state + history" mode has two jobs; both are stopped.  The result
    lists the main job of every table first (same order as `tables`), then the history jobs."""
    jobs = {"main": await table_jobs(pipeline, tables),
            "hist": await table_jobs(pipeline, tables, role="hist")}

    async def _one(t: PipelineTable, role: str) -> dict:
        j = jobs[role].get(t.id)
        label = t.collection_name + (" (history)" if role == "hist" else "")
        if not j:
            return {"table": label, "stopped": False, "reason": "no running Flink job", "role": role}
        target = f"{SAVEPOINT_DIR}/{pipeline.id}/{_role_slug(t, role)}"
        loc, how = await _stop_job_with_savepoint(j["jid"], target)
        return {"table": label, "stopped": True, "job_id": j["jid"], "role": role,
                "savepoint": loc, "method": how, "_t": t}

    work = [(t, "main") for t in tables] + [(t, "hist") for t in tables if t.id in jobs["hist"]]
    results = await asyncio.gather(*[_one(t, role) for t, role in work])
    for r in results:
        t = r.pop("_t", None)
        if t is not None:
            session.add(Savepoint(pipeline_id=pipeline.id, sp_type="stop" if r["savepoint"] else "none",
                                  path=r["savepoint"] or _sp_marker(pipeline, t, r["role"])))
    await session.commit()
    return list(results)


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

def _job_header(pipeline: Pipeline, source_type: str, s: dict[str, str],
                job_suffix: str = "", restore_path: Optional[str] = None) -> list[str]:
    """SET statements shared by all direct-to-Doris CDC jobs.
    All values read dynamically from pipeline settings (s).

    job_suffix   → one Flink job per table is named cdc-capture-<type>-<id>-<table>
    restore_path → Flink savepoint to resume from (source offset + sink state are restored,
                   so the connector does NOT re-run the initial snapshot)
    """
    chk_ms      = int(float(s.get("checkpoint_interval_s", "30"))) * 1000
    chk_timeout = chk_ms * 4           # timeout = 4× interval, minimum 120 s
    par         = s.get("parallelism", "2")
    max_backoff = s.get("max_restart_backoff_s", "600")
    name        = f"cdc-capture-{source_type.lower()}-{pipeline.id}" + (f"-{job_suffix}" if job_suffix else "")
    header = [
        f"-- StarData CDC: {source_type.upper()} → Doris  (direct, no staging)",
        f"-- Pipeline: {pipeline.name}  id={pipeline.id}",
        f"-- Generated: {datetime.utcnow().isoformat()}Z",
        f"-- Start: {'RESTORE from savepoint ' + restore_path if restore_path else 'INITIAL snapshot then CDC'}",
        "",
        f"SET 'pipeline.name' = '{name}';",
        f"SET 'parallelism.default' = '{par}';",
        f"SET 'execution.checkpointing.interval' = '{chk_ms}';",
        "SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';",
        f"SET 'execution.checkpointing.timeout' = '{max(chk_timeout, 120000)}';",
        "SET 'restart-strategy.type' = 'exponential-delay';",
        "SET 'restart-strategy.exponential-delay.initial-backoff' = '5s';",
        f"SET 'restart-strategy.exponential-delay.max-backoff' = '{max_backoff}s';",
    ]
    if restore_path:
        header += [f"SET 'execution.savepoint.path' = '{restore_path}';",
                   "SET 'execution.savepoint.ignore-unclaimed-state' = 'false';"]
    return header + [""]


def _doris_sink_with(doris_db: str, doris_tbl: str, s: dict[str, str],
                     extra: Optional[list[str]] = None) -> list[str]:
    """WITH-clause for the Doris sink table (flink-doris-connector 26.3.0).

    sink.enable-delete=true: flink-doris-connector reads RowKind from the
    Flink changelog stream (INSERT/UPDATE_BEFORE/UPDATE_AFTER/DELETE) and
    translates it to Doris StreamLoad __DORIS_DELETE_SIGN__ automatically (UNIQUE KEY
    tables only).  `extra` carries the stream-load options that re-map that sign into
    the delete-flag / change-log columns (see _sink_props).

    All values are read dynamically from pipeline settings (s).
    sink.buffer-flush.max-rows is clamped to the connector minimum of 10000.
    """
    flush_ms    = s.get("sink_flush_interval_ms", "5000")
    max_retries = s.get("sink_max_retries", "3")
    # Read from settings; flink-doris-connector enforces >= 10000 rows, >= 10485760 bytes
    max_rows    = max(int(s.get("sink_flush_max_rows",  "10000")),   10000)
    max_bytes   = max(int(s.get("sink_flush_max_bytes", "10485760")), 10485760)
    lines = [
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
    if extra:
        lines[-1] += ","
        lines += [x + "," for x in extra[:-1]] + [extra[-1]]
    return lines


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
                              tables: list[PipelineTable], s: dict[str, str],
                              schemas: dict, job_suffix: str = "",
                              restore_path: Optional[str] = None,
                              role: str = "main") -> str:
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

    lines = _job_header(pipeline, "oracle", s, job_suffix, restore_path)

    for t in tables:
        schema    = t.source_database.upper()
        tbl       = t.collection_name.upper()
        _tg       = _target_for(schemas[t.id], role)
        doris_db, doris_tbl = _tg["db"], _tg["tbl"]
        src_id    = _src_table_id("oracle", t, role)
        sink_id   = f"sink_doris_oracle_{schema}_{tbl}".lower()

        # Snapshot chunk size / chunk key: use per-table values if set; otherwise
        # omit so the connector auto-sizes based on the detected PK range.
        # CLOB/NCLOB columns are only read when LOB support is on; unchanged LOBs of an
        # UPDATE then arrive as a placeholder, which the generated SELECT turns into NULL.
        # With LOB support on, Flink CDC 3.0.1's snapshot backfill starts LogMiner at SCN 0
        # (ORA-01291 missing log file) — the backfill is skipped; the stream still starts
        # from the snapshot's watermark and the Doris sink upserts by key.
        chunk_opts = _chunk_opts(t) + (["  'debezium.lob.enabled'                  = 'true',",
                                        "  'scan.incremental.snapshot.backfill.skip' = 'true',"]
                                       if schemas[t.id].get("has_lob") else [])

        lines += [
            f"-- ── {schema}.{tbl} → {doris_db}.{doris_tbl} ──────────────────────",
            f"-- params: heartbeat={heartbeat}ms batch={batch_size} fetch={fetch_size} strategy={strategy} buf={buf_type}",
            f"CREATE TABLE `{src_id}` (",
            # Real source columns (read live from ALL_TAB_COLUMNS). RowKind comes via the
            # Flink changelog stream; the sink turns it into Doris delete-sign automatically.
            _flink_src_columns(schemas[t.id], with_pk=True, op_meta=_tg["kind"] == "event"),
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
        ] + _sink_block(schemas[t.id], role, src_id, sink_id, s)

    return "\n".join(lines)


# ── PostgreSQL ────────────────────────────────────────────────────────────────

def build_postgres_capture_sql(pipeline: Pipeline, conn: Connection,
                                tables: list[PipelineTable], s: dict[str, str],
                                schemas: dict, job_suffix: str = "",
                                restore_path: Optional[str] = None,
                              role: str = "main") -> str:
    """PostgreSQL WAL (Debezium) → Doris StreamLoad, one job.

    Parameters used (all from settings dict s):
      heartbeat_s         → debezium.heartbeat.interval.ms
      poll_max_batch_size → debezium.max.batch.size
      snapshot_fetch_size → scan.snapshot.fetch.size
    """
    heartbeat  = int(float(s.get("heartbeat_s", "30"))) * 1000
    batch_size = s.get("poll_max_batch_size", "2048")
    fetch_size = s.get("snapshot_fetch_size", "1024")

    lines = _job_header(pipeline, "postgresql", s, job_suffix, restore_path)

    for t in tables:
        raw         = t.collection_name
        schema, tbl = (raw.split(".", 1) if "." in raw else ("public", raw))
        # Slot name: max 63 chars, letters/digits/underscore only
        slot_base   = f"stardata_{pipeline.name.lower().replace('-','_').replace('.','_')}_{schema}_{tbl}"
        slot        = "".join(c if c.isalnum() or c == "_" else "_" for c in slot_base)[:63]
        chunk_opts  = _chunk_opts(t, enable_incremental=True)
        _tg       = _target_for(schemas[t.id], role)
        doris_db, doris_tbl = _tg["db"], _tg["tbl"]
        src_id      = _src_table_id("postgresql", t, role)
        sink_id     = f"sink_doris_pg_{schema}_{tbl}".lower()

        lines += [
            f"-- ── {schema}.{tbl} → {doris_db}.{doris_tbl} ──────────────────────",
            f"-- params: heartbeat={heartbeat}ms batch={batch_size} fetch={fetch_size} slot={slot}",
            f"CREATE TABLE `{src_id}` (",
            # Real source columns (read live from information_schema). RowKind via changelog.
            _flink_src_columns(schemas[t.id], with_pk=True, op_meta=_tg["kind"] == "event"),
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
            # decoderbufs (the connector default) is not installed in the source PostgreSQL;
            # pgoutput is built in since PostgreSQL 10.
            f"  'decoding.plugin.name'            = 'pgoutput',",
            # Debezium's default publication (dbz_publication) is shared and fixed at first
            # creation, so tables added later are never published. One publication per
            # table (named after its slot), auto-created for exactly that table.
            f"  'debezium.publication.name'       = '{slot}',",
            f"  'debezium.publication.autocreate.mode' = 'filtered',",
            f"  'debezium.heartbeat.interval.ms'  = '{heartbeat}',",
            f"  'debezium.max.batch.size'         = '{batch_size}',",
            f"  'scan.snapshot.fetch.size'        = '{fetch_size}',",
        ] + chunk_opts + [
            f"  'scan.startup.mode'               = 'initial'",
            f");",
            "",
        ] + _sink_block(schemas[t.id], role, src_id, sink_id, s)

    return "\n".join(lines)


# ── MongoDB ───────────────────────────────────────────────────────────────────

def build_mongodb_capture_sql(pipeline: Pipeline, conn: Connection,
                               tables: list[PipelineTable], s: dict[str, str],
                               schemas: dict, job_suffix: str = "",
                               restore_path: Optional[str] = None,
                              role: str = "main") -> str:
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

    lines = _job_header(pipeline, "mongodb", s, job_suffix, restore_path)

    for t in tables:
        db        = t.source_database
        col       = t.collection_name
        _tg       = _target_for(schemas[t.id], role)
        doris_db, doris_tbl = _tg["db"], _tg["tbl"]
        src_id    = _src_table_id("mongodb", t, role)
        sink_id   = f"sink_doris_mongo_{db}_{col}".lower()

        lines += [
            f"-- ── {db}.{col} → {doris_db}.{doris_tbl} ───────────────────────────",
            f"-- params: heartbeat={heartbeat_ms}ms batch={batch_size} chunk={chunk_mb}MB full_changelog={full_changelog}",
            f"CREATE TABLE `{src_id}` (",
            # Document fields discovered by sampling. mongodb-cdc 3.0.1 requires the
            # PRIMARY KEY (_id) to be declared — _schema always puts _id first as the key.
            _flink_src_columns(schemas[t.id], with_pk=True, op_meta=_tg["kind"] == "event"),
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
        ] + _sink_block(schemas[t.id], role, src_id, sink_id, s)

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
# Dynamic schema discovery, type mapping and Doris DDL
#
# Everything here is derived live from the SOURCE table (no hard-coded tables or
# columns).  Doris tables are plain UNIQUE-KEY tables — the Stardata iceberg
# customisation (stardata.table_type) is never used.
#
# The patched StarData FE always injects `created_at` and makes it part of the
# UNIQUE KEY.  To keep UPDATE/DELETE correct the column is declared explicitly
# with a constant default, so a row's key (pk…, created_at) never changes between
# change events.  If the source already has a datetime `created_at` it is used.
# ─────────────────────────────────────────────────────────────────────────────

_ID_RE        = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CREATED_AT   = "created_at"
_CREATED_DEF  = "1970-01-01 00:00:00"
_KEY_OK       = ("TINYINT", "SMALLINT", "INT", "BIGINT", "LARGEINT", "DECIMAL",
                 "VARCHAR", "CHAR", "DATE", "DATETIME", "BOOLEAN")
_MAX_NOPK_KEY = 20


def _dec(p, s) -> tuple[str, str]:
    p = max(1, min(int(p), 38))
    s = max(0, min(int(s or 0), p))
    t = f"DECIMAL({p},{s})"
    return t, t


def _vc(n) -> str:
    n = int(n) if n else 255
    return f"VARCHAR({max(1, min(n * 4, 65533))})"


def _map_column(stype: str, c: dict) -> Optional[tuple[str, str]]:
    """Source column → (flink_type, doris_type); None = unsupported (skipped)."""
    dt = (c.get("data_type") or "").strip().upper()
    p, sc, ln = c.get("precision"), c.get("scale"), c.get("char_len")

    if stype == "oracle":
        if dt == "NUMBER":
            if p is None and sc is None:
                return _dec(38, 10)
            p = p or 38
            if (sc or 0) <= 0 and p <= 18:
                return "BIGINT", "BIGINT"
            return _dec(p, max(sc or 0, 0))
        if dt in ("VARCHAR2", "NVARCHAR2", "VARCHAR", "CHAR", "NCHAR"):
            return "STRING", _vc(ln)
        if dt in ("CLOB", "NCLOB", "LONG"):
            return "STRING", "STRING"
        if dt in ("FLOAT", "BINARY_DOUBLE", "DOUBLE PRECISION"):
            return "DOUBLE", "DOUBLE"
        if dt in ("BINARY_FLOAT", "REAL"):
            return "FLOAT", "FLOAT"
        if dt == "DATE":
            return "TIMESTAMP(0)", "DATETIME(0)"
        m = re.match(r"^TIMESTAMP(?:\((\d)\))?( WITH (?:LOCAL )?TIME ZONE)?$", dt)
        if m:
            n = min(int(m.group(1) or 6), 6)
            return (f"TIMESTAMP_LTZ({n})" if m.group(2) else f"TIMESTAMP({n})"), f"DATETIME({n})"
        return None

    if stype == "postgresql":
        if dt == "BIGINT":            return "BIGINT", "BIGINT"
        if dt == "INTEGER":           return "INT", "INT"
        if dt == "SMALLINT":          return "SMALLINT", "SMALLINT"
        if dt in ("NUMERIC", "DECIMAL"):
            return _dec(38, 10) if p is None else _dec(p, sc)
        if dt == "REAL":              return "FLOAT", "FLOAT"
        if dt == "DOUBLE PRECISION":  return "DOUBLE", "DOUBLE"
        if dt == "BOOLEAN":           return "BOOLEAN", "BOOLEAN"
        if dt in ("CHARACTER VARYING", "CHARACTER"):
            return "STRING", (_vc(ln) if ln else "STRING")
        if dt in ("TEXT", "UUID", "JSON", "JSONB", "CITEXT"):
            return "STRING", "STRING"
        if dt == "DATE":             return "DATE", "DATE"
        if dt.startswith("TIMESTAMP"):
            n = min(int(p) if p is not None else 6, 6)
            return (f"TIMESTAMP_LTZ({n})" if "WITH TIME ZONE" in dt else f"TIMESTAMP({n})"), f"DATETIME({n})"
        return None

    # mongodb — types come from sampling, e.g. "int,float" / "ObjectId" / "dict"
    ts = {x.strip() for x in dt.replace("OBJECTID", "ObjectId").split(",") if x.strip()}
    ts = {x for x in ts if x.upper() != "NONETYPE"}
    low = {x.lower() for x in ts}
    if not low:                          return "STRING", "STRING"
    if low == {"objectid"}:              return "STRING", "VARCHAR(24)"
    if low <= {"int", "int64"}:          return "BIGINT", "BIGINT"
    if low <= {"int", "int64", "float"}: return "DOUBLE", "DOUBLE"
    if low == {"bool"}:                  return "BOOLEAN", "BOOLEAN"
    if low == {"datetime"}:              return "TIMESTAMP_LTZ(3)", "DATETIME(3)"
    if low == {"decimal128"}:            return _dec(38, 10)
    return "STRING", "STRING"            # str / dict / list / mixed


def build_table_schema(stype: str, raw_cols: list[dict]) -> dict:
    """Typed schema used for BOTH the Flink SQL and the Doris DDL."""
    cols, skipped = [], []
    for c in raw_cols:
        name = c["name"]
        m = _map_column(stype, c) if _ID_RE.match(name or "") else None
        if m is None:
            skipped.append(name)
            continue
        cols.append({"name": name, "flink": m[0], "doris": m[1],
                     "lob": stype == "oracle" and (c.get("data_type") or "").strip().upper() in ("CLOB", "NCLOB", "LONG"),
                     "nullable": bool(c.get("nullable", True)),
                     "key": bool(c.get("key")), "key_pos": c.get("key_pos") or 0})

    # A source `created_at` is only usable if it is a datetime; otherwise the
    # StarData-injected column wins and the source column is skipped.
    ca = next((c for c in cols if c["name"].lower() == _CREATED_AT), None)
    if ca and not ca["doris"].startswith("DATETIME"):
        cols.remove(ca)
        skipped.append(ca["name"])
        ca = None

    pk = [c for c in sorted((c for c in cols if c["key"]), key=lambda x: x["key_pos"])]
    if not pk:   # no primary key → key on every key-eligible column (unique row identity)
        pk = [c for c in cols if c["doris"].split("(")[0] in _KEY_OK
              and c is not ca][:_MAX_NOPK_KEY]
        if not pk:
            raise ValueError("source table has no primary key and no key-eligible column")
    for c in pk:   # keys cannot be STRING in Doris
        if c["doris"] == "STRING":
            c["doris"] = "VARCHAR(512)"
        c["nullable"] = False
    return {"columns": cols, "pk": [c["name"] for c in pk], "skipped": skipped,
            "created_at": ca["name"] if ca else None,
            "has_lob": any(c["flink"] == "STRING" and c["doris"] == "STRING" for c in cols)}


def _flink_src_columns(schema: dict, with_pk: bool = True, op_meta: bool = False) -> str:
    """Flink source columns.  op_meta adds `_cdc_op`, the patched CDC connectors' op_type metadata
    ('I' insert / snapshot read, 'U' update, 'D' delete) that the history write mode stores."""
    lines = []
    for c in schema["columns"]:
        nn = " NOT NULL" if c["name"] in schema["pk"] else ""
        lines.append(f"  `{c['name']}` {c['flink']}{nn}")
    if op_meta:
        lines.append("  `_cdc_op` STRING METADATA FROM 'op_type' VIRTUAL")
    if with_pk and schema["pk"]:
        lines.append("  PRIMARY KEY (" + ", ".join(f"`{k}`" for k in schema["pk"]) + ") NOT ENFORCED")
    return ",\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Field rules, write modes and delete handling
#
# Everything the wizard / table page lets the user choose is stored in the CDC database
# (field_map.lands_as per column, pipeline_table.write_mode / delete_mode /
# new_field_policy) and applied HERE every time a job is generated or a Doris table is
# synced — nothing is hard-coded per table.
#
# Per-field landing rules (field_map.lands_as):
#   column       replicate the column unchanged
#   json_column  Doris VARIANT; text that is not valid JSON is stored as a JSON string
#   mask_hash    SHA-256 hex digest (VARCHAR(64)); the original value never reaches Doris
#   mask_last4   all but the last 4 characters replaced by '*'
#   exclude      not read, not sent, no Doris column
#   extra        folded into the `_extra` VARIANT column (JSON object name → value)
#   pending      new field held for a decision (not replicated, an alert is open)
# Key columns (and the created_at key part) are always `column`.
#
# Write modes (pipeline_table.write_mode):
#   current_state          one row per source row (Doris UNIQUE KEY table, updated in place)
#   current_state_history  the same + a second job keeping <table>_cdc_history (every change)
#   append_every_change    only the change log: every change is a new row
# Change-log tables carry  _cdc_event_id, _cdc_op ('U' insert/update, 'D' delete), _cdc_ts.
#
# Deletes (pipeline_table.delete_mode), for tables that keep a current state:
#   mark_deleted     row stays, _cdc_deleted=1 and _cdc_deleted_at set
#   ignore_deletes   delete events are dropped, the row stays untouched
#   delete_in_doris  (legacy) the row is removed from Doris
# ─────────────────────────────────────────────────────────────────────────────

LANDS_AS = ("column", "json_column", "mask_hash", "mask_last4", "exclude", "extra", "pending")
_LOB_PLACEHOLDER = "__debezium_unavailable_value"
SENSITIVE_WORDS = ("email", "phone", "ssn", "password", "secret", "token", "card", "dob", "birth")
_NUMERIC_FLINK = ("BIGINT", "INT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "BOOLEAN")


def is_sensitive_name(name: str) -> bool:
    n = (name or "").lower()
    return any(w in n for w in SENSITIVE_WORDS)


def norm_write_mode(wm: Optional[str]) -> str:
    wm = (wm or "").lower()
    return wm if wm in ("current_state", "current_state_history", "append_every_change") else "current_state"


def norm_delete_mode(dm: Optional[str]) -> str:
    """→ 'mark' | 'ignore' | 'hard' (legacy 'delete' / 'delete_in_doris')."""
    dm = (dm or "").lower()
    if dm in ("delete", "delete_in_doris"):
        return "hard"
    return "ignore" if dm == "ignore_deletes" else "mark"


def _doris_names_st(stype: str, t: PipelineTable) -> tuple[str, str]:
    src = t.source_database
    return (t.doris_db or _doris_db(stype, src),
            t.doris_table or t.collection_name.lower().replace("public.", "").replace(".", "_"))


def table_targets(stype: str, t: PipelineTable) -> list[dict]:
    """The Doris tables (one Flink job each) a source table feeds, from its write mode."""
    db, tbl = _doris_names_st(stype, t)
    wm, dm = norm_write_mode(t.write_mode), norm_delete_mode(t.delete_mode)
    if wm == "append_every_change":
        return [{"role": "main", "db": db, "tbl": tbl, "kind": "event", "deletes": None}]
    out = [{"role": "main", "db": db, "tbl": tbl, "kind": "current", "deletes": dm}]
    if wm == "current_state_history":
        out.append({"role": "hist", "db": db, "tbl": f"{tbl}_cdc_history", "kind": "event", "deletes": None})
    return out


def _out_col(c: dict, rule: str, created_at: Optional[str]) -> dict:
    """One replicated column: its Flink SELECT expression and its Flink / Doris types."""
    q = f"`{c['name']}`"
    src = f"NULLIF({q}, '{_LOB_PLACEHOLDER}')" if c.get("lob") else q
    s = src if c["flink"] == "STRING" else f"CAST({src} AS STRING)"
    o = {"name": c["name"], "rule": rule, "key": bool(c.get("key")), "nullable": c["nullable"]}
    if rule == "json_column":
        o.update(expr=f"CASE WHEN {s} IS NULL THEN CAST(NULL AS STRING) WHEN {s} IS JSON THEN {s} "
                      f"ELSE JSON_STRING({s}) END", flink="STRING", doris="VARIANT")
    elif rule == "mask_hash":
        o.update(expr=f"SHA2({s}, 256)", flink="STRING", doris="VARCHAR(64)")
    elif rule == "mask_last4":
        o.update(expr=(f"CASE WHEN {s} IS NULL THEN CAST(NULL AS STRING) "
                       f"WHEN CHAR_LENGTH({s}) <= 4 THEN REPEAT('*', CHAR_LENGTH({s})) "
                       f"ELSE CONCAT(REPEAT('*', CHAR_LENGTH({s}) - 4), SUBSTRING({s} FROM CHAR_LENGTH({s}) - 3)) END"),
                 flink="STRING",
                 doris=c["doris"] if (c["doris"].startswith("VARCHAR") or c["doris"] == "STRING") else "VARCHAR(512)")
    else:
        expr = src
        if c["name"] == created_at and c["nullable"]:
            expr = f"COALESCE({q}, CAST('{_CREATED_DEF}' AS {c['flink']}))"
        o.update(expr=expr, flink=c["flink"], doris=c["doris"])
    o["lob"] = bool(c.get("lob"))
    return o


def effective_schema(raw: dict, rules: dict, t: PipelineTable, stype: str) -> dict:
    """Apply the user's field rules to a raw source schema (build_table_schema output).

    `columns` = what the Flink SOURCE reads (excluded / held columns are not read at all),
    `out`     = what is written (expression + Flink type + Doris type per Doris column),
    `all_columns` = every source column, `rules` = the rule applied to each.
    """
    rl = {str(k).lower(): v for k, v in (rules or {}).items()}
    pk, ca = set(raw["pk"]), raw["created_at"]
    kept, out, extra, applied = [], [], [], {}
    for c in raw["columns"]:
        r = rl.get(c["name"].lower(), "column")
        if r not in LANDS_AS or c["name"] in pk or c["name"] == ca:
            r = "column"
        applied[c["name"]] = r
        if r in ("exclude", "pending"):
            continue
        kept.append(c)
        if r == "extra":
            extra.append(c)
        else:
            out.append(_out_col(c, r, ca))
    if extra:
        parts = []
        for c in extra:
            v = f"`{c['name']}`"
            if c.get("lob"):
                v = f"NULLIF({v}, '{_LOB_PLACEHOLDER}')"
            if c["flink"].split("(")[0] not in _NUMERIC_FLINK and c["flink"] != "STRING":
                v = f"CAST({v} AS STRING)"
            parts.append(f"KEY '{c['name']}' VALUE {v}")
        out.append({"name": "_extra", "rule": "extra", "key": False, "nullable": True, "flink": "STRING",
                    "doris": "VARIANT", "expr": "JSON_OBJECT(" + ", ".join(parts) + " ABSENT ON NULL)"})
    sch = {**raw, "columns": kept, "out": out, "extra": [c["name"] for c in extra],
           "all_columns": raw["columns"], "rules": applied,
           "targets": table_targets(stype, t)}
    sch["has_lob"] = any(c.get("lob") for c in kept)
    return sch


def _flink_sink_columns(schema: dict) -> str:
    return ",\n".join(f"  `{o['name']}` {o['flink']}{' NOT NULL' if o['key'] else ''}" for o in schema["out"])


def _flink_select_list(schema: dict) -> str:
    return ", ".join(o["expr"] for o in schema["out"])


def _sink_props(schema: dict, target: dict, partial: Optional[str] = None) -> list[str]:
    """Extra Doris-sink options that implement the delete handling / change-log columns.

    flink-doris-connector sends every row as JSON plus `__DORIS_DELETE_SIGN__` (1 for a delete)
    — but only for UNIQUE KEY tables.  These options re-map that sign inside the Doris
    stream load: `jsonpaths` names the JSON fields, `columns` turns the sign into the
    columns the user asked for and neutralises the real delete, `where` drops rows.

    partial: None = whole-row load; "main" = partial-column load of everything but the LOB
    columns (so a LOB value already in Doris is never touched); "lob" = partial-column load of
    the key + one LOB column only (carries no delete handling)."""
    kind, dm = target["kind"], target.get("deletes")
    if kind == "current" and dm == "hard" and not partial:
        return []   # standard replication: the connector's own delete sign removes the row
    names = [o["name"] for o in schema["out"]]
    cols = names + ["__cdc_sign"]
    where = None
    if partial == "lob":
        cols += ["__DORIS_DELETE_SIGN__=0"]
    elif kind == "event":
        # `_cdc_op` (I / U / D) is a real column of the event stream — the source's op_type metadata
        cols += ["__DORIS_DELETE_SIGN__=0", "_cdc_event_id=uuid()", "_cdc_ts=now()"]
    elif dm == "mark":
        cols += ["__DORIS_DELETE_SIGN__=0", "_cdc_deleted=__cdc_sign",
                 "_cdc_deleted_at=if(__cdc_sign='1',now(),null)"]
    elif dm == "hard":   # standard replication of a table with LOB columns (partial-column load)
        cols += ["__DORIS_DELETE_SIGN__=__cdc_sign"]
    else:   # ignore deletes: the filter only sees mapped table columns, so carry the sign in the hidden one
        cols += ["__DORIS_DELETE_SIGN__=__cdc_sign"]
        where = "__DORIS_DELETE_SIGN__=0"
    props = {"sink.properties.jsonpaths": json.dumps(["$." + n for n in names] + ["$.__DORIS_DELETE_SIGN__"],
                                                     separators=(",", ":")),
             "sink.properties.columns": ",".join(cols),
             "sink.properties.hidden_columns": "__DORIS_DELETE_SIGN__"}
    if where:
        props["sink.properties.where"] = where
    if partial:
        props["sink.properties.partial_columns"] = "true"
        if not schema["created_at"]:   # the injected key part must be named in a partial load
            props["sink.properties.columns"] += f",{_CREATED_AT}='{_CREATED_DEF}'"
    return [f"  '{k}' = '{v.replace(chr(39), chr(39) * 2)}'" for k, v in props.items()]


def _target_for(schema: dict, role: str) -> dict:
    return next((x for x in schema["targets"] if x["role"] == role), schema["targets"][0])


def _sink_block(schema: dict, role: str, src_id: str, sink_id: str, s: dict[str, str]) -> list[str]:
    """CREATE TABLE <doris sink> + INSERT … SELECT for one target of one source table.

    A current-state table with CLOB columns gets one sink per CLOB column plus one for the rest,
    all in one job.  Oracle LogMiner does not log a LOB an UPDATE did not touch, so such an
    event carries only a placeholder; a whole-row load would overwrite the stored value with
    NULL.  Instead the main sink loads every column EXCEPT the LOBs (partial-column update)
    and each LOB sink loads key + that LOB only, and only for events that really carry it."""
    tg = _target_for(schema, role)
    lobs = [o for o in schema["out"] if o.get("lob")]
    if tg["kind"] == "event":   # history rows carry the operation flag read from the source
        schema = {**schema, "out": schema["out"] + [{"name": "_cdc_op", "expr": "`_cdc_op`", "flink": "STRING",
                                                      "key": False, "rule": "sys"}]}
    if lobs and tg["kind"] == "current" and tg.get("deletes") in ("mark", "ignore", "hard"):
        key_names = set(schema["pk"]) | ({schema["created_at"]} if schema["created_at"] else set())
        keys = [o for o in schema["out"] if o["name"] in key_names]
        main = {**schema, "out": [o for o in schema["out"] if not o.get("lob")]}
        lines: list[str] = []
        inserts: list[str] = []
        parts = [(sink_id, main, "main", None)] + [
            (f"{sink_id}_lob{i}", {**schema, "out": keys + [o]}, "lob",
             f"(`{o['name']}` IS NULL OR `{o['name']}` <> '{_LOB_PLACEHOLDER}')")
            for i, o in enumerate(lobs)]
        for sid, sch, kind_, flt in parts:
            lines += [f"CREATE TABLE `{sid}` (", _flink_sink_columns(sch), f") WITH ("] + \
                     _doris_sink_with(tg["db"], tg["tbl"], s, _sink_props(sch, tg, kind_)) + [");", ""]
            inserts.append(f"INSERT INTO `{sid}` SELECT {_flink_select_list(sch)} FROM `{src_id}`"
                           + (f" WHERE {flt}" if flt else "") + ";")
        return lines + ["EXECUTE STATEMENT SET BEGIN"] + inserts + ["END;", ""]
    return [
        f"CREATE TABLE `{sink_id}` (",
        _flink_sink_columns(schema),
        f") WITH (",
    ] + _doris_sink_with(tg["db"], tg["tbl"], s, _sink_props(schema, tg)) + [
        f");",
        "",
        f"INSERT INTO `{sink_id}`",
        f"  SELECT {_flink_select_list(schema)}",
        f"  FROM `{src_id}`;",
        "",
    ]


# ── Doris layout of a target ─────────────────────────────────────────────────

def _target_columns(schema: dict, target: dict) -> tuple[list[dict], list[str]]:
    """Ordered Doris columns [{name, type, notnull, default, rule}] and the UNIQUE KEY columns."""
    by = {o["name"]: o for o in schema["out"]}
    pk, ca = schema["pk"], schema["created_at"]
    event = target["kind"] == "event"
    cols: list[dict] = []

    def add(name, typ, notnull=False, default=None, rule="column"):
        cols.append({"name": name, "type": typ, "notnull": notnull, "default": default, "rule": rule})

    if event:
        add("_cdc_event_id", "VARCHAR(36)", True, rule="sys")
    else:
        for k in pk:
            add(k, by[k]["doris"], True)
    if ca:
        if event or ca not in pk:
            add(ca, by[ca]["doris"], True)
    else:
        add(_CREATED_AT, "DATETIME", True, f"'{_CREATED_DEF}'", "sys")
    placed = {c["name"] for c in cols}
    for o in schema["out"]:
        if o["name"] not in placed:
            add(o["name"], o["doris"], False, rule=o["rule"])
    if event:
        add("_cdc_op", "VARCHAR(1)", rule="sys")
        add("_cdc_ts", "DATETIME", rule="sys")
        keys = ["_cdc_event_id", ca or _CREATED_AT]
    else:
        if target.get("deletes") == "mark":
            add("_cdc_deleted", "TINYINT", False, "'0'", "sys")
            add("_cdc_deleted_at", "DATETIME", rule="sys")
        keys = list(pk) + ([ca or _CREATED_AT] if (ca or _CREATED_AT) not in pk else [])
    return cols, keys


def target_layout(schema: dict, target: dict) -> dict:
    """{column: 'type|rule'} + '__kind' — compared against what was last applied to Doris."""
    cols, keys = _target_columns(schema, target)
    lay = {c["name"].lower(): f"{c['type']}|{c['rule']}" for c in cols}
    lay["__kind"] = f"{target['kind']}:{','.join(k.lower() for k in keys)}"
    # What the source had and what _extra held when this layout was applied: lets a later change
    # tell "column the user already chose to keep or skip, now replicated / now in _extra" (old rows
    # need a reload) from "column that just appeared or was held" (old rows legitimately have no value).
    rl = schema.get("rules", {})
    lay["__src"] = ",".join(sorted(c["name"].lower() for c in schema.get("all_columns", [])
                                   if rl.get(c["name"]) != "pending"))   # held columns were never decided
    lay["__extra"] = ",".join(sorted(x.lower() for x in schema.get("extra", [])))
    lay["__srcall"] = ",".join(sorted([c["name"].lower() for c in schema.get("all_columns", [])]
                                      + [x.lower() for x in schema.get("skipped", [])]))
    return lay


async def oracle_columns_changed(conn: Connection, stype: str, t: PipelineTable) -> bool:
    """True when an Oracle table's column list differs from the one its job was started with.

    LogMiner (online catalog) keeps the table definition it saw at start-up, also inside a
    savepoint: after ALTER TABLE ADD/DROP COLUMN it can no longer parse the table's redo and
    the job fails.  Such a table must be re-read (initial snapshot), not restored."""
    if stype != "oracle" or not t.applied_layout:
        return False
    try:
        prev = json.loads(t.applied_layout).get("main", {})
    except Exception:
        return False
    from app.source_check import get_source_check
    live = await get_source_check(conn).describe_table(t.source_database, t.collection_name)
    now = {c["name"].lower() for c in (live or [])}
    if "__srcall" not in prev:      # started before this was recorded: today's columns are the baseline
        lay = json.loads(t.applied_layout)
        lay.setdefault("main", {})["__srcall"] = ",".join(sorted(now))
        t.applied_layout = json.dumps(lay)
        return False
    return set(prev["__srcall"].split(",")) != now


def build_doris_ddl(doris_db: str, doris_tbl: str, schema: dict, comment: str,
                    target: Optional[dict] = None) -> str:
    target = target or schema["targets"][0]
    cols, keys = _target_columns(schema, target)
    lines = []
    for c in cols:
        d = f"  `{c['name']}` {c['type']} {'NOT NULL' if c['notnull'] else 'NULL'}"
        if c["default"]:
            d += f" DEFAULT {c['default']}"
        lines.append(d)
    return (
        f"CREATE TABLE `{doris_db}`.`{doris_tbl}` (\n" + ",\n".join(lines) + "\n) ENGINE=OLAP\n"
        f"UNIQUE KEY(" + ", ".join(f"`{k}`" for k in keys) + ")\n"
        f"COMMENT '{comment.replace(chr(39), '')}'\n"
        f"DISTRIBUTED BY HASH(`{keys[0]}`) BUCKETS 4\n"
        f"PROPERTIES('replication_num'='1','stardata.disable_partition'='true')"
    )


async def load_field_rules(session: AsyncSession, pipeline_id: int, t: PipelineTable) -> dict[str, str]:
    rows = (await session.execute(
        select(FieldMap).where(FieldMap.pipeline_id == pipeline_id,
                               FieldMap.source_database == t.source_database,
                               FieldMap.collection_name == t.collection_name))).scalars().all()
    return {r.field_name: (r.lands_as or "column") for r in rows}


async def load_table_schemas(conn: Connection, stype: str,
                              tables: list[PipelineTable],
                              session: Optional[AsyncSession] = None) -> dict:
    """Read every table's columns live from the source and apply its stored field rules
    → {table.id: effective schema}."""
    from app.source_check import get_source_check
    checker = get_source_check(conn)
    out = {}
    for t in tables:
        try:
            raw = await checker.describe_table(t.source_database, t.collection_name)
            if not raw:
                raise ValueError("no columns returned (table missing or no access)")
            rules = await load_field_rules(session, t.pipeline_id, t) if session is not None else {}
            out[t.id] = effective_schema(build_table_schema(stype, raw), rules, t, stype)
        except Exception as e:
            raise RuntimeError(
                f"cannot read source schema of {t.source_database}.{t.collection_name}: {e}") from e
    return out


async def preview_table_plan(conn: Connection, stype: str, spec: dict) -> dict:
    """What a table WOULD become in Doris for the chosen options — same code path as a real
    job (`effective_schema` / `_target_columns`), nothing is created.  `spec` carries
    source_database, collection_name, doris_db?, doris_table?, write_mode?, delete_mode?,
    field_rules?."""
    from app.source_check import get_source_check
    wm, dm = REPLICATION_MODES.get(spec.get("replication_mode") or "") or (
        spec.get("write_mode") or "current_state", spec.get("delete_mode") or "mark_deleted")
    t = PipelineTable(source_database=spec["source_database"], collection_name=spec["collection_name"],
                      doris_db=spec.get("doris_db") or None, doris_table=spec.get("doris_table") or None,
                      write_mode=wm, delete_mode=dm)
    checker = get_source_check(conn)
    live = await checker.describe_table(t.source_database, t.collection_name)
    if not live:
        raise ValueError("no columns returned (table missing or no access)")
    sch = effective_schema(build_table_schema(stype, live), spec.get("field_rules") or {}, t, stype)
    by_out = {o["name"]: o for o in sch["out"]}
    cols = []
    for c in sch["all_columns"]:
        rule = sch["rules"].get(c["name"], "column")
        o = by_out.get(c["name"])
        cols.append({"name": c["name"], "source_type": c["flink"], "key": c["name"] in sch["pk"],
                     "rule": rule,
                     "doris_type": ("VARIANT (in _extra)" if rule == "extra" else
                                    None if rule in ("exclude", "pending") else o["doris"] if o else None)})
    targets = []
    for tg in sch["targets"]:
        tcols, keys = _target_columns(sch, tg)
        targets.append({"role": tg["role"], "db": tg["db"], "table": tg["tbl"], "kind": tg["kind"],
                        "deletes": tg.get("deletes"), "key": keys,
                        "columns": [{"name": c["name"], "type": c["type"], "rule": c["rule"]} for c in tcols]})
    return {"source_database": t.source_database, "collection_name": t.collection_name,
            "replication_mode": replication_mode_of(t.write_mode, t.delete_mode),
            "key": sch["pk"], "skipped": sch["skipped"], "columns": cols, "targets": targets}


def _doris_connect():
    import pymysql
    return pymysql.connect(host=DORIS_HOST, port=int(DORIS_MYSQL_PORT),
                           user=DORIS_USER, password=DORIS_PASSWORD, connect_timeout=5,
                           read_timeout=120, write_timeout=120)


def _doris_names(pipeline: Pipeline, table: PipelineTable) -> tuple[str, str]:
    return (table.doris_db or _doris_db(pipeline.source_type, table.source_database),
            table.doris_table or table.collection_name.lower().replace("public.", "").replace(".", "_"))


def _comment(pipeline: Pipeline, t: PipelineTable, target: dict) -> str:
    return (f"CDC from {pipeline.source_type}.{t.source_database}.{t.collection_name}"
            + (" (change history)" if target["role"] == "hist" else ""))


async def ensure_doris_table(session: AsyncSession, pipeline: Pipeline,
                              conn: Connection, table: PipelineTable) -> str:
    """Create the Doris table(s) from the live source schema if they do not exist."""
    doris_db, doris_tbl = _doris_names(pipeline, table)
    full_name = f"{doris_db}.{doris_tbl}"
    try:
        schema = (await load_table_schemas(conn, pipeline.source_type.lower(), [table], session))[table.id]
        await sync_doris_tables(session, pipeline, [table], {table.id: schema})
        log.info("Doris table ready: %s", full_name)
        await _write_log(session, pipeline.id, "apply", "INFO",
                         f"Doris table {full_name} ready", table_name=doris_tbl)
    except Exception as e:
        log.warning("Could not ensure Doris table %s: %s", full_name, e)
        await _write_log(session, pipeline.id, "apply", "WARN",
                         f"Could not ensure Doris table {full_name}: {e}")
    return full_name


async def recreate_doris_table(session: AsyncSession, pipeline: Pipeline,
                                conn: Connection, table: PipelineTable) -> dict:
    """Data Refresh: DROP the Doris table(s) and CREATE them again from the source schema.

    The source schema is read FIRST — if it cannot be read nothing is dropped.
    Raises on failure so the caller can report it.
    """
    schema = (await load_table_schemas(conn, pipeline.source_type.lower(), [table], session))[table.id]
    db = _doris_connect()
    try:
        cur = db.cursor()
        for tg in schema["targets"]:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{tg['db']}`")
            ddl = build_doris_ddl(tg["db"], tg["tbl"], schema, _comment(pipeline, table, tg), tg)
            if tg["role"] == "hist":   # the change history is never dropped by a refresh
                cur.execute(ddl.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1))
                continue
            cur.execute(f"DROP TABLE IF EXISTS `{tg['db']}`.`{tg['tbl']}` FORCE")
            cur.execute(ddl)
        db.commit()
    finally:
        db.close()
    await _save_layout(session, table, schema)
    main = schema["targets"][0]
    await _write_log(session, pipeline.id, "apply", "INFO",
                     f"Doris table {main['db']}.{main['tbl']} dropped and recreated from source "
                     f"({len(schema['out'])} columns, key={schema['pk']})", table_name=main["tbl"])
    return {"table": f"{main['db']}.{main['tbl']}", "dropped": True, "recreated": True,
            "columns": [o["name"] for o in schema["out"]], "key": schema["pk"],
            "skipped": schema["skipped"]}


async def _save_layout(session: AsyncSession, t: PipelineTable, schema: dict) -> None:
    t.applied_layout = json.dumps({tg["role"]: target_layout(schema, tg) for tg in schema["targets"]})
    await session.commit()


def _doris_cols(cur, db: str, tbl: str) -> dict[str, str]:
    cur.execute("SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.columns "
                "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s", (db, tbl))
    return {r[0].lower(): r[1] for r in cur.fetchall()}


def _wait_columns(cur, db: str, tbl: str, want: set[str], timeout_s: int = 90) -> None:
    import time
    end = time.time() + timeout_s
    while time.time() < end:
        if want <= set(_doris_cols(cur, db, tbl)):
            return
        time.sleep(1)
    raise RuntimeError(f"Doris schema change on {db}.{tbl} did not finish in {timeout_s}s")


async def sync_doris_tables(session: AsyncSession, pipeline: Pipeline,
                             tables: list[PipelineTable], schemas: dict) -> set[tuple[int, str]]:
    """Make every Doris target match the live source schema + field rules before a job starts.

      missing table                         → create
      new columns                           → ALTER ADD COLUMN  (no reload)
      columns that are no longer replicated → ALTER DROP COLUMN (excluded data is removed)
      type / rule of a column changed, table kind or key changed → DROP + recreate, because
        rows already in Doris would carry the old (e.g. un-masked) values

    Returns {(table.id, role)} of targets that were created/recreated (i.e. are empty):
    those MUST be started with an initial snapshot, never restored from a savepoint.
    """
    reset: set[tuple[int, str]] = set()
    db = _doris_connect()
    try:
        cur = db.cursor()
        for t in tables:
            sc = schemas[t.id]
            try:
                prev_all = json.loads(t.applied_layout) if t.applied_layout else {}
            except Exception:
                prev_all = {}
            for tg in sc["targets"]:
                ddl = build_doris_ddl(tg["db"], tg["tbl"], sc, _comment(pipeline, t, tg), tg)
                want = target_layout(sc, tg)
                cur.execute(f"CREATE DATABASE IF NOT EXISTS `{tg['db']}`")
                have = _doris_cols(cur, tg["db"], tg["tbl"])
                prev = prev_all.get(tg["role"])
                recreate = None
                add, drop = [], []
                if not have:
                    recreate = "created from source schema"
                else:
                    if prev is None:   # legacy table: only the column names are known
                        if ("_cdc_event_id" in have) != ("_cdc_event_id" in want):
                            recreate = "table kind changed (current state ↔ change log)"
                        cur.execute("SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA=%s "
                                    "AND TABLE_NAME=%s AND COLUMN_KEY <> ''", (tg["db"], tg["tbl"]))
                        old_keys = {r[0].lower() for r in cur.fetchall()} - set(want)
                        if old_keys and recreate is None:   # a key column we can neither keep nor drop
                            recreate = f"legacy table layout (key column(s) {sorted(old_keys)}) — recreated from the source schema"
                        prev = {c: want.get(c, "?") for c in have}
                        prev["__kind"] = want["__kind"]
                    if recreate is None and prev.get("__kind") != want["__kind"]:
                        recreate = "table kind / key changed"
                    if recreate is None:
                        for c, sig in want.items():
                            if c.startswith("__"):
                                continue
                            if c not in have:
                                add.append(c)
                            elif c in prev and prev[c] != sig:
                                recreate = f"column {c} changed ({prev[c]} → {sig})"
                                break
                        drop = [c for c in have if c not in want]
                        if recreate is None and "__src" in prev:
                            was_src = set(prev["__src"].split(","))
                            ex_prev = set(filter(None, prev.get("__extra", "").split(",")))
                            ex_now = set(filter(None, want["__extra"].split(",")))
                            back = [c for c in add if c in was_src]
                            if back:
                                recreate = (f"column(s) {back} existed in the source but were not replicated — "
                                            f"reloading so old rows get their values")
                            elif ex_prev - ex_now:
                                recreate = f"{sorted(ex_prev - ex_now)} left _extra — reloading so old rows are rebuilt"
                            elif (ex_now - ex_prev) & was_src:
                                recreate = (f"{sorted((ex_now - ex_prev) & was_src)} moved into _extra — "
                                            f"reloading so old rows get their values")
                if recreate:
                    cur.execute(f"DROP TABLE IF EXISTS `{tg['db']}`.`{tg['tbl']}` FORCE")
                    cur.execute(ddl)
                    reset.add((t.id, tg["role"]))
                    msg = recreate
                elif add or drop:
                    cols, _ = _target_columns(sc, tg)
                    spec = {c["name"].lower(): c for c in cols}
                    for c in add:
                        d = spec[c]
                        cur.execute(f"ALTER TABLE `{tg['db']}`.`{tg['tbl']}` ADD COLUMN `{d['name']}` {d['type']} "
                                    f"NULL" + (f" DEFAULT {d['default']}" if d["default"] else ""))
                        _wait_columns(cur, tg["db"], tg["tbl"], {c})
                    for c in drop:
                        cur.execute(f"ALTER TABLE `{tg['db']}`.`{tg['tbl']}` DROP COLUMN `{c}`")
                    msg = f"altered in place (added={add}, dropped={drop})"
                else:
                    continue
                await _write_log(session, pipeline.id, "apply", "INFO",
                                 f"Doris table {tg['db']}.{tg['tbl']} {msg}", table_name=tg["tbl"])
            t.applied_layout = json.dumps({tg["role"]: target_layout(sc, tg) for tg in sc["targets"]})
        db.commit()
        await session.commit()
    finally:
        db.close()
    return reset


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
                                 conn: Connection, tables: list[PipelineTable],
                                 start_mode: Optional[str] = None) -> str:
    """Compat wrapper: start the jobs of `tables`, return the first Flink job id."""
    res = await start_table_jobs(session, pipeline, conn, tables, start_mode=start_mode)
    return res["job_id"]


NEW_FIELD_POLICIES = ("extra", "add_column", "ask")
WRITE_MODES = ("current_state", "current_state_history", "append_every_change")
DELETE_MODES = ("mark_deleted", "ignore_deletes", "delete_in_doris")

# The three replication modes the console offers.  Each one is stored as a (write_mode, delete_mode)
# pair so the engine and the database keep a single representation:
#   standard     every insert / update / delete is replayed as is — a delete removes the Doris row
#   soft_delete  inserts / updates as is; a delete keeps the row and sets _cdc_deleted = 1 + _cdc_deleted_at
#   history      nothing is updated or removed: every insert / update / delete becomes a new Doris row
#                with its own unique key (_cdc_event_id) and an operation flag _cdc_op = I / U / D
REPLICATION_MODES = {
    "standard":    ("current_state", "delete_in_doris"),
    "soft_delete": ("current_state", "mark_deleted"),
    "history":     ("append_every_change", "mark_deleted"),
}


def replication_mode_of(write_mode: Optional[str], delete_mode: Optional[str]) -> str:
    """The replication mode a stored (write_mode, delete_mode) pair stands for; 'legacy' for the
    older combinations that are no longer offered (ignore deletes, current state + history)."""
    wm = (write_mode or "current_state").lower()
    if wm == "append_every_change":
        return "history"
    if wm != "current_state":
        return "legacy"
    return {"hard": "standard", "mark": "soft_delete"}.get(norm_delete_mode(delete_mode), "legacy")


class ReplicationModeLocked(ValueError):
    """A table replicates in exactly one mode; asking for another one is refused."""


async def persist_table_config(session: AsyncSession, pipeline: Pipeline, conn: Connection,
                               t: PipelineTable, *, write_mode: Optional[str] = None,
                               delete_mode: Optional[str] = None,
                               new_field_policy: Optional[str] = None,
                               hold_sensitive: Optional[bool] = None,
                               field_rules: Optional[dict] = None,
                               replication_mode: Optional[str] = None,
                               lock_mode: bool = False) -> dict:
    """Validate and store a table's write mode, delete handling, new-field policy and
    per-column rules (everything the wizard / table page lets the user choose).

    Every live source column gets a field_map row — that set is the table's baseline, which
    `apply_new_field_policy` later compares the source against.  Raises ValueError on a bad
    value (nothing is stored then).  Does not touch Flink or Doris.
    """
    if replication_mode is not None:
        if replication_mode not in REPLICATION_MODES:
            raise ValueError(f"replication_mode must be one of {', '.join(REPLICATION_MODES)}")
        write_mode, delete_mode = REPLICATION_MODES[replication_mode]
    if write_mode is not None and write_mode not in WRITE_MODES:
        raise ValueError(f"write_mode must be one of {', '.join(WRITE_MODES)}")
    if delete_mode is not None and delete_mode not in DELETE_MODES:
        raise ValueError(f"delete_mode must be one of {', '.join(DELETE_MODES)}")
    if lock_mode and (write_mode is not None or delete_mode is not None):
        current = replication_mode_of(t.write_mode, t.delete_mode)
        wanted = replication_mode_of(write_mode if write_mode is not None else t.write_mode,
                                     delete_mode if delete_mode is not None else t.delete_mode)
        if current != "legacy" and wanted != current:
            raise ReplicationModeLocked(
                f"{t.source_database}.{t.collection_name} replicates in '{current}' mode; "
                f"it cannot be changed to '{wanted}'. Remove the table and add it again "
                f"to use another mode.")
    if new_field_policy is not None and new_field_policy not in NEW_FIELD_POLICIES:
        raise ValueError(f"new_field_policy must be one of {', '.join(NEW_FIELD_POLICIES)}")
    rules = {str(k).lower(): v for k, v in (field_rules or {}).items()}
    bad = {k: v for k, v in rules.items() if v not in LANDS_AS or v == "pending"}
    if bad:
        raise ValueError(f"unknown field rule(s) {bad}; allowed: "
                         f"{', '.join(x for x in LANDS_AS if x != 'pending')}")

    from app.source_check import get_source_check
    live = await get_source_check(conn).describe_table(t.source_database, t.collection_name)
    if not live:
        raise ValueError(f"cannot read columns of {t.source_database}.{t.collection_name}")
    names = {c["name"].lower(): c for c in live}
    unknown = [k for k in rules if k not in names]
    if unknown:
        raise ValueError(f"field_rules names columns that do not exist in the source: {unknown}")
    keys = {c["name"].lower() for c in live if c.get("key")}
    bad_key = [k for k in rules if k in keys and rules[k] != "column"]
    if bad_key:
        raise ValueError(f"key column(s) {bad_key} must stay as plain columns")

    if write_mode is not None:
        t.write_mode = write_mode
    if delete_mode is not None:
        t.delete_mode = delete_mode
    if new_field_policy is not None:
        t.new_field_policy = new_field_policy
    if hold_sensitive is not None:
        t.hold_sensitive = bool(hold_sensitive)
    rows = {r.field_name.lower(): r for r in (await session.execute(
        select(FieldMap).where(FieldMap.pipeline_id == pipeline.id,
                               FieldMap.source_database == t.source_database,
                               FieldMap.collection_name == t.collection_name))).scalars().all()}
    for low, c in names.items():
        if low in rows:
            if low in rules:
                rows[low].lands_as = rules[low]
        else:
            session.add(FieldMap(pipeline_id=pipeline.id, source_database=t.source_database,
                                 collection_name=t.collection_name, field_name=c["name"],
                                 lands_as=rules.get(low, "column")))
    await session.flush()
    return {"replication_mode": replication_mode_of(t.write_mode, t.delete_mode),
            "write_mode": t.write_mode, "delete_mode": t.delete_mode,
            "new_field_policy": t.new_field_policy, "hold_sensitive": t.hold_sensitive}


async def reconfigure_table(session: AsyncSession, pipeline: Pipeline, conn: Connection,
                            t: PipelineTable, start_mode: Optional[str] = None) -> dict:
    """Make a changed configuration take effect on a table that is running.

    The table's jobs are stopped with a savepoint and started again; `start_table_jobs`
    syncs the Doris table(s) first (ALTER in place where possible, DROP+recreate + initial
    snapshot when old rows would carry the old rule) and decides restore vs. snapshot.
    A table without live jobs is left alone — it picks the change up on its next start.
    """
    live = await all_table_jobs(pipeline, [t])
    if not live:
        return {"restarted": False, "note": "table is not running; the change applies on its next start"}
    stopped = await stop_table_jobs(session, pipeline, [t])
    try:
        res = await start_table_jobs(session, pipeline, conn, [t], start_mode=start_mode)
    except Exception as e:
        await session.rollback()
        await _write_log(session, pipeline.id, "capture", "ERROR",
            f"[RECONFIGURE] {t.source_database}.{t.collection_name} was stopped to apply a change but "
            f"its job could not be started again: {e}. Start it with the table's Start button "
            f"(POST /process/{pipeline.id}/capture/start).")
        await session.commit()
        raise
    return {"restarted": True, "stopped": [{k: v for k, v in x.items() if k != "_t"} for x in stopped],
            "start": res["tables"].get(t.collection_name, {})}


async def apply_new_field_policy(session: AsyncSession, pipeline: Pipeline, conn: Connection,
                                 tables: list[PipelineTable]) -> dict[str, list[dict]]:
    """Find source columns that have no field rule yet and decide what to do with each.

    A table's rules (field_map) are its baseline: a table that has none (created before
    rules existed) gets a baseline of `column` for every live column.  Any live column
    without a rule afterwards is NEW and follows the table's `new_field_policy`:
      extra       → lands in the `_extra` VARIANT column (rule `extra`)
      add_column  → its own Doris column (rule `column`)
      ask         → held (`pending`, not replicated) and an alert is opened for a decision
    A sensitive-looking name is held too when `hold_sensitive` is on, whatever the policy.
    Returns {collection_name: [{field, lands_as}]} for the new fields found.
    """
    from app.source_check import get_source_check
    checker = get_source_check(conn)
    found: dict[str, list[dict]] = {}
    for t in tables:
        try:
            live = [c["name"] for c in (await checker.describe_table(t.source_database, t.collection_name) or [])]
        except Exception as e:
            await _write_log(session, pipeline.id, "capture", "WARN",
                             f"[NEW FIELDS] cannot read {t.source_database}.{t.collection_name}: {e}")
            continue
        have = {r.field_name.lower() for r in (await session.execute(
            select(FieldMap).where(FieldMap.pipeline_id == pipeline.id,
                                   FieldMap.source_database == t.source_database,
                                   FieldMap.collection_name == t.collection_name))).scalars().all()}
        baseline = not have
        policy = t.new_field_policy if t.new_field_policy in NEW_FIELD_POLICIES else "extra"
        for name in live:
            if name.lower() in have:
                continue
            if baseline:
                land = "column"
            elif t.hold_sensitive is not False and is_sensitive_name(name):
                land = "pending"
            else:
                land = {"extra": "extra", "add_column": "column", "ask": "pending"}[policy]
            session.add(FieldMap(pipeline_id=pipeline.id, source_database=t.source_database,
                                 collection_name=t.collection_name, field_name=name, lands_as=land))
            if not baseline:
                found.setdefault(t.collection_name, []).append({"field": name, "lands_as": land})
            if land == "pending":
                key = f"{pipeline.id}:{t.source_database}.{t.collection_name}:{name}"
                open_ = (await session.execute(select(Alert).where(
                    Alert.pipeline_id == pipeline.id, Alert.object_key == key,
                    Alert.status == "open"))).scalars().first()
                if not open_:
                    session.add(Alert(
                        pipeline_id=pipeline.id, kind="new_field", object_key=key,
                        title=f"New field {name} in {t.collection_name}",
                        body=(f"Column {name} appeared in {t.source_database}.{t.collection_name}. It is "
                              f"held (not replicated) until you choose: add as column, keep in _extra, "
                              f"mask or exclude.")))
        if not baseline and found.get(t.collection_name):
            await _write_log(session, pipeline.id, "capture", "INFO",
                f"[NEW FIELDS] {t.collection_name}: policy={policy} → "
                + ", ".join(f"{f['field']}={f['lands_as']}" for f in found[t.collection_name]))
    await session.commit()
    return found


async def start_table_jobs(session: AsyncSession, pipeline: Pipeline,
                           conn: Connection, tables: list[PipelineTable],
                           start_mode: Optional[str] = None) -> dict:
    """Build and submit one CDC→Doris Flink job PER TABLE.

    Tables that already have a live job are left untouched.  For every other table:
      start_mode='initial'            → full snapshot, then CDC (explicit request)
      start_mode='continue' / None    → resume from the table's latest savepoint (no snapshot,
                                        all changes made while stopped are replayed); if there
                                        is no usable savepoint, or the Doris table had to be
                                        (re)created, an initial snapshot is run and logged as such.

    Logs ALL parameters used (settings, TM assignment, parallelism derivation,
    SCN/LSN position, connector-specific options) so the log file is a complete
    record of exactly how the job was configured.

    Parallelism derivation:
      requested = max(sum(t.tm_replicas * t.tm_slots), pipeline 'parallelism' setting)
      effective = min(requested, free TM slots)   [clamped to available capacity]

    Returns {"job_id": first job id, "tables": {name: {job_id, mode, savepoint, reason}}}.
    """
    s     = await _get_settings(session, pipeline.id)
    stype = pipeline.source_type.lower()

    # Only start jobs that are not already live (idempotent, never duplicates).  A table in
    # "current state + history" mode has a second (history) job; a missing one is started.
    all_tables = list(tables)
    running    = await table_jobs(pipeline, all_tables)
    running_h  = await table_jobs(pipeline, all_tables, role="hist")
    report: dict[str, dict] = {
        t.collection_name: {"job_id": running[t.id]["jid"], "mode": "already_running",
                            "savepoint": None, "reason": "table already has a live Flink job"}
        for t in all_tables if t.id in running
    }

    def _has_hist(t: PipelineTable) -> bool:
        return any(x["role"] == "hist" for x in table_targets(stype, t))

    todo = [(t, "main") for t in all_tables if t.id not in running] + \
           [(t, "hist") for t in all_tables if _has_hist(t) and t.id not in running_h]
    tables = [t for t in all_tables if any(x is t for x, _ in todo)]
    if not tables:
        await _write_log(session, pipeline.id, "capture", "INFO",
            "[START] All requested tables already have a running Flink job — nothing to start.")
        return {"job_id": next(iter(report.values()))["job_id"] if report else "", "tables": report}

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

    # ── Build SQL (columns are read live from the source tables) ─────────────
    await apply_new_field_policy(session, pipeline, conn, tables)
    schemas = await load_table_schemas(conn, stype, tables, session)
    for t in tables:
        sk = schemas[t.id]["skipped"]
        await _write_log(session, pipeline.id, "capture", "INFO",
            f"[JOB START] Schema {t.source_database}.{t.collection_name}: "
            f"{len(schemas[t.id]['columns'])} columns, key={schemas[t.id]['pk'] or 'none'}"
            + (f", skipped unsupported: {', '.join(sk)}" if sk else ""))
    cols_changed = {t.id for t in tables if await oracle_columns_changed(conn, stype, t)}
    reset_ids = await sync_doris_tables(session, pipeline, tables, schemas)

    # ── Decide per table: RESTORE from savepoint, or INITIAL snapshot (and say why) ──
    plan: dict[tuple[int, str], tuple[Optional[str], str]] = {}   # (table.id, role) -> (restore_path, reason)
    for t, role in todo:
        if (start_mode or "").lower() == "initial":
            plan[t.id, role] = (None, "initial snapshot requested explicitly")
            session.add(Savepoint(pipeline_id=pipeline.id, sp_type="none", path=_sp_marker(pipeline, t, role)))
        elif t.id in cols_changed:
            plan[t.id, role] = (None, "the Oracle table's columns changed — LogMiner's cached table definition "
                                      "is stale, so the table is re-read (initial snapshot)")
            session.add(Savepoint(pipeline_id=pipeline.id, sp_type="none", path=_sp_marker(pipeline, t, role)))
        elif (t.id, role) in reset_ids:
            plan[t.id, role] = (None, "Doris target table was created/recreated (empty) — must be re-loaded")
            session.add(Savepoint(pipeline_id=pipeline.id, sp_type="none", path=_sp_marker(pipeline, t, role)))
        else:
            sp = await latest_table_savepoint(session, pipeline, t, role)
            plan[t.id, role] = (sp, "resumed from savepoint") if sp else \
                (None, "no savepoint recorded for this table (first start, or it was not stopped gracefully)")
    await session.commit()

    n_init = sum(1 for t, role in todo if not plan[t.id, role][0])
    for t, role in todo:
        sp, reason = plan[t.id, role]
        lbl = f"{t.source_database}.{t.collection_name}" + (" [history]" if role == "hist" else "")
        if sp:
            await _write_log(session, pipeline.id, "capture", "INFO",
                f"[JOB START] {lbl}: RESUME from savepoint {sp} — "
                f"NO initial snapshot; changes made while stopped are replayed from the saved source position.")
        else:
            await _write_log(session, pipeline.id, "capture", "INFO",
                f"[JOB START] {lbl}: INITIAL SNAPSHOT — {reason}.")

    # ── Capture current source position (SCN/LSN/oplog) — only meaningful for snapshots ──
    if n_init:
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

    # ── Submit: one gateway session / one Flink job per table ───────────────
    builder = {"oracle": build_oracle_capture_sql,
               "postgresql": build_postgres_capture_sql}.get(stype, build_mongodb_capture_sql)
    first_job: Optional[str] = None
    for t, role in todo:
        sp, reason = plan[t.id, role]
        sql = builder(pipeline, conn, [t], s, schemas, job_suffix=_role_slug(t, role),
                      restore_path=sp, role=role)
        lbl = t.collection_name + (" (history)" if role == "hist" else "")
        await _write_log(session, pipeline.id, "capture", "INFO",
            f"[JOB START] Submitting {lbl} to SQL Gateway: {len(sql)} chars, "
            f"gateway={FLINK_GW}, mode={'RESTORE' if sp else 'INITIAL'}")
        await session.commit()
        job_id = await _submit_sql_via_gateway(sql, f"capture-{stype}-{pipeline.id}-{_role_slug(t, role)}")
        first_job = first_job or job_id
        info = {"job_id": job_id, "mode": "restore" if sp else "initial", "savepoint": sp, "reason": reason}
        if role == "hist":
            report.setdefault(t.collection_name, {})["history"] = info
        else:
            report[t.collection_name] = {**report.get(t.collection_name, {}), **info}
        await _write_log(session, pipeline.id, "capture", "INFO",
            f"[JOB START] Flink job submitted successfully: table={lbl} job_id={job_id} | "
            f"status=RUNNING | mode=direct_CDC_to_Doris | start={'RESTORE (no snapshot)' if sp else 'INITIAL SNAPSHOT'} | "
            f"source={stype}, parallelism={effective_par}")
    return {"job_id": first_job, "tables": report}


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
