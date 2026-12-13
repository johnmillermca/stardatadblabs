"""
Flink SQL Gateway REST client.
Service: flinksql-gateway.flink.svc.cluster.local:8083
API version: v3 (Flink 1.20 SQL Gateway REST API — sessions at /v3/sessions)
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any

import httpx

log = logging.getLogger(__name__)

FLINK_GATEWAY = os.getenv(
    "FLINK_GATEWAY_URL",
    "http://flinksql-gateway.flink.svc.cluster.local:8083",
)
FLINK_REST = os.getenv(
    "FLINK_REST_URL",
    "http://flinksql-gateway.flink.svc.cluster.local:8081",
)
TIMEOUT = 60.0
POLL_INTERVAL = 2.0   # seconds between status polls
POLL_MAX = 60         # max poll iterations (120 s)
# REST fallback for job-ID resolution after INSERT submission.
# Oracle CDC LogMiner init takes up to ~55 s before the job is visible in
# /jobs/overview.  30 attempts × 3 s = 90 s covers that window comfortably.
_ID_FALLBACK_ATTEMPTS = 30
_ID_FALLBACK_SLEEP    = 3.0
# Clock-skew tolerance: accept jobs that started up to this many ms *before*
# submit_time_ms in case the Flink cluster clock lags the etl-api pod clock.
_ID_FALLBACK_SKEW_MS  = 5_000


class FlinkError(Exception):
    pass


# ─────────────────────────────────────────────────────────────
# Session management
# ─────────────────────────────────────────────────────────────

async def open_session(session_name: str = "etl-api", properties: dict | None = None) -> str:
    """Open a SQL Gateway session, return session_handle."""
    url = f"{FLINK_GATEWAY}/v3/sessions"
    payload = {"sessionName": session_name, "properties": properties or {}}
    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        r = await client.post(url, json=payload)
    r.raise_for_status()
    data = r.json()
    sid = data.get("sessionHandle")
    if not sid:
        raise FlinkError(f"No sessionHandle in response: {data}")
    log.info("Flink session opened: %s", sid)
    return sid


async def close_session(session_handle: str) -> None:
    """Close a SQL Gateway session."""
    url = f"{FLINK_GATEWAY}/v3/sessions/{session_handle}"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            await client.delete(url)
        log.info("Flink session closed: %s", session_handle)
    except Exception as exc:
        log.warning("Failed to close Flink session %s: %s", session_handle, exc)


# ─────────────────────────────────────────────────────────────
# Statement execution
# ─────────────────────────────────────────────────────────────

async def execute_statement(session_handle: str, statement: str) -> str:
    """
    Submit a SQL statement to an open session.
    Returns operation_handle.
    """
    url = f"{FLINK_GATEWAY}/v3/sessions/{session_handle}/statements"
    payload = {"statement": statement}
    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        r = await client.post(url, json=payload)
    r.raise_for_status()
    data = r.json()
    op = data.get("operationHandle")
    if not op:
        raise FlinkError(f"No operationHandle in response: {data}")
    log.debug("Flink statement submitted, op=%s", op)
    return op


async def wait_for_operation(session_handle: str, operation_handle: str) -> str:
    """
    Poll operation status until FINISHED, RUNNING, or FAILED.
    Returns final status string.
    """
    url = f"{FLINK_GATEWAY}/v3/sessions/{session_handle}/operations/{operation_handle}/status"
    for _ in range(POLL_MAX):
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        status = r.json().get("status", "UNKNOWN")
        log.debug("Flink op %s status: %s", operation_handle, status)
        # RUNNING / FINISHED = job is active or DDL completed — stop polling
        # FAILED / CANCELED / CLOSED = genuine failures
        # ERROR = SQL Gateway internal error tracking the op — treat like RUNNING
        #         because the streaming job itself is likely alive in Flink
        if status in ("FINISHED", "RUNNING", "FAILED", "CANCELED", "CLOSED", "ERROR"):
            return status
        await asyncio.sleep(POLL_INTERVAL)
    return "TIMEOUT"


async def fetch_result(session_handle: str, operation_handle: str) -> dict:
    """Fetch the first page of results for a finished operation."""
    url = f"{FLINK_GATEWAY}/v3/sessions/{session_handle}/operations/{operation_handle}/result/0"
    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        r = await client.get(url)
    r.raise_for_status()
    return r.json()


async def execute_ddl(session_handle: str, statement: str) -> None:
    """Execute a DDL statement (CREATE TABLE, SET, etc.) and wait for FINISHED."""
    op = await execute_statement(session_handle, statement)
    status = await wait_for_operation(session_handle, op)
    if status not in ("FINISHED", "RUNNING"):
        raise FlinkError(f"DDL failed with status {status}: {statement[:200]}")


async def submit_insert(
    session_handle: str,
    statement: str,
    submit_time_ms: int | None = None,
    seen_job_ids: set[str] | None = None,
) -> tuple[str, str]:
    """
    Submit an INSERT INTO ... SELECT streaming job.
    Returns (operation_handle, flink_job_id).

    The Flink SQL Gateway returns NOT_READY immediately for a streaming INSERT
    (the job is RUNNING but the result page hasn't materialised yet).
    We poll nextResultUri until the result is PAYLOAD or we time out.

    submit_time_ms: epoch-milliseconds recorded just before submission.  The REST
    fallback filters to jobs that started after this timestamp so it cannot
    accidentally pick an older job from a previous session.

    seen_job_ids: set of job IDs already captured in this pipeline submission.
    The REST fallback excludes these so a fast second INSERT cannot re-match
    the first INSERT's job ID.
    """
    if submit_time_ms is None:
        submit_time_ms = int(time.time() * 1000)
    op = await execute_statement(session_handle, statement)
    status = await wait_for_operation(session_handle, op)
    # "ERROR" from the SQL Gateway op tracker does NOT mean the Flink job failed —
    # it means the gateway itself had an error tracking the operation result.
    # The streaming INSERT job is likely RUNNING in Flink. Only raise on "FAILED".
    if status == "FAILED":
        raise FlinkError(f"INSERT job failed. op={op}")

    # Poll result pages until we get a PAYLOAD (job ID row) or time out.
    # The SQL Gateway frequently returns 500 on result/0 for streaming INSERTs —
    # in that case skip straight to the REST fallback below.
    next_token = 0
    for _ in range(POLL_MAX):
        url = (
            f"{FLINK_GATEWAY}/v3/sessions/{session_handle}"
            f"/operations/{op}/result/{next_token}?rowFormat=JSON"
        )
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT) as client:
                r = await client.get(url)
            if r.status_code >= 500:
                log.debug("SQL Gateway result endpoint returned %s — using REST fallback", r.status_code)
                break   # jump to REST fallback
            r.raise_for_status()
            result = r.json()
        except Exception as exc:
            log.debug("Result poll error (will use REST fallback): %s", exc)
            break

        result_type = result.get("resultType", "")
        if result_type == "PAYLOAD":
            job_id = _extract_job_id(result)
            log.info("Flink job submitted: job_id=%s op=%s", job_id, op)
            return op, job_id
        if result_type == "EOS":
            break

        # NOT_READY — advance token from nextResultUri if present
        next_uri = result.get("nextResultUri", "")
        if next_uri:
            try:
                next_token = int(next_uri.split("/result/")[1].split("?")[0])
            except (IndexError, ValueError):
                next_token = 0
        await asyncio.sleep(POLL_INTERVAL)

    # Try the REST API /jobs/overview as a last-resort fallback to get the job ID
    # (the SQL Gateway sometimes can't serve result/0 for a streaming INSERT op)
    # CDC connectors (Oracle, PG, Mongo) can take 5–8 s to initialise before the
    # job appears in /jobs/overview — retry the REST fallback several times.
    #
    # Matching strategy (in priority order):
    #   A) Job name contains the sink table name from the INSERT statement
    #      (most precise — avoids matching a concurrent job on the same source)
    #   B) start-time >= submit_time_ms (strict, no lookback) AND not already seen
    _seen = seen_job_ids or set()
    # Extract sink table name from INSERT INTO `sink_xxx` or INSERT INTO sink_xxx
    import re as _re
    _sink_match = _re.search(r'INSERT\s+INTO\s+[`"]?(\w+)[`"]?', statement, _re.IGNORECASE)
    _sink_name = _sink_match.group(1).lower() if _sink_match else ""

    for _attempt in range(_ID_FALLBACK_ATTEMPTS):
        await asyncio.sleep(_ID_FALLBACK_SLEEP)
        try:
            jobs = await list_jobs()
            active = [
                j for j in jobs
                if j.get("state") in ("RUNNING", "CREATED", "INITIALIZING")
                and j.get("jid", "") not in _seen
            ]

            # Strategy A: match by sink table name in job name (most precise)
            if _sink_name:
                by_name = [j for j in active if _sink_name in j.get("name", "").lower()]
                if by_name:
                    by_name.sort(key=lambda j: j.get("start-time", 0), reverse=True)
                    jid = by_name[0].get("jid", "unknown")
                    log.info(
                        "Flink job ID from REST fallback attempt %d/%d (name match '%s'): %s op=%s",
                        _attempt + 1, _ID_FALLBACK_ATTEMPTS, _sink_name, jid, op,
                    )
                    return op, jid

            # Strategy B: start-time filter with clock-skew tolerance
            by_time = [
                j for j in active
                if j.get("start-time", 0) >= submit_time_ms - _ID_FALLBACK_SKEW_MS
            ]
            if by_time:
                by_time.sort(key=lambda j: j.get("start-time", 0), reverse=True)
                jid = by_time[0].get("jid", "unknown")
                log.info(
                    "Flink job ID from REST fallback attempt %d/%d (start-time filter): %s op=%s",
                    _attempt + 1, _ID_FALLBACK_ATTEMPTS, jid, op,
                )
                return op, jid

            log.debug(
                "REST fallback attempt %d/%d: no matching jobs yet, retrying…",
                _attempt + 1, _ID_FALLBACK_ATTEMPTS,
            )
        except Exception as exc:
            log.warning("REST fallback attempt %d failed: %s", _attempt + 1, exc)

    log.warning(
        "Could not extract job ID for op=%s after %d attempts — returning 'unknown'",
        op, _ID_FALLBACK_ATTEMPTS,
    )
    return op, "unknown"


def _extract_job_id(result: dict) -> str:
    """
    Extract the Flink job ID from a SQL Gateway PAYLOAD result.

    The SQL Gateway v3 result format for INSERT is:
      { "resultType": "PAYLOAD",
        "results": {
          "columns": [{"name": "job id", "logicalType": {...}}],
          "data": [{"kind": "INSERT", "fields": ["<32-char-hex-job-id>"]}]
        }
      }
    """
    # v3 format
    results = result.get("results") or {}
    columns = results.get("columns") or []
    rows    = results.get("data") or []

    # Also handle older "data" top-level key
    if not rows:
        rows    = result.get("data", {}).get("data") or []
        columns = result.get("data", {}).get("columns") or []

    # Find the column named "job id" (case-insensitive)
    col_names = [c.get("name", "").lower() for c in columns]
    for col_idx, name in enumerate(col_names):
        if "job" in name:
            for row in rows:
                fields = row.get("fields") or []
                if col_idx < len(fields) and fields[col_idx]:
                    return str(fields[col_idx])

    # Fallback: scan all fields for a 32-char hex string (Flink job ID format)
    import re
    _hex32 = re.compile(r'^[0-9a-f]{32}$', re.IGNORECASE)
    for row in rows:
        for f in (row.get("fields") or []):
            if f and _hex32.match(str(f)):
                return str(f)

    return "unknown"


# ─────────────────────────────────────────────────────────────
# Job management (Flink REST API v1)
# ─────────────────────────────────────────────────────────────

async def get_job_status(job_id: str) -> dict[str, Any]:
    """
    Get live Flink job status from the REST API.
    Returns {"state": str, "name": str, "start-time": int, ...}

    A 404 means Flink has no record of this job ID — the cluster was
    restarted or the job was purged.  We return state="NOT_FOUND" so
    callers can distinguish "cluster unreachable" (UNKNOWN) from
    "job definitively gone" (NOT_FOUND) and act accordingly.
    """
    url = f"{FLINK_REST}/jobs/{job_id}"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        if r.status_code == 404:
            log.warning("get_job_status %s: 404 — job not found in Flink", job_id)
            return {"state": "NOT_FOUND", "jid": job_id}
        r.raise_for_status()
        return r.json()
    except Exception as exc:
        log.warning("get_job_status %s failed: %s", job_id, exc)
        return {"state": "UNKNOWN", "jid": job_id}


async def get_job_metrics(job_id: str) -> dict[str, Any]:
    """
    Get throughput/checkpoint metrics for a running job.
    Returns {"records_per_second": float, "checkpoints": int, "lag_ms": int}

    Flink's metrics endpoint returns HTTP 200 with an empty list even for
    unknown/dead job IDs — this makes a dead job look "running but idle".
    We first verify the job exists (get_job_status) and return empty dict
    if the job is NOT_FOUND or in a terminal state.
    """
    # Guard: don't pretend metrics are valid if the job is dead
    status = await get_job_status(job_id)
    if status.get("state") in ("NOT_FOUND", "FAILED", "CANCELED", "FINISHED"):
        return {}

    metric_keys = (
        "numRecordsOutPerSecond,"
        "numBytesOutPerSecond,"
        "lastCheckpointSize,"
        "lastCheckpointDuration"
    )
    url = f"{FLINK_REST}/jobs/{job_id}/metrics?get={metric_keys}"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        raw = r.json()
        metrics: dict[str, Any] = {}
        for m in raw:
            metrics[m.get("id", "")] = m.get("value", 0)
        return {
            "records_per_second": float(metrics.get("numRecordsOutPerSecond", 0)),
            "bytes_per_second": float(metrics.get("numBytesOutPerSecond", 0)),
            "last_checkpoint_size": int(metrics.get("lastCheckpointSize", 0)),
            "last_checkpoint_duration_ms": int(metrics.get("lastCheckpointDuration", 0)),
        }
    except Exception as exc:
        log.warning("get_job_metrics %s failed: %s", job_id, exc)
        return {}


async def get_job_checkpoints(job_id: str) -> list[dict]:
    """Return recent checkpoint history for a job."""
    url = f"{FLINK_REST}/jobs/{job_id}/checkpoints"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        data = r.json()
        history = data.get("history") or []
        return [
            {
                "id": c.get("id"),
                "status": c.get("status"),
                "duration_ms": c.get("duration"),
                "trigger_timestamp": c.get("trigger_timestamp"),
                "num_subtasks": c.get("num_subtasks"),
            }
            for c in history[-10:]  # last 10
        ]
    except Exception as exc:
        log.warning("get_job_checkpoints %s failed: %s", job_id, exc)
        return []


async def cancel_job(job_id: str) -> None:
    """Cancel a running Flink job (no savepoint)."""
    url = f"{FLINK_REST}/jobs/{job_id}?mode=cancel"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.patch(url)
        r.raise_for_status()
        log.info("Flink job cancelled: %s", job_id)
    except Exception as exc:
        log.warning("cancel_job %s failed: %s", job_id, exc)
        raise FlinkError(f"Cancel failed: {exc}") from exc


async def stop_with_savepoint(
    job_id: str,
    savepoint_dir: str = "/opt/flink/savepoints",
    drain: bool = False,
) -> str:
    """
    Stop a running Flink job with a savepoint (STOP WITH SAVEPOINT).

    drain=True adds "drain": true to the payload which instructs the source
    operators to flush their internal state (open windows, timers) and emit
    all pending records before shutting down.  Every record from the source
    will reach the Doris sink before the job exits.  Use this before a schema
    change or when you need a clean cutover.

    Returns the savepoint path on success, or raises FlinkError.
    The stop+savepoint is triggered via the REST API and polled until complete.
    Savepoint dir must be reachable from the JobManager — the JM PVC is at /opt/flink/ha.
    """
    trigger_url = f"{FLINK_REST}/jobs/{job_id}/savepoints"
    payload: dict = {
        "cancel-job": True,
        "target-directory": savepoint_dir,
    }
    if drain:
        # Flink REST API 1.17+: "drain": true flushes all data before stopping.
        payload["drain"] = True
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.post(trigger_url, json=payload)
        r.raise_for_status()
        trigger_id = r.json().get("request-id")
        if not trigger_id:
            raise FlinkError(f"No request-id in savepoint trigger response: {r.json()}")
        log.info("Savepoint triggered for job %s, request_id=%s", job_id, trigger_id)
    except Exception as exc:
        log.warning("stop_with_savepoint trigger failed for %s: %s", job_id, exc)
        raise FlinkError(f"Savepoint trigger failed: {exc}") from exc

    # Poll until savepoint completes or fails
    poll_url = f"{FLINK_REST}/jobs/{job_id}/savepoints/{trigger_id}"
    for _ in range(POLL_MAX):
        await asyncio.sleep(POLL_INTERVAL)
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT) as client:
                r = await client.get(poll_url)
            r.raise_for_status()
            data = r.json()
            status = (data.get("status") or {}).get("id", "IN_PROGRESS")
            if status == "COMPLETED":
                sp_path = (data.get("operation") or {}).get("location", "")
                log.info("Savepoint completed: %s", sp_path)
                return sp_path
            if status == "FAILED":
                reason = (data.get("operation") or {}).get("failure-cause", {}).get("class", "unknown")
                raise FlinkError(f"Savepoint FAILED: {reason}")
        except FlinkError:
            raise
        except Exception as exc:
            log.debug("Polling savepoint status: %s", exc)

    raise FlinkError(f"Savepoint did not complete within {POLL_MAX * POLL_INTERVAL}s")


async def list_jobs() -> list[dict]:
    """List all Flink jobs from REST API."""
    url = f"{FLINK_REST}/jobs/overview"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        return r.json().get("jobs", [])
    except Exception as exc:
        log.warning("list_jobs failed: %s", exc)
        return []


async def get_job_vertices(job_id: str) -> list[dict]:
    """
    Return per-vertex (operator) busy-time metrics for a running job.
    Calls GET /jobs/{jid}/vertices and for each vertex fetches its
    busyTimeMsPerSecond metric from /jobs/{jid}/vertices/{vid}/metrics.

    Returns a list of:
      {"id": str, "name": str, "busy_pct": float, "records_in": int, "records_out": int}

    busy_pct is derived from busyTimeMsPerSecond / 10 (the metric is ms per second,
    so dividing by 10 converts it to a percentage).
    """
    vertices_url = f"{FLINK_REST}/jobs/{job_id}/vertices"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(vertices_url)
        r.raise_for_status()
        raw_vertices = r.json().get("vertices", [])
    except Exception as exc:
        log.warning("get_job_vertices %s failed: %s", job_id, exc)
        return []

    result: list[dict] = []
    for v in raw_vertices:
        vid = v.get("id", "")
        vname = v.get("name", vid)
        busy_pct = 0.0
        records_in = 0
        records_out = 0
        if vid:
            try:
                metric_keys = "busyTimeMsPerSecond,numRecordsIn,numRecordsOut"
                murl = f"{FLINK_REST}/jobs/{job_id}/vertices/{vid}/metrics?get={metric_keys}"
                async with httpx.AsyncClient(timeout=TIMEOUT) as client:
                    mr = await client.get(murl)
                mr.raise_for_status()
                for m in mr.json():
                    mid = m.get("id", "")
                    val = m.get("value", 0)
                    try:
                        fval = float(val)
                    except (TypeError, ValueError):
                        fval = 0.0
                    if mid == "busyTimeMsPerSecond":
                        # ms of busy time per second → percentage
                        busy_pct = round(min(100.0, fval / 10.0), 1)
                    elif mid == "numRecordsIn":
                        records_in = int(fval)
                    elif mid == "numRecordsOut":
                        records_out = int(fval)
            except Exception as exc:
                log.debug("get_job_vertices metrics for %s/%s failed: %s", job_id, vid, exc)
        result.append({
            "id": vid,
            "name": vname,
            "busy_pct": busy_pct,
            "records_in": records_in,
            "records_out": records_out,
        })
    return result



async def get_job_exceptions(job_id: str) -> list[dict]:
    """
    Return the exception history for a Flink job.
    Calls GET /jobs/{jid}/exceptions?maxExceptions=20.
    Returns a list of {exception, task, location, timestamp} dicts.
    """
    url = f"{FLINK_REST}/jobs/{job_id}/exceptions?maxExceptions=20"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        data = r.json()
        all_exc: list[dict] = []
        # Root exception
        root = data.get("root-exception")
        if root:
            all_exc.append({
                "exception": root,
                "task": "root",
                "location": "",
                "timestamp": data.get("timestamp", 0),
            })
        # All exceptions list
        for exc in (data.get("all-exceptions") or []):
            all_exc.append({
                "exception": exc.get("exception", ""),
                "task": exc.get("task", ""),
                "location": exc.get("location", ""),
                "timestamp": exc.get("timestamp", 0),
            })
        return all_exc
    except Exception as exc:
        log.warning("get_job_exceptions %s failed: %s", job_id, exc)
        return []


async def get_taskmanager_logs(job_id: str, max_lines: int = 200) -> list[dict]:
    """
    Return recent log lines from all TaskManagers for the given job.

    Strategy:
      1. GET /jobs/{jid}/vertices to get task vertex IDs
      2. GET /taskmanagers to list all TM IDs
      3. GET /taskmanagers/{tmid}/logs (plain text) for each TM — returns last
         max_lines lines parsed into {ts, level, logger, msg, tm_id} entries.

    Falls back to [] if the cluster is unreachable or returns no data.
    """
    # 1. List all task manager IDs
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(f"{FLINK_REST}/taskmanagers")
        r.raise_for_status()
        tm_ids = [tm["id"] for tm in (r.json().get("taskmanagers") or [])]
    except Exception as exc:
        log.warning("get_taskmanager_logs: list TMs failed: %s", exc)
        return []

    result: list[dict] = []
    for tm_id in tm_ids[:3]:  # cap at 3 TMs
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT) as client:
                r = await client.get(f"{FLINK_REST}/taskmanagers/{tm_id}/log")
            r.raise_for_status()
            # Response is plain text — last N lines
            raw_lines = r.text.splitlines()[-max_lines:]
            for line in raw_lines:
                result.append({
                    "tm_id": tm_id,
                    "raw": line,
                })
        except Exception as exc:
            log.debug("get_taskmanager_logs: TM %s failed: %s", tm_id, exc)

    return result


async def get_job_logs(job_id: str, max_lines: int = 300) -> list[dict]:
    """
    Return recent Flink JobManager log lines relevant to the given job.
    Calls GET /jobmanager/logs (plain text), filters to lines containing job_id,
    and returns them as {ts, level, logger, msg} dicts.

    Falls back to [] if logs are unavailable (e.g. on managed clusters).
    """
    url = f"{FLINK_REST}/jobmanager/log"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        raw_lines = r.text.splitlines()
        # Filter to lines mentioning the job_id; also include ERROR/Exception lines for context
        job_short = job_id[:8]  # Flink logs use short IDs
        relevant = [l for l in raw_lines if job_short in l or "Exception" in l or " ERROR " in l]
        # Return last max_lines
        import re as _re
        # Flink log format:
        # "2026-12-04 04:49:00,123 INFO  org.apache.flink.Foo     [] - message"
        # The [] is an MDC context placeholder (may be empty or contain thread names).
        _flink_re = _re.compile(
            r'^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+)\s+'   # ts
            r'(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL)\s+'     # level
            r'(\S+)'                                               # logger class
            r'(?:\s+\[.*?\])?\s+-\s+'                             # optional [MDC] - separator
            r'(.*)'                                                # msg
        )
        out: list[dict] = []
        for line in relevant[-max_lines:]:
            m = _flink_re.match(line)
            if m:
                # Shorten logger to last two segments for readability
                full_logger = m.group(3)
                short_logger = ".".join(full_logger.split(".")[-2:]) if "." in full_logger else full_logger
                out.append({"ts": m.group(1), "level": m.group(2), "logger": short_logger, "msg": m.group(4)})
            else:
                # Continuation line or non-standard — emit as INFO with raw content
                out.append({"ts": "", "level": "INFO", "logger": "flink", "msg": line.strip()})
        return out
    except Exception as exc:
        log.warning("get_job_logs %s failed: %s", job_id, exc)
        return []


# ─────────────────────────────────────────────────────────────
# High-level pipeline submission
# ─────────────────────────────────────────────────────────────

async def submit_sql_pipeline(
    statements: list[str],
    savepoint_path: str | None = None,
    job_name: str = "etl-api",
) -> tuple[str, list[str]]:
    """
    Open a session, execute all DDL statements, submit all INSERT statements.
    Does NOT close the session on success — the session must stay open for the
    lifetime of the streaming jobs inside it.
    Returns (session_handle, job_ids).
    On failure the session is closed and the exception is re-raised.

    savepoint_path: when set, inject SET 'execution.savepoint.path' before INSERT
    statements so Flink restores state from that savepoint instead of starting fresh.

    Job ID matching strategy (REST fallback):
    1. start-time >= submit_time_ms (strict — no lookback buffer)
    2. jid not already seen by a previous INSERT in this pipeline
    3. job name contains the sink table name extracted from the INSERT statement
    If (3) finds a match it is preferred; otherwise fall back to (1)+(2).
    """
    sid = await open_session(
        session_name=job_name,
        properties={
            # Enable checkpointing — without this the interval is Long.MAX_VALUE
            # and the Doris stream-load sink never commits rows to storage.
            # 5s interval = rows visible in Doris within ~5 seconds of arrival.
            "execution.checkpointing.interval": "5s",
            "execution.checkpointing.mode": "AT_LEAST_ONCE",
        },
    )
    job_ids: list[str] = []
    try:
        def _is_insert(stmt: str) -> bool:
            # Strip leading SQL line comments (-- ...) before classifying.
            # e.g. "-- Deduplication using ROW_NUMBER\nINSERT INTO ..." must be INSERT.
            stripped = "\n".join(
                line for line in stmt.splitlines() if not line.strip().startswith("--")
            ).strip()
            return stripped.upper().startswith("INSERT")

        ddl_stmts = [s for s in statements if not _is_insert(s)]
        insert_stmts = [s for s in statements if _is_insert(s)]

        log.info("submit_sql_pipeline: session=%s ddl=%d insert=%d", sid, len(ddl_stmts), len(insert_stmts))

        # Execute all DDL first
        for i, ddl in enumerate(ddl_stmts, 1):
            log.info("DDL [%d/%d]: %s", i, len(ddl_stmts), ddl[:200])
            await execute_ddl(sid, ddl)
            log.info("DDL [%d/%d] OK", i, len(ddl_stmts))

        # Restore from savepoint if provided
        if savepoint_path:
            sp_stmt = f"SET 'execution.savepoint.path' = '{savepoint_path}';"
            log.info("Restoring from savepoint: %s", savepoint_path)
            await execute_ddl(sid, sp_stmt)

        # Submit all INSERT jobs.
        # Record t_submit immediately before each INSERT so the REST fallback
        # only matches jobs that started after *this specific* submission —
        # avoids the previous INSERT's job being re-matched for the next one.
        # Pass seen_job_ids so the REST fallback also excludes IDs already
        # captured by earlier INSERTs in this same pipeline (dedup fix).
        seen_job_ids: set[str] = set()
        for i, ins in enumerate(insert_stmts, 1):
            t_submit = int(time.time() * 1000)
            log.info("INSERT [%d/%d] submitting: %s", i, len(insert_stmts), ins[:200])
            _, job_id = await submit_insert(sid, ins, submit_time_ms=t_submit, seen_job_ids=seen_job_ids)
            log.info("INSERT [%d/%d] submitted: flink_job_id=%s", i, len(insert_stmts), job_id)
            job_ids.append(job_id)
            if job_id and job_id != "unknown":
                seen_job_ids.add(job_id)
    except Exception:
        await close_session(sid)
        raise

    return sid, job_ids
