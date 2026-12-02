"""
Flink SQL Gateway REST client.
Service: flinksql-gateway.flink.svc.cluster.local:8083
API version: v3 (Flink 1.20 SQL Gateway REST API — sessions at /v3/sessions)
"""
from __future__ import annotations

import asyncio
import logging
import os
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


class FlinkError(Exception):
    pass


# ─────────────────────────────────────────────────────────────
# Session management
# ─────────────────────────────────────────────────────────────

async def open_session(session_name: str = "etl-api") -> str:
    """Open a SQL Gateway session, return session_handle."""
    url = f"{FLINK_GATEWAY}/v3/sessions"
    payload = {"sessionName": session_name, "properties": {}}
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


async def submit_insert(session_handle: str, statement: str) -> tuple[str, str]:
    """
    Submit an INSERT INTO ... SELECT streaming job.
    Returns (operation_handle, flink_job_id).
    """
    op = await execute_statement(session_handle, statement)
    status = await wait_for_operation(session_handle, op)
    if status == "FAILED":
        raise FlinkError(f"INSERT job failed. op={op}")

    # Fetch result to get the Flink job ID
    result = await fetch_result(session_handle, op)
    job_id = _extract_job_id(result)
    log.info("Flink job submitted: job_id=%s op=%s", job_id, op)
    return op, job_id


def _extract_job_id(result: dict) -> str:
    """Extract the Flink job ID from an INSERT result response."""
    # Flink SQL Gateway returns job ID in result data columns
    data = result.get("results") or result.get("data") or {}
    rows = data.get("data") or []
    columns = data.get("columns") or []

    # Try to find "job id" column
    col_names = [c.get("name", "").lower() for c in columns]
    for col_idx, name in enumerate(col_names):
        if "job" in name:
            for row in rows:
                fields = row.get("fields") or []
                if col_idx < len(fields):
                    return str(fields[col_idx])

    # Fallback: scan all fields for UUID-like string
    for row in rows:
        fields = row.get("fields") or []
        for f in fields:
            if f and len(str(f)) == 32:
                return str(f)

    return "unknown"


# ─────────────────────────────────────────────────────────────
# Job management (Flink REST API v1)
# ─────────────────────────────────────────────────────────────

async def get_job_status(job_id: str) -> dict[str, Any]:
    """
    Get live Flink job status from the REST API.
    Returns {"state": str, "name": str, "start-time": int, ...}
    """
    url = f"{FLINK_REST}/jobs/{job_id}"
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            r = await client.get(url)
        r.raise_for_status()
        return r.json()
    except Exception as exc:
        log.warning("get_job_status %s failed: %s", job_id, exc)
        return {"state": "UNKNOWN", "jid": job_id}


async def get_job_metrics(job_id: str) -> dict[str, Any]:
    """
    Get throughput/checkpoint metrics for a running job.
    Returns {"records_per_second": float, "checkpoints": int, "lag_ms": int}
    """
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


async def stop_with_savepoint(job_id: str, savepoint_dir: str = "/opt/flink/savepoints") -> str:
    """
    Stop a running Flink job with a savepoint (STOP WITH SAVEPOINT).
    Returns the savepoint path on success, or raises FlinkError.
    The stop+savepoint is triggered via the REST API and polled until complete.
    Savepoint dir must be reachable from the JobManager — the JM PVC is at /opt/flink/ha.
    """
    trigger_url = f"{FLINK_REST}/jobs/{job_id}/savepoints"
    payload = {
        "cancel-job": True,
        "target-directory": savepoint_dir,
    }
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


# ─────────────────────────────────────────────────────────────
# High-level pipeline submission
# ─────────────────────────────────────────────────────────────

async def submit_sql_pipeline(
    statements: list[str],
    savepoint_path: str | None = None,
) -> tuple[str, list[str]]:
    """
    Open a session, execute all DDL statements, submit all INSERT statements.
    Does NOT close the session on success — the session must stay open for the
    lifetime of the streaming jobs inside it.
    Returns (session_handle, job_ids).
    On failure the session is closed and the exception is re-raised.

    savepoint_path: when set, inject SET 'execution.savepoint.path' before INSERT
    statements so Flink restores state from that savepoint instead of starting fresh.
    """
    sid = await open_session()
    job_ids: list[str] = []
    try:
        ddl_stmts = [s for s in statements if not s.strip().upper().startswith("INSERT")]
        insert_stmts = [s for s in statements if s.strip().upper().startswith("INSERT")]

        # Execute all DDL first
        for ddl in ddl_stmts:
            log.info("Executing DDL: %s", ddl[:120])
            await execute_ddl(sid, ddl)

        # Restore from savepoint if provided
        if savepoint_path:
            sp_stmt = f"SET 'execution.savepoint.path' = '{savepoint_path}';"
            log.info("Restoring from savepoint: %s", savepoint_path)
            await execute_ddl(sid, sp_stmt)

        # Submit all INSERT jobs
        for ins in insert_stmts:
            log.info("Submitting INSERT: %s", ins[:120])
            _, job_id = await submit_insert(sid, ins)
            job_ids.append(job_id)
    except Exception:
        await close_session(sid)
        raise

    return sid, job_ids
