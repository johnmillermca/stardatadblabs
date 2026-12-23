"""
CDC API — pipeline logs router.

Logs are stored as plain text files on the cdc-staging PVC:
  /staging/logs/pipeline-{id}.log

Each line format:
  2026-12-16 22:44:17 INFO  [capture] message text…

Endpoints:
  GET  /api/cdc/logs/{source_id}            — tail last 1000 lines (all phases)
  GET  /api/cdc/logs/{source_id}/raw        — raw plain-text tail of the log file (newest-first)
  GET  /api/cdc/logs/{source_id}/capture    — capture phase only
  GET  /api/cdc/logs/{source_id}/routing    — routing phase only
  GET  /api/cdc/logs/{source_id}/apply      — apply phase only
  GET  /api/cdc/logs/{source_id}/snapshot   — snapshot phase only (MongoDB initial load progress)
  GET  /api/cdc/logs/{source_id}/flink      — [flink] phase only (TM/JM forwarded lines)
  GET  /api/cdc/logs/{source_id}/actions    — [START]/[STOP] action entries only
  POST /api/cdc/logs/{source_id}/refresh    — force a log refresh from Flink (no-op, kept for compat)
"""
from __future__ import annotations

import os
import re
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import httpx
from fastapi import APIRouter, Query
from fastapi.responses import PlainTextResponse

router = APIRouter(prefix="/api/cdc/logs", tags=["logs"])

LOG_DIR = Path(os.getenv("CDC_LOG_DIR",
                          os.path.join(os.getenv("CDC_STAGING_BASE", "/staging"), "logs")))


def _log_path(source_id: int) -> Path:
    return LOG_DIR / f"pipeline-{source_id}.log"


def _parse_line(line: str) -> Optional[dict]:
    """
    Parse a log line into a dict the console expects.
    Format: "2026-12-16 22:44:17 INFO  [capture] message…"
    Returns None if the line can't be parsed.
    """
    line = line.rstrip("\n")
    if not line:
        return None
    try:
        # timestamp is first 19 chars: "2026-12-16 22:44:17"
        ts    = line[:19]
        rest  = line[20:].lstrip()
        # level is next token
        parts = rest.split(" ", 1)
        level = parts[0].strip()
        rest2 = parts[1].lstrip() if len(parts) > 1 else ""
        # phase is in [brackets]
        phase = ""
        message = rest2
        if rest2.startswith("["):
            end = rest2.find("]")
            if end != -1:
                phase   = rest2[1:end]
                message = rest2[end+1:].lstrip()
        return {
            "created_at": ts,
            "level":      level,
            "phase":      phase,
            "message":    message,
        }
    except Exception:
        return {"created_at": "", "level": "INFO", "phase": "", "message": line}


def _tail_file(source_id: int, limit: int = 1000,
               phase_filter: str = "", level_filter: str = "") -> list[dict]:
    """
    Read the last `limit` matching lines from the pipeline log file.
    Returns lines newest-first (reversed).
    """
    path = _log_path(source_id)
    if not path.exists():
        return []

    # Efficient tail: read last `limit` lines using a deque
    with path.open("r", encoding="utf-8", errors="replace") as f:
        raw_lines = deque(f, maxlen=limit * 4)   # over-read to allow for filtering

    results = []
    for line in reversed(raw_lines):
        parsed = _parse_line(line)
        if not parsed:
            continue
        # Phase filter
        if phase_filter == "actions":
            # Action entries: [START], [STOP], [DELETE], [ADD TABLE], [BULK ADD],
            # [DATA REFRESH], [BULK REFRESH]
            msg = parsed.get("message", "")
            if not any(msg.startswith(tag) for tag in (
                "[START]", "[STOP]", "[DELETE]", "[ADD TABLE]",
                "[BULK ADD]", "[DATA REFRESH]", "[BULK REFRESH]",
            )):
                continue
        elif phase_filter == "warnings":
            if parsed["level"] not in ("WARN", "ERROR"):
                continue
        elif phase_filter == "errors":
            if parsed["level"] != "ERROR":
                continue
        elif phase_filter:
            if parsed["phase"] != phase_filter:
                continue
        else:
            # Default "All" view: exclude high-frequency routing checkpoint noise
            if parsed["phase"] == "routing":
                continue
        # Level filter
        if level_filter and parsed["level"] != level_filter:
            continue
        results.append(parsed)
        if len(results) >= limit:
            break

    return results


# ─────────────────────────────────────────────────────────────────────────────
# GET /{source_id}  — all phases, last 1000 lines
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{source_id}")
async def get_logs(
    source_id: int,
    phase: Optional[str] = Query(None, description="capture|routing|apply|warnings|errors"),
    level: Optional[str] = Query(None, description="INFO|WARN|ERROR"),
    limit: int = Query(1000, le=5000),
):
    logs = _tail_file(source_id, limit=limit,
                      phase_filter=phase or "",
                      level_filter=level or "")
    return {"source_id": source_id, "count": len(logs), "source": "file", "logs": logs}


@router.get("/{source_id}/capture")
async def capture_logs(source_id: int, limit: int = Query(1000, le=5000)):
    logs = _tail_file(source_id, limit=limit, phase_filter="capture")
    return {"source_id": source_id, "phase": "capture", "count": len(logs), "logs": logs}


@router.get("/{source_id}/routing")
async def routing_logs(source_id: int, limit: int = Query(1000, le=5000)):
    logs = _tail_file(source_id, limit=limit, phase_filter="routing")
    return {"source_id": source_id, "phase": "routing", "count": len(logs), "logs": logs}


@router.get("/{source_id}/apply")
async def apply_logs(source_id: int, limit: int = Query(1000, le=5000)):
    logs = _tail_file(source_id, limit=limit, phase_filter="apply")
    return {"source_id": source_id, "phase": "apply", "count": len(logs), "logs": logs}


@router.get("/{source_id}/snapshot")
async def snapshot_logs(source_id: int, limit: int = Query(1000, le=5000)):
    """Return snapshot-phase lines (MongoDB initial load progress, Doris commit counts)."""
    logs = _tail_file(source_id, limit=limit, phase_filter="snapshot")
    return {"source_id": source_id, "phase": "snapshot", "count": len(logs), "logs": logs}


@router.get("/{source_id}/flink")
async def flink_logs(source_id: int, limit: int = Query(1000, le=5000)):
    """Return [flink] phase lines forwarded from Flink TM/JM logs by the monitor."""
    logs = _tail_file(source_id, limit=limit, phase_filter="flink")
    return {"source_id": source_id, "phase": "flink", "count": len(logs), "logs": logs}


@router.get("/{source_id}/actions")
async def action_logs(source_id: int, limit: int = Query(1000, le=5000)):
    """Return only [START] and [STOP] action entries for this pipeline."""
    logs = _tail_file(source_id, limit=limit, phase_filter="actions")
    return {"source_id": source_id, "phase": "actions", "source": "file", "count": len(logs), "logs": logs}


@router.get("/{source_id}/raw", response_class=PlainTextResponse)
async def raw_logs(source_id: int, lines: int = Query(500, le=2000)):
    """
    Return the last N lines of the pipeline log file as plain text, newest-first.
    No parsing, no filtering — exactly what is on disk.
    """
    path = _log_path(source_id)
    if not path.exists():
        return PlainTextResponse(
            f"No log file found at {path}\n"
            f"Logs are written here when the pipeline first starts.",
            media_type="text/plain; charset=utf-8",
        )
    with path.open("r", encoding="utf-8", errors="replace") as f:
        raw = list(deque(f, maxlen=lines))
    # Reverse so newest lines are at the top
    raw.reverse()
    return PlainTextResponse("".join(raw), media_type="text/plain; charset=utf-8")


@router.post("/{source_id}/refresh")
async def refresh_logs(source_id: int):
    """Kept for API compatibility — logs now come from OS file, no DB refresh needed."""
    return {"ok": True, "source": "file",
            "message": "Logs are written directly to /staging/logs/pipeline-{id}.log"}


# ─── GET /{source_id}/progress — live structured progress from Flink REST ─────
#
# Hits Flink REST directly (no DB) and returns a rich JSON snapshot:
#   - replication phase (initial_load / incremental)
#   - rows read by source, rows loaded to Doris
#   - bytes loaded, flush count
#   - oplog lag, change rate
#   - last checkpoint id/age/duration
#   - job uptime, state
#   - Doris flush error count
#
# Used by the UI progress card which auto-refreshes every 10 s.
# ─────────────────────────────────────────────────────────────────────────────

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")


def _agg_metrics(raw: list, suffix: str) -> float:
    """
    Aggregate metric values whose ID ends with `.{suffix}` or `.{anything}_{suffix}`.
    The Doris connector prefixes metrics with the table name, e.g.:
      "ods_mongo_cache_testing_products_totalFlushLoadedRows"
    so we match both `.totalFlushLoadedRows` and `_totalFlushLoadedRows`.
    """
    total = 0.0
    for m in raw:
        mid = m.get("id", "")
        if mid.endswith(f".{suffix}") or mid.endswith(f"_{suffix}") or mid == suffix:
            try:
                v = float(m.get("value") or 0)
                if v > 0:
                    total += v
            except Exception:
                pass
    return total


def _last_str(raw: list, suffix: str) -> str:
    for m in reversed(raw):
        if m.get("id", "").endswith(f".{suffix}"):
            val = m.get("value") or ""
            if val and val not in ("null", ""):
                return val
    return ""


@router.get("/{source_id}/progress")
async def live_progress(source_id: int, flink_job_id: Optional[str] = Query(None)):
    """
    Live replication progress for one pipeline — hits Flink REST directly.

    Pass ?flink_job_id=<jid> (the pipeline's current flink_job_id from the
    source detail API).  Returns rows, bytes, phase, lag, checkpoint, uptime.
    If no job ID is supplied the endpoint returns an empty skeleton so the UI
    can still render.
    """
    if not flink_job_id or flink_job_id in ("pending", "unreachable", "unknown", "error", ""):
        return {"source_id": source_id, "available": False, "reason": "no active job"}

    # Strip compound job_id format "capture:JID,apply:JID" — take the capture job
    jid = flink_job_id.split(",")[0]
    if ":" in jid:
        jid = jid.split(":")[1]

    try:
        async with httpx.AsyncClient(timeout=10) as client:

            # ── Job overview ────────────────────────────────────────────
            jr = await client.get(f"{FLINK_REST}/jobs/{jid}")
            if jr.status_code != 200:
                return {"source_id": source_id, "available": False, "reason": f"job not found: {jr.status_code}"}
            job = jr.json()
            state   = job.get("state", "UNKNOWN")
            start_ms = job.get("start-time", 0)
            uptime_s = int((datetime.now(timezone.utc).timestamp() * 1000 - start_ms) / 1000) if start_ms else 0
            # One Flink job per table (cdc-capture-<type>-<pid>[-<table>]): report ALL live
            # jobs of the pipeline, not just the one whose id the caller passed.
            _m = re.match(r"^(cdc-capture-[a-z]+-\d+)(-.+)?$", job.get("name", ""))
            sibling_ids = [jid]
            if _m:
                ov = await client.get(f"{FLINK_REST}/jobs/overview")
                if ov.status_code == 200:
                    sibling_ids = [j["jid"] for j in ov.json().get("jobs", [])
                                   if j.get("state") == "RUNNING"
                                   and (j["name"] == _m.group(1) or j["name"].startswith(_m.group(1) + "-"))]
                if jid not in sibling_ids and state == "RUNNING":
                    sibling_ids.append(jid)
            verts = []
            restored_ids: set = set()
            streaming_ids: set = set()
            for _sj in sibling_ids:
                _jr = job if _sj == jid else (await client.get(f"{FLINK_REST}/jobs/{_sj}")).json()
                verts += [(_sj, _v) for _v in _jr.get("vertices", [])]
                _cr = await client.get(f"{FLINK_REST}/jobs/{_sj}/checkpoints")
                if _cr.status_code == 200 and _cr.json().get("latest", {}).get("restored"):
                    restored_ids.add(_sj)

            # ── Vertex metrics (all fused into one vertex for CDC jobs) ─
            src_rows = sink_rows = sink_bytes = sink_flushes = sink_errors = 0.0
            lag_ms_val = None
            rate_val = 0.0
            idle_ms = 0.0

            for vjid, v in verts:
                vid = v["id"]

                # Step 1: list all metric IDs for this vertex (no ?get=)
                # Flink embeds operator names in metric IDs, e.g.:
                #   "0.Source__src_mongo[620].numRecordsOut"
                # Querying with short suffix "0.numRecordsOut" returns value=0.
                # We must use the exact full IDs.
                meta_r = await client.get(f"{FLINK_REST}/jobs/{vjid}/vertices/{vid}/metrics")
                all_ids = [m["id"] for m in (meta_r.json() if meta_r.status_code == 200 else [])]

                # Step 2: filter to the suffixes we care about
                wanted_sfxs = [
                    "numRecordsOut", "numRecordsOutPerSecond",
                    "currentEmitEventTimeLag", "sourceIdleTime",
                    "numRecordsSend", "numBytesSend",
                    "totalFlushLoadedRows", "totalFlushSucceededNumber",
                    "totalFlushLoadBytes", "totalFlushFailedNumber",
                    "numRecordsSendErrors",
                    "successfulCommittables", "pendingCommittables",
                ]
                wanted = [i for i in all_ids if any(
                    i.endswith(f".{s}") or i.endswith(f"_{s}") for s in wanted_sfxs)]
                if not wanted:
                    continue

                # Step 3: fetch values in chunks of 20 IDs to stay within URL limits.
                # Flink operator names are long; a single query with 60+ IDs exceeds
                # the 4096-byte URL limit and returns 404.
                raw: list = []
                chunk_size = 20
                for chunk_start in range(0, len(wanted), chunk_size):
                    chunk = wanted[chunk_start:chunk_start + chunk_size]
                    mr = await client.get(
                        f"{FLINK_REST}/jobs/{vjid}/vertices/{vid}/metrics?get={','.join(chunk)}"
                    )
                    if mr.status_code == 200:
                        raw.extend(mr.json())

                # Only the CDC source operator; chained operators would multiply the count.
                src_only       = [m for m in raw if "Source__" in m.get("id", "")] or raw
                src_rows      += _agg_metrics(src_only, "numRecordsOut")
                rate_val      += _agg_metrics(src_only, "numRecordsOutPerSecond")
                _idle          = _agg_metrics(raw, "sourceIdleTime")
                idle_ms        = max(idle_ms, _idle)
                raw_lag        = _agg_metrics(raw, "currentEmitEventTimeLag")
                if raw_lag > 0:
                    lag_ms_val = max(lag_ms_val or 0, int(raw_lag))
                if raw_lag > 0 or _idle > 10_000:
                    streaming_ids.add(vjid)

                sink_rows     += _agg_metrics(raw, "totalFlushLoadedRows") or _agg_metrics(raw, "numRecordsSend")
                sink_bytes    += _agg_metrics(raw, "totalFlushLoadBytes")  or _agg_metrics(raw, "numBytesSend")
                sink_flushes  += _agg_metrics(raw, "totalFlushSucceededNumber")
                sink_errors   += _agg_metrics(raw, "totalFlushFailedNumber") + _agg_metrics(raw, "numRecordsSendErrors")

            # ── Determine phase ─────────────────────────────────────────
            # A job restored from a checkpoint/savepoint never does an initial snapshot.
            snapshotting = [j for j in sibling_ids if j not in restored_ids and j not in streaming_ids]
            phase = "initial_load" if snapshotting else "incremental"

            # ── Checkpoint info ─────────────────────────────────────────
            ckpt = {}
            cr = await client.get(f"{FLINK_REST}/jobs/{jid}/checkpoints")
            if cr.status_code == 200:
                cd = cr.json()
                counts = cd.get("counts", {})
                latest = cd.get("latest", {}).get("completed", {})
                ckpt_age_s = None
                if latest and latest.get("trigger_timestamp"):
                    ckpt_age_s = int(
                        (datetime.now(timezone.utc).timestamp() * 1000
                         - latest["trigger_timestamp"]) / 1000
                    )
                ckpt = {
                    "id":           latest.get("id"),
                    "age_s":        ckpt_age_s,
                    "duration_ms":  latest.get("end_to_end_duration"),
                    "size_bytes":   latest.get("state_size"),
                    "total":        counts.get("total", 0),
                    "failed":       counts.get("failed", 0),
                    "completed":    counts.get("completed", 0),
                }

        return {
            "source_id":    source_id,
            "available":    True,
            "job_id":       jid,
            "state":        state,
            "uptime_s":     uptime_s,
            "phase":        phase,
            "source": {
                "rows_read":    int(src_rows),
                "rate_per_sec": round(rate_val, 2),
                "idle_ms":      int(idle_ms),
            },
            "sink": {
                "rows_to_doris": int(sink_rows),
                "bytes_loaded":  int(sink_bytes),
                "mb_loaded":     round(sink_bytes / 1024 / 1024, 2),
                "flush_ok":      int(sink_flushes),
                "flush_errors":  int(sink_errors),
            },
            "lag_ms":       lag_ms_val,
            "checkpoint":   ckpt,
        }

    except Exception as e:
        return {"source_id": source_id, "available": False, "reason": str(e)}
