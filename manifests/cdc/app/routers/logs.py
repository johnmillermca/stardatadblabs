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
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Optional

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
