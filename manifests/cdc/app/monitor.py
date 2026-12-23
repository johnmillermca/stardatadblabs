"""
CDC monitor — runs every 30 seconds as a sidecar.

Reads Flink job metrics for each running pipeline and writes to:
  - cdc_app.metric        (lag, changes/s, checkpoint age)
  - /staging/logs/pipeline-{id}.log  (capture / routing / apply structured logs)
  - cdc_app.alert         (opens / closes lag, oplog, checkpoint alerts)

IMPORTANT — multi-pod deduplication:
  The deployment runs 2 replicas, each with a cdc-monitor sidecar, all sharing
  the same staging PVC.  Without coordination both monitors write identical log
  lines every 30 s, doubling every entry.

  Fix: a PVC-based leader-election file lock.
    /staging/logs/.monitor_leader   — written by the winning pod with its PID + hostname
    /staging/logs/.monitor_lock     — flock(2) exclusive lock file

  Only the pod that holds the exclusive lock on .monitor_lock writes log lines
  or metric rows.  The other pod still collects metrics (so DB rows are written
  by both; that's acceptable and idempotent) but skips the write_log_line calls.

  The lock is non-blocking.  If the leader pod crashes the other pod immediately
  acquires the lock on its next 30-s cycle.

Usage:
  python -m app.monitor --interval 30
"""
from __future__ import annotations

import argparse
import asyncio
import fcntl
import logging
import os
import socket
import threading
from datetime import datetime
from pathlib import Path

import httpx
from sqlalchemy import select

from app.database import get_session_factory, init_db
from app.models import Alert, Connection, Metric, Pipeline, PipelineSetting, PipelineTable, Setting

log = logging.getLogger(__name__)

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")

DEFAULT_LAG_THRESHOLD_MS = 300_000  # 5 minutes

# ─── OS log file helpers ───────────────────────────────────────────────────────
_LOG_DIR    = Path(os.getenv("CDC_LOG_DIR",
                              os.path.join(os.getenv("CDC_STAGING_BASE", "/staging"), "logs")))
_file_lock  = threading.Lock()
_MAX_BYTES  = 50 * 1024 * 1024

# ─── Leader-election lock (shared PVC) ────────────────────────────────────────
# Only the monitor that holds an exclusive flock on .monitor_lock writes log lines.
_LOCK_PATH   = _LOG_DIR / ".monitor_lock"
_LEADER_PATH = _LOG_DIR / ".monitor_leader"
_HOSTNAME    = socket.gethostname()
_lock_fd: int | None = None   # file descriptor of the lock file (held open for life of process)


def _acquire_leader_lock() -> bool:
    """
    Try to acquire an exclusive non-blocking flock on the leader lock file.
    Returns True if this process IS the leader (holds the lock), False otherwise.
    The lock is kept open for the lifetime of the process — no explicit release.
    """
    global _lock_fd
    try:
        _LOG_DIR.mkdir(parents=True, exist_ok=True)
        if _lock_fd is None:
            _lock_fd = os.open(str(_LOCK_PATH), os.O_CREAT | os.O_RDWR, 0o644)
        fcntl.flock(_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # We hold the lock — write our identity
        os.lseek(_lock_fd, 0, os.SEEK_SET)
        os.ftruncate(_lock_fd, 0)
        os.write(_lock_fd, f"{os.getpid()}@{_HOSTNAME}\n".encode())
        os.fsync(_lock_fd)
        return True
    except BlockingIOError:
        return False
    except Exception as exc:
        log.debug("Leader lock error: %s", exc)
        return False


def write_log_line(pipeline_id: int, phase: str, level: str, message: str) -> None:
    """
    Append one log line to the pipeline's OS log file on the PVC.
    Only the leader monitor (the one holding the flock) actually writes;
    the follower monitor silently skips to prevent duplicate lines.
    """
    if not _acquire_leader_lock():
        return  # follower pod — skip write
    try:
        _LOG_DIR.mkdir(parents=True, exist_ok=True)
        path = _LOG_DIR / f"pipeline-{pipeline_id}.log"
        ts   = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        line = f"{ts} {level:<5} [{phase}] {message}\n"
        with _file_lock:
            if path.exists() and path.stat().st_size > _MAX_BYTES:
                bak = path.with_suffix(".log.1")
                bak.unlink(missing_ok=True)
                path.rename(bak)
            with path.open("a", encoding="utf-8") as f:
                f.write(line)
    except Exception as exc:
        log.debug("Could not write pipeline log file: %s", exc)


# ─────────────────────────────────────────────────────────────────────────────
# Per-pipeline previous-snapshot store — used to compute DELTA metrics.
#
# Instead of logging cumulative counters (rows_read_total=1,200,321) which are
# meaningless for large tables, every 30-second cycle we compute:
#   rows_this_interval  = current_total - previous_total
#   doris_this_interval = current_doris - previous_doris
# and log those alongside the current rate.  This tells the user exactly how
# many rows moved in the last 30 s, not how many have moved since the job started.
# ─────────────────────────────────────────────────────────────────────────────
_prev_metrics: dict[int, dict] = {}   # {pipeline_id: {"jobs": {jid: counters}, "ts"}}
_last_periodic: dict[tuple[int, str], str] = {}


def _compute_delta(pipeline_id: int, per_job: dict) -> dict:
    """
    Return per-interval deltas vs the previous cycle.

    per_job = {flink_job_id: {"src": .., "sink": .., "bytes": .., "flushes": ..}} holds the
    CUMULATIVE counters of every live job.  Deltas are computed PER JOB and then summed, so a
    job that appears (table started / refreshed) or disappears (table stopped) can never make
    the pipeline total go backwards and hide rows.  A job seen for the first time counts in
    full: its counters started at 0 when it was submitted.
    """
    now  = datetime.utcnow().timestamp()
    prev = _prev_metrics.get(pipeline_id)
    _prev_metrics[pipeline_id] = {"jobs": per_job, "ts": now}
    if prev is None:
        # First cycle after monitor start — no baseline yet
        return {"first_cycle": True,
                "src_delta": 0, "sink_delta": 0, "bytes_delta": 0,
                "flush_delta": 0, "interval_s": 0}

    out = {"src": 0, "sink": 0, "bytes": 0.0, "flushes": 0, "dropped": 0}
    for jid, cur in per_job.items():
        old = prev["jobs"].get(jid, {})
        for k in out:
            d = cur[k] - old.get(k, 0)
            out[k] += d if d > 0 else (cur[k] if jid not in prev["jobs"] else 0)
    return {
        "first_cycle":  False,
        "src_delta":    int(out["src"]),
        "sink_delta":   int(out["sink"]),
        "bytes_delta":  out["bytes"],
        "flush_delta":  int(out["flushes"]),
        "dropped_delta": int(out["dropped"]),
        "interval_s":   round(max(now - prev["ts"], 1.0), 1),
    }


def write_periodic_log_line(pipeline_id: int, phase: str, level: str, message: str,
                            dedup_key: str | None = None) -> None:
    """
    Like write_log_line but suppresses consecutive writes where the meaningful
    content hasn't changed.

    dedup_key: the value used to detect "nothing changed".  Defaults to the
    full message (old behaviour).  Pass a stable key (e.g. checkpoint_id,
    or the integer-hour bucket of a retention window) to avoid spurious writes
    caused by monotonically-increasing fields like age= or timestamp.
    One-time event lines (START, STOP, errors) must use write_log_line directly.
    """
    key = (pipeline_id, phase)
    dk  = dedup_key if dedup_key is not None else message
    if _last_periodic.get(key) == dk:
        return   # unchanged — skip duplicate
    _last_periodic[key] = dk
    write_log_line(pipeline_id, phase, level, message)


# ─────────────────────────────────────────────────────────────────────────────

async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=10) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


# ─── Flink TM/JM log integration ─────────────────────────────────────────────
_TM_KEEP = [
    "ERROR", "Exception", "Caused by", "WARN",
    "DorisCommitter", "DorisStreamLoad", "stream load",
    "SplitFetcher", "SourceReaderBase", "IncrementalSourceReader",
    "MongoDBStreamFetchTask", "MongoUtils",
    "snapshot", "commit txn", "load result",
    "Successfully submitted", "Finished reading", "Adding split", "stream-split",
    "Split enumerator", "Checkpoint barrier", "checkpoint completed",
    "DorisException", "DorisRuntimeException",
    # Debezium / connector exceptions — must always surface
    "DebeziumException", "db history topic", "re-execute the snapshot",
    "failure cause",         # "switched from RUNNING to FAILED with failure cause:"
    "FAILED with failure",   # task failure line
    "received uncaught exception",
    "Received uncaught exception",
]
_TM_SKIP = [
    # Flink job lifecycle noise — these lines appear hundreds of times on each restart
    # NOTE: "switched from state RUNNING to RESTARTING" is filtered but
    # "switched from RUNNING to FAILED with failure cause" is kept via _TM_KEEP above.
    "switched from state RUNNING to RESTARTING",
    "switched from state RESTARTING to RUNNING",
    "switched from state CREATED to RUNNING",
    "StandaloneDispatcher",          # job submission internals
    "JobMaster",                     # job master lifecycle noise
    "Submitting job",                # submission internals
    "Received JobGraph",             # submission internals
    "Using restart back off",        # restart strategy log
    "failover strategy",             # Flink failover log
    "Initializing job",              # init log
    "Starting execution",            # start log
    "ResourceManager",               # RM registration noise
    "Registering TaskManager",       # TM registration
    "Connecting to ResourceManager", # connection noise
    "LeaderRetrievalService",        # Pekko/ZK leader noise
    "AkkaRpcService",                # Akka internals
    "RpcEndpoint",                   # RPC internals
    "HeartbeatManager",              # heartbeat internal
    "Heartbeat of ResourceManager",  # heartbeat internal
    # Metric / GC noise
    "Name collision", "pendingCommittables",
    "Received heartbeat", "NioEventLoop", "netty",
    "GCMetrics", "GarbageCollector", "MetricGroup",
    "deprecated configuration key",
    # Checkpoint internals (verbose, not useful at this level)
    "Registering checkpoint",
    "Acknowledged checkpoint",
    "Received ack",
]

_tm_seen: dict[int, set] = {}


async def _fetch_and_log_tm_lines(pipeline_id: int, job_name: str) -> None:
    """
    Fetch Flink TM/JM log lines for this pipeline's job and write new ones to
    the pipeline log under [flink] phase.  Already-seen lines are deduplicated
    using a (timestamp-prefix, message-tail) key.
    """
    seen = _tm_seen.setdefault(pipeline_id, set())
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            tms_r = await client.get(f"{FLINK_REST}/taskmanagers")
            tms_r.raise_for_status()
            tms = tms_r.json().get("taskmanagers", [])
            if not tms:
                return

            tm_raws: list[str] = []
            for tm in tms:
                tm_id  = tm["id"]
                logs_r = await client.get(f"{FLINK_REST}/taskmanagers/{tm_id}/logs")
                logs_r.raise_for_status()
                log_files = logs_r.json().get("logs", [])
                if not log_files:
                    continue
                lf        = sorted(log_files, key=lambda x: x.get("size", 0), reverse=True)[0]
                log_name  = lf["name"]
                log_size  = lf.get("size", 0)
                fetch_bytes = min(log_size, 64 * 1024)   # 64 KB per TM — prevents OOM (was 300 KB)
                start_byte  = log_size - fetch_bytes
                chunk_r = await client.get(
                    f"{FLINK_REST}/taskmanagers/{tm_id}/logs/{log_name}",
                    headers={"Range": f"bytes={start_byte}-"},
                )
                tm_raws.append(chunk_r.text)
            raw = "\n".join(tm_raws)

            # Also fetch JM log
            jm_logs_r = await client.get(f"{FLINK_REST}/jobmanager/logs")
            jm_log_files = jm_logs_r.json().get("logs", []) if jm_logs_r.status_code == 200 else []
            jm_raw = ""
            if jm_log_files:
                jlf      = sorted(jm_log_files, key=lambda x: x.get("size", 0), reverse=True)[0]
                jl_name  = jlf["name"]
                jl_size  = jlf.get("size", 0)
                jl_start = jl_size - min(jl_size, 64 * 1024)   # 64 KB for JM too (was 100 KB)
                jm_r = await client.get(
                    f"{FLINK_REST}/jobmanager/logs/{jl_name}",
                    headers={"Range": f"bytes={jl_start}-"},
                )
                jm_raw = jm_r.text if jm_r.status_code in (200, 206) else ""

        combined = raw + "\n" + jm_raw
        raw = ""       # release immediately — don't hold all TM text in memory
        jm_raw = ""

        # Track whether we are inside an exception block that belongs to this
        # job.  "Caused by" / stack-trace lines don't repeat the job name so
        # we must let them through once we have seen a matching context line.
        _in_exc_ctx: bool = False

        for line in combined.splitlines():
            if not line.strip():
                _in_exc_ctx = False
                continue
            if any(p in line for p in _TM_SKIP):
                _in_exc_ctx = False
                continue
            if not any(p in line for p in _TM_KEEP):
                _in_exc_ctx = False
                continue

            # Job-name filter: pass lines that contain the job name, OR lines
            # that are critical exception lines (DebeziumException, db history
            # topic) which never carry a job name in Flink TM logs.
            line_has_job = (not job_name) or (job_name in line)
            is_critical_exc = (
                "DebeziumException" in line
                or "db history topic" in line
                or "re-execute the snapshot" in line
            )
            is_exc_continuation = (
                _in_exc_ctx and (
                    line.strip().startswith("Caused by")
                    or line.strip().startswith("\tat ")
                    or line.strip().startswith("at ")
                )
            )
            if not line_has_job and not is_exc_continuation and not is_critical_exc:
                continue

            # If this line names the job AND is an error/exception line, enter
            # exception-context mode so the subsequent Caused-by chain passes.
            if line_has_job and ("Exception" in line or "failure cause" in line
                                 or "FAILED with failure" in line
                                 or "Caused by" in line):
                _in_exc_ctx = True
            elif line_has_job:
                _in_exc_ctx = False  # normal matched line, reset context

            key = (line[:23], line[-80:])
            if key in seen:
                continue
            seen.add(key)

            level = "INFO"
            if "ERROR" in line or "Exception" in line or "Caused by" in line:
                level = "ERROR"
            elif "WARN" in line:
                level = "WARN"

            msg = line
            try:
                rest = line[24:].lstrip()
                parts = rest.split(None, 2)
                if len(parts) >= 3:
                    segs   = parts[1].rstrip(".").split(".")
                    logger = ".".join(segs[-2:]) if len(segs) >= 2 else parts[1]
                    body   = parts[2]
                    if body.startswith("[]"):
                        body = body[2:].lstrip(" -")
                    msg = f"[{logger}] {body.rstrip()}"
            except Exception:
                pass

            write_log_line(pipeline_id, "flink", level, msg)

        if len(seen) > 2000:
            _tm_seen[pipeline_id] = set(list(seen)[-1000:])

    except Exception as exc:
        log.debug("Could not fetch Flink TM logs for pipeline %d: %s", pipeline_id, exc)


async def _get_lag_threshold(session, pipeline_id: int) -> int:
    ps = (await session.execute(
        select(PipelineSetting).where(
            PipelineSetting.pipeline_id == pipeline_id,
            PipelineSetting.key == "lag_alert_threshold_s",
        )
    )).scalar_one_or_none()
    if ps:
        return int(float(ps.value)) * 1000

    ws = (await session.execute(
        select(Setting).where(Setting.key == "lag_alert_threshold_s")
    )).scalar_one_or_none()
    if ws:
        return int(float(ws.value)) * 1000

    return DEFAULT_LAG_THRESHOLD_MS


def _extract_job_ids(raw: str) -> dict[str, str]:
    if not raw:
        return {}
    result: dict[str, str] = {}
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        if ":" in token:
            parts = token.split(":")
            if len(parts) == 2:
                result[parts[0]] = parts[1]
            elif len(parts) >= 3:
                result[f"{parts[0]}:{parts[1]}"] = parts[2]
        else:
            result["capture"] = token
    return result


async def collect_metrics() -> None:
    factory = get_session_factory()
    async with factory() as session:
        pipelines = (await session.execute(
            select(Pipeline).where(Pipeline.status.in_(["running", "snapshotting", "starting"]))
        )).scalars().all()

        for p in pipelines:
            if not p.flink_job_id or p.flink_job_id in ("pending", "unreachable", "unknown", "error"):
                continue

            job_ids        = _extract_job_ids(p.flink_job_id)
            capture_job_id = job_ids.get("capture")
            monitor_job_id = capture_job_id or next(iter(job_ids.values()), None)
            if not monitor_job_id:
                continue

            try:
                # Each table runs as its own Flink job named cdc-capture-<type>-<pid>[-<table>].
                # Aggregate over ALL live jobs of this pipeline, not only the tracked one.
                prefix = f"cdc-capture-{p.source_type.lower()}-{p.id}"
                try:
                    sibling_ids = [
                        j["jid"] for j in (await _flink_get("/jobs/overview")).get("jobs", [])
                        if j.get("state") == "RUNNING"
                        and (j.get("name") == prefix or j.get("name", "").startswith(prefix + "-"))
                    ]
                except Exception:
                    sibling_ids = []
                overview = await _flink_get(f"/jobs/{monitor_job_id}")
                if overview.get("state") != "RUNNING" and sibling_ids:
                    # tracked job was stopped (e.g. one table stopped) but others still run
                    monitor_job_id = sibling_ids[0]
                    overview = await _flink_get(f"/jobs/{monitor_job_id}")
                state = overview.get("state", "UNKNOWN")
                if monitor_job_id not in sibling_ids and state == "RUNNING":
                    sibling_ids.append(monitor_job_id)
                if not sibling_ids:
                    sibling_ids = [monitor_job_id]
                vertex_iter: list = []
                job_restored: dict = {}
                job_streaming: dict = {}
                for _sj in sibling_ids:
                    _ov = overview if _sj == monitor_job_id else await _flink_get(f"/jobs/{_sj}")
                    vertex_iter += [(_sj, _v) for _v in _ov.get("vertices", [])]
                    job_streaming[_sj] = False
                    try:
                        # Flink reports a restore from checkpoint/savepoint (our table
                        # Start, or a failover) — that is never an initial snapshot.
                        _ck = await _flink_get(f"/jobs/{_sj}/checkpoints")
                        job_restored[_sj] = bool(_ck.get("latest", {}).get("restored"))
                    except Exception:
                        job_restored[_sj] = False

                status_map = {
                    "RUNNING":    "running",
                    "FINISHED":   "stopped",
                    "CANCELED":   "stopped",
                    "FAILED":     "error",
                    "RESTARTING": "starting",
                }
                new_status = status_map.get(state)
                if new_status and new_status != p.status:
                    if not (p.status == "snapshotting" and new_status == "starting"):
                        p.status = new_status
                        if new_status == "error":
                            exc = overview.get("exceptions", {})
                            p.error_msg = (exc.get("root-exception") or
                                           exc.get("truncated") or
                                           f"Flink state: {state}")
                        log.info("Pipeline %d status synced from Flink: %s", p.id, new_status)

                # ── Surface Flink exceptions into the Pipeline log ───────────
                # When a job is RESTARTING (crash-loop), fetch the latest
                # root exception from /jobs/{id}/exceptions and write the
                # human-readable root cause directly into the Pipeline log.
                # We deduplicate by exception timestamp so each distinct
                # failure is logged exactly once.
                if state in ("RESTARTING", "FAILED"):
                    try:
                        exc_resp = await _flink_get(f"/jobs/{monitor_job_id}/exceptions")
                        root_exc = exc_resp.get("root-exception", "")
                        exc_ts   = exc_resp.get("timestamp", 0)
                        if root_exc and exc_ts:
                            # Extract the root cause line (last "Caused by:" entry)
                            root_lines = [l.strip() for l in root_exc.splitlines()
                                          if l.strip().startswith("Caused by:")]
                            root_cause = root_lines[-1] if root_lines else root_exc.splitlines()[0]
                            # Strip "Caused by: " prefix for cleaner display
                            root_cause = root_cause.replace("Caused by: ", "", 1)
                            write_periodic_log_line(
                                p.id, "capture", "ERROR",
                                f"Flink job {state}: {root_cause}",
                                dedup_key=f"flink_exc_{exc_ts}",
                            )
                    except Exception:
                        pass

                lag_ms               = None
                changes_per_sec      = None
                redo_log_name        = None
                redo_log_scn_low     = None
                redo_log_scn_high    = None
                src_rows_out_total   = 0.0
                sink_rows_sent_total = 0.0
                sink_rows_doris_total= 0.0
                sink_flushes_ok      = 0.0
                sink_load_bytes      = 0.0
                per_job: dict        = {}
                source_idle_ms       = 0.0

                try:
                    for _jid, v in vertex_iter:
                        vid = v["id"]

                        def _agg(raw: list, suffix: str) -> float:
                            total = 0.0
                            for m in raw:
                                mid = m.get("id", "")
                                if (mid.endswith(f".{suffix}") or
                                        mid.endswith(f"_{suffix}") or
                                        mid == suffix):
                                    try:
                                        val = float(m.get("value") or 0)
                                        if val > 0:
                                            total += val
                                    except Exception:
                                        pass
                            return total

                        def _last(raw: list, suffix: str) -> str:
                            for m in reversed(raw):
                                if m.get("id", "").endswith(f".{suffix}"):
                                    val = m.get("value") or ""
                                    if val and val not in ("null", ""):
                                        return val
                            return ""

                        try:
                            meta = await _flink_get(
                                f"/jobs/{_jid}/vertices/{vid}/metrics"
                            )
                            all_ids = [m["id"] for m in (meta if isinstance(meta, list) else [])]
                        except Exception:
                            all_ids = []

                        # ── Source metrics ────────────────────────────────────
                        src_sfxs = [
                            "numRecordsOut", "numRecordsOutPerSecond",
                            "currentEmitEventTimeLag", "sourceIdleTime",
                            "debezium.current_scn", "debezium.min_scn",
                            "debezium.redo_log_name",
                        ]
                        src_wanted = [i for i in all_ids if any(
                            i.endswith(f".{s}") or i.endswith(f"_{s}") for s in src_sfxs)]
                        # DropUpdateBefore discards the UPDATE_BEFORE image of every UPDATE
                        # (scan.full-changelog) — its in/out difference is rows never sent to Doris.
                        src_wanted += [i for i in all_ids if ".DropUpdateBefore[" in i
                                       and i.endswith(".numRecordsIn") and i not in src_wanted]
                        src_raw: list = []
                        for _ci in range(0, len(src_wanted), 20):
                            _chunk = src_wanted[_ci:_ci + 20]
                            try:
                                _r = await _flink_get(
                                    f"/jobs/{_jid}/vertices/{vid}/metrics"
                                    f"?get={','.join(_chunk)}"
                                )
                                if isinstance(_r, list):
                                    src_raw.extend(_r)
                            except Exception:
                                pass

                        # Only the CDC source operator: every chained operator (DropUpdateBefore,
                        # ConstraintEnforcer, ...) reports its own numRecordsOut, which would
                        # multiply the captured rows by the chain length.
                        src_only = [m for m in src_raw if "Source__" in m.get("id", "")] or src_raw
                        src_rows_out_total += _agg(src_only, "numRecordsOut")
                        src_rate = _agg(src_only, "numRecordsOutPerSecond")
                        if src_rate > 0:
                            changes_per_sec = (changes_per_sec or 0.0) + src_rate
                        _idle = _agg(src_raw, "sourceIdleTime")
                        source_idle_ms = max(source_idle_ms, _idle)

                        raw_lag = _agg(src_raw, "currentEmitEventTimeLag")
                        if raw_lag > 0:
                            lag_ms = max(lag_ms or 0, int(raw_lag))
                        if raw_lag > 0 or _idle > 10_000:
                            job_streaming[_jid] = True

                        if p.source_type == "oracle":
                            scn_hi = _agg(src_raw, "debezium.current_scn")
                            scn_lo = _agg(src_raw, "debezium.min_scn")
                            rlog   = _last(src_raw, "debezium.redo_log_name")
                            if scn_hi:
                                redo_log_scn_high = int(scn_hi)
                            if scn_lo:
                                redo_log_scn_low  = int(scn_lo)
                            if rlog:
                                redo_log_name = rlog

                        # ── Sink metrics ──────────────────────────────────────
                        sink_sfxs = [
                            "numRecordsSend", "numRecordsSendErrors",
                            "numBytesSend",
                            "totalFlushLoadedRows", "totalFlushSucceededNumber",
                            "totalFlushLoadBytes", "totalFlushFailedNumber",
                            "successfulCommittables", "pendingCommittables",
                        ]
                        sink_wanted = [i for i in all_ids if any(
                            i.endswith(f".{s}") or i.endswith(f"_{s}") for s in sink_sfxs)]
                        sink_raw: list = []
                        for _ci in range(0, len(sink_wanted), 20):
                            _chunk = sink_wanted[_ci:_ci + 20]
                            try:
                                _r = await _flink_get(
                                    f"/jobs/{_jid}/vertices/{vid}/metrics"
                                    f"?get={','.join(_chunk)}"
                                )
                                if isinstance(_r, list):
                                    sink_raw.extend(_r)
                            except Exception:
                                pass

                        sink_rows_sent_total  += _agg(sink_raw, "numRecordsSend")
                        sink_rows_doris_total += _agg(sink_raw, "totalFlushLoadedRows")
                        sink_flushes_ok       += _agg(sink_raw, "totalFlushSucceededNumber")
                        sink_load_bytes       += _agg(sink_raw, "totalFlushLoadBytes")

                        _pj = per_job.setdefault(_jid, {"src": 0.0, "_sent": 0.0, "_doris": 0.0,
                                                        "bytes": 0.0, "flushes": 0.0, "dropped": 0.0})
                        _dub = [m for m in src_raw if ".DropUpdateBefore[" in m.get("id", "")]
                        _pj["dropped"] += max(0.0, _agg(_dub, "numRecordsIn") - _agg(_dub, "numRecordsOut"))
                        _pj["src"]     += _agg(src_only, "numRecordsOut")
                        _pj["_sent"]   += _agg(sink_raw, "numRecordsSend")
                        _pj["_doris"]  += _agg(sink_raw, "totalFlushLoadedRows")
                        _pj["bytes"]   += _agg(sink_raw, "totalFlushLoadBytes")
                        _pj["flushes"] += _agg(sink_raw, "totalFlushSucceededNumber")

                    # ── Phase detection (unified for all source types) ────────
                    # lag_ms = -1 from Debezium = CDC streaming active, no pending lag.
                    # lag_ms = None = no lag info yet (snapshot / restarting).
                    # source_idle_ms > 10 s = streaming has begun (source idle waiting).
                    # A job restored from a checkpoint/savepoint is by definition not doing
                    # an initial snapshot.  Only a freshly-started job that has not yet
                    # reached streaming is "initial_load"; the pipeline is "initial_load"
                    # while ANY of its jobs is.
                    snapshotting = [j for j in sibling_ids
                                    if not job_restored.get(j) and not job_streaming.get(j)]
                    load_phase   = "initial_load" if snapshotting else "incremental"

                    # ── Compute DELTA metrics (rows in this 30-s interval) ────
                    # We store the previous cumulative snapshot and subtract it.
                    # This shows "5,432 rows captured in the last 30 s" rather than
                    # a pointless total like "1,200,321 rows since job started".
                    for _pj in per_job.values():
                        _pj["sink"] = _pj["_doris"] or _pj["_sent"]
                    delta = _compute_delta(p.id, per_job)

                    # On the very first cycle we have no previous snapshot so
                    # we skip the log line and just store the baseline.
                    if delta["first_cycle"]:
                        pass   # baseline stored; next cycle will produce a delta
                    else:
                        # Format delta values
                        src_d   = delta["src_delta"]
                        sink_d  = delta["sink_delta"]
                        bytes_d = delta["bytes_delta"]
                        ivl     = delta["interval_s"]

                        drop_d     = min(delta["dropped_delta"], src_d)
                        src_d_fmt  = f"+{src_d:,}" if src_d > 0 else "0"
                        if drop_d > 0:
                            # explain the gap between source records and rows sent to Doris
                            src_d_fmt += (f" source records ({src_d - drop_d:,} changes + {drop_d:,} "
                                          f"update before-images dropped)")
                        else:
                            src_d_fmt += " rows"
                        sink_d_fmt = f"+{sink_d:,}" if sink_d > 0 else "0"
                        bytes_d_fmt = (
                            f"+{bytes_d/1024/1024:.2f} MB" if bytes_d >= 1024*1024
                            else f"+{bytes_d/1024:.1f} KB" if bytes_d >= 1024
                            else f"+{int(bytes_d)} B" if bytes_d > 0
                            else "0 B"
                        )
                        # Rate over this same interval, so it always agrees with captured=
                        # (Flink's numRecordsOutPerSecond is a stale sliding average).
                        rate_fmt = f"{(src_d / ivl if ivl else 0):.1f} rows/s"
                        # Normalise lag: -1 means CDC active / no pending events
                        lag_display = lag_ms if (lag_ms is not None and lag_ms >= 0) else None
                        lag_fmt     = (f"{lag_display:,}ms" if lag_display is not None else "—")

                        # During initial_load → [snapshot] tab; incremental → [capture] tab
                        phase_tag = "snapshot" if load_phase == "initial_load" else "capture"

                        # Dedup key: change whenever sink_delta > 0 OR every 5 min as heartbeat
                        time_bucket = int(datetime.utcnow().timestamp() / 300)
                        dedup_val   = f"{sink_d}_{delta['flush_delta']}_{time_bucket}"

                        if p.source_type == "oracle":
                            oracle_extra = ""
                            if redo_log_name:
                                oracle_extra += f" | redo_log={redo_log_name}"
                            if redo_log_scn_high:
                                oracle_extra += f" | scn=[{redo_log_scn_low},{redo_log_scn_high}]"
                            write_periodic_log_line(p.id, phase_tag, "INFO",
                                f"Oracle LogMiner [{load_phase}] "
                                f"captured={src_d_fmt} | "
                                f"landed_in_doris={sink_d_fmt} rows | "
                                f"data={bytes_d_fmt} | "
                                f"rate={rate_fmt} | "
                                f"lag={lag_fmt}"
                                + oracle_extra,
                                dedup_key=f"oracle_{dedup_val}")

                        elif p.source_type == "postgresql":
                            write_periodic_log_line(p.id, phase_tag, "INFO",
                                f"PostgreSQL WAL [{load_phase}] "
                                f"captured={src_d_fmt} | "
                                f"landed_in_doris={sink_d_fmt} rows | "
                                f"data={bytes_d_fmt} | "
                                f"rate={rate_fmt} | "
                                f"lag={lag_fmt}",
                                dedup_key=f"pg_{dedup_val}")

                        elif p.source_type == "mongodb":
                            write_periodic_log_line(p.id, phase_tag, "INFO",
                                f"MongoDB [{load_phase}] "
                                f"captured={src_d_fmt} | "
                                f"landed_in_doris={sink_d_fmt} rows | "
                                f"data={bytes_d_fmt} | "
                                f"rate={rate_fmt} | "
                                f"lag={lag_fmt}",
                                dedup_key=f"mongo_{dedup_val}")

                except Exception as e:
                    log.debug("Could not collect source metrics for pipeline %d: %s", p.id, e)

                # ── Checkpoint log ───────────────────────────────────────────
                checkpoint_age_s = None
                checkpoint_id    = None
                chk_counts       = {}
                try:
                    chk = await _flink_get(f"/jobs/{monitor_job_id}/checkpoints")
                    latest = chk.get("latest", {}).get("completed", {})
                    chk_counts = chk.get("counts", {})
                    if latest and latest.get("trigger_timestamp"):
                        age = (datetime.utcnow().timestamp() * 1000
                               - latest["trigger_timestamp"]) / 1000
                        checkpoint_age_s = int(age)
                        checkpoint_id    = latest.get("id")
                        dur_ms = latest.get("end_to_end_duration")
                        sz     = latest.get("state_size")
                        total_chk  = chk_counts.get("total", 0)
                        failed_chk = chk_counts.get("failed", 0)
                        # dedup_key = checkpoint_id so we only log each
                        # new completed checkpoint once, not on every 30s poll
                        write_periodic_log_line(p.id, "routing", "INFO",
                            f"Checkpoint #{checkpoint_id} OK — "
                            f"duration={dur_ms}ms, size={sz}B, age={checkpoint_age_s}s, "
                            f"total={total_chk}, failed={failed_chk}",
                            dedup_key=str(checkpoint_id))
                except Exception:
                    pass

                rows_applied_total = int(sink_rows_doris_total or sink_rows_sent_total)

                # ── Log-window (WAL / archive-log / oplog retention) ─────────
                oplog_hours: float | None = None
                try:
                    conn_row = (await session.execute(
                        select(Connection).where(Connection.id == p.connection_id)
                    )).scalar_one_or_none()

                    if conn_row and p.source_type == "oracle":
                        import oracledb  # type: ignore
                        pdb = conn_row.database or "XEPDB1"
                        oc  = oracledb.connect(
                            user=conn_row.username,
                            password=conn_row.password,
                            dsn=f"{conn_row.host}:{conn_row.port}/{pdb}",
                        )
                        cur = oc.cursor()
                        cur.execute(
                            "SELECT ROUND((SYSDATE - MIN(FIRST_TIME)) * 24, 2) "
                            "FROM V$ARCHIVED_LOG "
                            "WHERE STANDBY_DEST='NO' AND STATUS='A'"
                        )
                        row_a = cur.fetchone()
                        oc.close()
                        if row_a and row_a[0] is not None:
                            oplog_hours = float(row_a[0])
                            # dedup_key = integer 6-min bucket so we log at most
                            # once per 0.1 h (~6 min) instead of every 30s poll
                            write_periodic_log_line(p.id, "capture", "INFO",
                                f"Oracle archive log window: {oplog_hours:.1f} h "
                                f"({round(oplog_hours/24,1)} days)",
                                dedup_key=f"oracle_archlog_{int(oplog_hours*10)}")

                    elif conn_row and p.source_type == "postgresql":
                        import asyncpg  # type: ignore
                        db_name = conn_row.database or "postgres"
                        pg = await asyncpg.connect(
                            host=conn_row.host, port=conn_row.port,
                            user=conn_row.username, password=conn_row.password,
                            database=db_name, timeout=5,
                        )
                        try:
                            row_w = await pg.fetchrow(
                                "SELECT ROUND(EXTRACT(EPOCH FROM ("
                                "  NOW() - MIN(restart_lsn_age)"
                                ")) / 3600.0, 2) AS wal_hours "
                                "FROM ("
                                "  SELECT "
                                "    NOW() - (pg_current_wal_lsn() - MIN(restart_lsn)) "
                                "    * INTERVAL '1 second' / 1000000.0 AS restart_lsn_age "
                                "  FROM pg_replication_slots "
                                "  WHERE restart_lsn IS NOT NULL"
                                ") s"
                            )
                            if row_w and row_w["wal_hours"] is not None:
                                oplog_hours = float(row_w["wal_hours"])
                                # dedup_key = integer 6-min bucket (same as Oracle)
                                write_periodic_log_line(p.id, "capture", "INFO",
                                    f"PostgreSQL WAL retention window: {oplog_hours:.1f} h "
                                    f"({round(oplog_hours/24,1)} days)",
                                    dedup_key=f"pg_wal_{int(oplog_hours*10)}")
                        finally:
                            await pg.close()

                except Exception as e:
                    log.debug("Log-window query failed for pipeline %d (%s): %s",
                              p.id, p.source_type, e)

                # ── Write metric row ─────────────────────────────────────────
                session.add(Metric(
                    pipeline_id=p.id,
                    lag_ms=lag_ms,
                    changes_per_sec=changes_per_sec,
                    changes_today=rows_applied_total,
                    oplog_hours=oplog_hours,
                    checkpoint_age_s=checkpoint_age_s,
                    collection_state=state,
                    recorded_at=datetime.utcnow(),
                ))

                # ── Lag alerts ───────────────────────────────────────────────
                lag_threshold_ms = await _get_lag_threshold(session, p.id)
                if lag_ms and lag_ms > lag_threshold_ms:
                    existing_alert = (await session.execute(
                        select(Alert).where(
                            Alert.pipeline_id == p.id,
                            Alert.kind == "lag_high",
                            Alert.status == "open",
                        )
                    )).scalar_one_or_none()
                    if not existing_alert:
                        session.add(Alert(
                            pipeline_id=p.id,
                            kind="lag_high",
                            title=f"Change lag is {lag_ms/1000:.1f} s — above {lag_threshold_ms//1000} s threshold",
                            status="open",
                        ))
                        write_log_line(p.id, "routing", "WARN",
                            f"Alert opened: lag {lag_ms/1000:.1f}s exceeds threshold "
                            f"{lag_threshold_ms//1000}s")
                else:
                    stale = (await session.execute(
                        select(Alert).where(
                            Alert.pipeline_id == p.id,
                            Alert.kind == "lag_high",
                            Alert.status == "open",
                        )
                    )).scalar_one_or_none()
                    if stale:
                        stale.status = "closed"
                        stale.closed_at = datetime.utcnow()
                        write_log_line(p.id, "routing", "INFO",
                            f"Lag alert auto-closed: lag recovered to {lag_ms}ms")

                # ── Forward relevant Flink TM/JM log lines ───────────────────
                _job_name = f"cdc-capture-{p.source_type}-{p.id}"
                await _fetch_and_log_tm_lines(p.id, _job_name)

                # ── Checkpoint-too-old alert ─────────────────────────────────
                if checkpoint_age_s and checkpoint_age_s > 300:
                    existing = (await session.execute(
                        select(Alert).where(
                            Alert.pipeline_id == p.id,
                            Alert.kind == "checkpoint_old",
                            Alert.status == "open",
                        )
                    )).scalar_one_or_none()
                    if not existing:
                        session.add(Alert(
                            pipeline_id=p.id,
                            kind="checkpoint_old",
                            title=f"Last checkpoint is {checkpoint_age_s}s old — expected every 60s",
                            status="open",
                        ))

            except Exception as e:
                log.warning("Error collecting metrics for pipeline %d: %s", p.id, e)
                if "404" in str(e) and p.status in ("running", "snapshotting"):
                    p.status = "stopped"
                    p.error_msg = "Flink job not found — may have been cancelled"

        await session.commit()
    log.info("Metrics collected at %s", datetime.utcnow().isoformat())


NEW_FIELD_CHECK_S = int(os.getenv("CDC_NEW_FIELD_CHECK_S", "300"))


async def check_new_fields() -> None:
    """Look for source columns that appeared after a table was set up, and apply each table's
    new-field policy (extra / add as column / ask).  Only the leader monitor does this, and
    only for tables that are running; a table whose layout changes is restarted from a
    savepoint so the new column is picked up (see process_engine.reconfigure_table)."""
    from app.process_engine import apply_new_field_policy, oracle_columns_changed, reconfigure_table, table_jobs
    factory = get_session_factory()
    async with factory() as session:
        pipelines = (await session.execute(
            select(Pipeline).where(Pipeline.status.in_(["running", "snapshotting"]))
        )).scalars().all()
        for p in pipelines:
            conn = await session.get(Connection, p.connection_id)
            tables = (await session.execute(select(PipelineTable).where(
                PipelineTable.pipeline_id == p.id, PipelineTable.paused == False,   # noqa: E712
                PipelineTable.status == "running"))).scalars().all()
            live = await table_jobs(p, tables)
            for t in [t for t in tables if t.id in live]:
                try:
                    found = (await apply_new_field_policy(session, p, conn, [t])).get(t.collection_name, [])
                    if any(f["lands_as"] != "pending" for f in found) or \
                            await oracle_columns_changed(conn, p.source_type.lower(), t):
                        await reconfigure_table(session, p, conn, t)
                except Exception as e:
                    log.error("new-field check failed for %s.%s: %s", p.name, t.collection_name, e)


async def run_loop(interval: int) -> None:
    await init_db()
    log.info("CDC monitor started — interval %d s, host=%s, pid=%d",
             interval, _HOSTNAME, os.getpid())
    last_field_check = 0.0
    while True:
        try:
            await collect_metrics()
        except Exception as e:
            log.error("Monitor error: %s", e)
        try:
            now = asyncio.get_event_loop().time()
            if now - last_field_check >= NEW_FIELD_CHECK_S and _acquire_leader_lock():
                last_field_check = now
                await check_new_fields()
        except Exception as e:
            log.error("New-field check error: %s", e)
        await asyncio.sleep(interval)


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=int, default=30)
    args = parser.parse_args()
    asyncio.run(run_loop(args.interval))


if __name__ == "__main__":
    main()
