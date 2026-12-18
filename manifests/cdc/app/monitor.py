"""
CDC monitor — runs every 30 seconds as a sidecar.

Reads Flink job metrics for each running pipeline and writes to:
  - cdc_app.metric        (lag, changes/s, checkpoint age)
  - /staging/logs/pipeline-{id}.log  (capture / routing / apply structured logs)
  - cdc_app.alert         (opens / closes lag, oplog, checkpoint alerts)

Logs are written to OS files on the PVC — NOT to the database.
The /api/cdc/logs/{id} endpoint tails the last 1000 lines from the file.

Usage:
  python -m app.monitor --interval 30
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import threading
from datetime import datetime
from pathlib import Path

import httpx
from sqlalchemy import select

from app.database import get_session_factory, init_db
from app.models import Alert, Connection, Metric, Pipeline, PipelineSetting, Setting

log = logging.getLogger(__name__)

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")

DEFAULT_LAG_THRESHOLD_MS = 300_000  # 5 minutes

# ─── OS log file helpers (duplicated here to avoid import from process_engine) ─
_LOG_DIR    = Path(os.getenv("CDC_LOG_DIR",
                              os.path.join(os.getenv("CDC_STAGING_BASE", "/staging"), "logs")))
_file_lock  = threading.Lock()
_MAX_BYTES  = 50 * 1024 * 1024


def write_log_line(pipeline_id: int, phase: str, level: str, message: str) -> None:
    """Append one log line to the pipeline's OS log file on the PVC."""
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

async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=10) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


# ─── Flink TM/JM log integration ─────────────────────────────────────────────
# Patterns that make a Flink log line worth forwarding to the pipeline log.
_TM_KEEP = [
    "ERROR", "Exception", "Caused by", "WARN",
    "DorisCommitter", "DorisStreamLoad", "stream load",
    "SplitFetcher", "SourceReaderBase", "IncrementalSourceReader",
    "MongoDBStreamFetchTask", "MongoUtils",
    "cdc-capture", "snapshot", "commit txn", "load result",
    "Successfully submitted", "Finished reading", "Adding split", "stream-split",
]
_TM_SKIP = [
    "Name collision", "pendingCommittables",
    "Received heartbeat", "NioEventLoop", "netty",
    "GCMetrics", "GarbageCollector", "MetricGroup",
]

# Per-pipeline set of already-written (ts, message[:80]) tuples to avoid
# duplicating lines across monitor cycles.  Capped at 2000 entries per pipeline.
_tm_seen: dict[int, set] = {}


async def _fetch_and_log_tm_lines(pipeline_id: int, job_name: str) -> None:
    """
    Fetch the last ~100 KB of the Flink TM log, filter for meaningful lines
    that mention this pipeline's job, and append new ones to the pipeline log
    file under the [flink] phase.  Already-seen lines are deduplicated.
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
                fetch_bytes = min(log_size, 300 * 1024)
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
                jl_start = jl_size - min(jl_size, 100 * 1024)
                jm_r = await client.get(
                    f"{FLINK_REST}/jobmanager/logs/{jl_name}",
                    headers={"Range": f"bytes={jl_start}-"},
                )
                jm_raw = jm_r.text if jm_r.status_code in (200, 206) else ""

        combined = raw + "\n" + jm_raw
        new_lines = 0
        for line in combined.splitlines():
            if not line.strip():
                continue
            if any(p in line for p in _TM_SKIP):
                continue
            if not any(p in line for p in _TM_KEEP):
                continue
            if job_name and job_name not in line:
                continue

            # Dedup key: first 23 chars (timestamp) + message tail
            key = (line[:23], line[-80:])
            if key in seen:
                continue
            seen.add(key)
            new_lines += 1

            # Determine level for log line
            level = "INFO"
            if "ERROR" in line or "Exception" in line or "Caused by" in line:
                level = "ERROR"
            elif "WARN" in line:
                level = "WARN"

            # Build a short readable message: strip class path boilerplate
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

        # Cap the seen set to avoid unbounded memory growth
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
            apply_job_ids  = {k: v for k, v in job_ids.items() if k.startswith("apply")}
            monitor_job_id = capture_job_id or next(iter(job_ids.values()), None)
            if not monitor_job_id:
                continue

            try:
                overview = await _flink_get(f"/jobs/{monitor_job_id}")
                state = overview.get("state", "UNKNOWN")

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

                lag_ms = None
                changes_per_sec = None
                redo_log_name = None
                redo_log_scn_low = None
                redo_log_scn_high = None
                # Rich vertex metrics (aggregated across all subtasks)
                src_rows_out_total   = 0
                sink_rows_sent_total = 0
                sink_rows_doris_total = 0
                sink_flushes_ok      = 0
                sink_load_bytes      = 0
                source_idle_ms       = 0

                try:
                    # Vertices are embedded in the job overview response — the separate
                    # /jobs/{jid}/vertices endpoint does not exist on this Flink cluster
                    # (returns 404). Use the already-fetched overview directly.
                    for v in overview.get("vertices", []):
                        vid = v["id"]

                        # ── Helper: aggregate values from a fetched metrics list ──
                        def _agg(raw: list, suffix: str) -> float:
                            # Also matches ".{table}_{suffix}" — Doris connector
                            # prefixes metric names with the target table name, e.g.:
                            # "ods_mongo_cache_testing_products_totalFlushLoadedRows"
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
                            """Return last non-empty string value matching suffix."""
                            for m in reversed(raw):
                                if m.get("id", "").endswith(f".{suffix}"):
                                    val = m.get("value") or ""
                                    if val and val not in ("null", ""):
                                        return val
                            return ""

                        # ── Step 1: list ALL metric IDs for this vertex ───────────
                        # Flink embeds operator names in metric IDs, e.g.:
                        #   "0.Source__src_mongo_cache_testing_products[620].numRecordsOut"
                        # Sending ?get=0.numRecordsOut returns value=0 (wrong ID).
                        # We must discover the full IDs first, then request exact values.
                        try:
                            meta = await _flink_get(
                                f"/jobs/{monitor_job_id}/vertices/{vid}/metrics"
                            )
                            all_ids = [m["id"] for m in (meta if isinstance(meta, list) else [])]
                        except Exception:
                            all_ids = []

                        # ── Step 2+3: source metrics ──────────────────────────────
                        src_sfxs = [
                            "numRecordsOut", "numRecordsOutPerSecond",
                            "currentEmitEventTimeLag", "sourceIdleTime",
                            "debezium.current_scn", "debezium.min_scn",
                            "debezium.redo_log_name",
                        ]
                        src_wanted = [i for i in all_ids if any(
                            i.endswith(f".{s}") or i.endswith(f"_{s}") for s in src_sfxs)]
                        # Fetch in chunks of 20 — Flink's URL limit is ~4096 bytes,
                        # operator names are long and 60+ IDs in one query triggers 404.
                        src_raw: list = []
                        for _ci in range(0, len(src_wanted), 20):
                            _chunk = src_wanted[_ci:_ci + 20]
                            try:
                                _r = await _flink_get(
                                    f"/jobs/{monitor_job_id}/vertices/{vid}/metrics"
                                    f"?get={','.join(_chunk)}"
                                )
                                if isinstance(_r, list):
                                    src_raw.extend(_r)
                            except Exception:
                                pass

                        src_rows_out_total += _agg(src_raw, "numRecordsOut")
                        src_rate = _agg(src_raw, "numRecordsOutPerSecond")
                        if src_rate > 0:
                            changes_per_sec = src_rate
                        source_idle_ms = _agg(src_raw, "sourceIdleTime")

                        raw_lag = _agg(src_raw, "currentEmitEventTimeLag")
                        if raw_lag > 0:
                            lag_ms = int(raw_lag)

                        # Oracle-specific SCN / redo-log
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

                        # ── Step 2+3: sink metrics ────────────────────────────────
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
                                    f"/jobs/{monitor_job_id}/vertices/{vid}/metrics"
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

                    # ── Determine replication phase ──────────────────────────────
                    # MongoDB: lag_ms > 0 → incremental (CDC streaming mode)
                    #          lag_ms is None or ≤ 0 AND source_idle_ms is high →
                    #          initial snapshot just completed, now in CDC idle
                    #          source_idle_ms is low → still snapshotting
                    if p.source_type == "mongodb":
                        is_streaming = lag_ms is not None and lag_ms >= 0
                        is_idle      = source_idle_ms > 10_000  # ms idle = listening oplog
                        load_phase   = "incremental" if is_streaming or is_idle else "initial_load"
                    elif p.source_type == "oracle":
                        load_phase = "incremental"
                    else:
                        load_phase = "incremental" if lag_ms is not None else "initial_load"

                    rows_total_fmt = f"{int(sink_rows_doris_total or sink_rows_sent_total):,}"
                    bytes_fmt      = (f"{sink_load_bytes/1024/1024:.1f} MB"
                                      if sink_load_bytes > 0 else "—")
                    rate_fmt       = (f"{changes_per_sec:.1f}/s" if changes_per_sec and changes_per_sec > 0.001 else "0.0/s")
                    lag_fmt        = (f"{lag_ms:,}ms" if lag_ms is not None and lag_ms >= 0 else "—")

                    if p.source_type == "oracle" and (redo_log_name or redo_log_scn_high):
                        write_log_line(p.id, "capture", "INFO",
                            f"Oracle LogMiner [{load_phase}]: "
                            f"redo_log={redo_log_name or 'unknown'}, "
                            f"scn=[{redo_log_scn_low},{redo_log_scn_high}], "
                            f"lag={lag_fmt}, rate={rate_fmt}, "
                            f"rows_to_doris={rows_total_fmt}, bytes={bytes_fmt}")
                    elif p.source_type == "postgresql":
                        write_log_line(p.id, "capture", "INFO",
                            f"PostgreSQL WAL [{load_phase}]: "
                            f"lag={lag_fmt}, rate={rate_fmt}, "
                            f"rows_to_doris={rows_total_fmt}, bytes={bytes_fmt}")
                    elif p.source_type == "mongodb":
                        phase_tag = "snapshot" if load_phase == "initial_load" else "capture"
                        write_log_line(p.id, phase_tag, "INFO",
                            f"MongoDB [{load_phase}]: "
                            f"rows_read={int(src_rows_out_total):,}, "
                            f"rows_to_doris={rows_total_fmt}, "
                            f"bytes={bytes_fmt}, "
                            f"lag={lag_fmt}, rate={rate_fmt}, "
                            f"flushes_ok={int(sink_flushes_ok)}")

                except Exception as e:
                    log.debug("Could not collect source metrics for pipeline %d: %s", p.id, e)

                checkpoint_age_s = None
                checkpoint_id    = None
                chk_counts       = {}
                try:
                    chk = await _flink_get(f"/jobs/{monitor_job_id}/checkpoints")
                    latest = chk.get("latest", {}).get("completed", {})
                    chk_counts = chk.get("counts", {})
                    if latest and latest.get("trigger_timestamp"):
                        age = (datetime.utcnow().timestamp() * 1000 - latest["trigger_timestamp"]) / 1000
                        checkpoint_age_s = int(age)
                        checkpoint_id    = latest.get("id")
                        dur_ms = latest.get("end_to_end_duration")
                        sz     = latest.get("state_size")
                        total_chk  = chk_counts.get("total", 0)
                        failed_chk = chk_counts.get("failed", 0)
                        write_log_line(p.id, "routing", "INFO",
                            f"Checkpoint #{checkpoint_id} OK — "
                            f"duration={dur_ms}ms, size={sz}B, age={checkpoint_age_s}s, "
                            f"total={total_chk}, failed={failed_chk}")
                except Exception:
                    pass

                rows_applied_total = int(sink_rows_doris_total or sink_rows_sent_total)

                oplog_hours: float | None = None
                try:
                    conn_row = (await session.execute(
                        select(Connection).where(Connection.id == p.connection_id)
                    )).scalar_one_or_none()

                    if conn_row and p.source_type == "oracle":
                        import cx_Oracle  # type: ignore
                        pdb = conn_row.database or "XEPDB1"
                        dsn = cx_Oracle.makedsn(conn_row.host, conn_row.port, service_name=pdb)
                        oc  = cx_Oracle.connect(conn_row.username, conn_row.password, dsn)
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
                            write_log_line(p.id, "capture", "INFO",
                                f"Oracle archive log window: {oplog_hours:.1f} h "
                                f"({round(oplog_hours/24,1)} days) — safe to pause this long")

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
                                write_log_line(p.id, "capture", "INFO",
                                    f"PostgreSQL WAL retention window: {oplog_hours:.1f} h "
                                    f"({round(oplog_hours/24,1)} days) — safe to pause this long")
                        finally:
                            await pg.close()

                except Exception as e:
                    log.debug("Log-window query failed for pipeline %d (%s): %s",
                              p.id, p.source_type, e)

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
                            f"Alert opened: lag {lag_ms/1000:.1f}s exceeds threshold {lag_threshold_ms//1000}s")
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

                # Pull Flink TM/JM log lines into the pipeline log every cycle
                # Uses the job name derived from the pipeline name/id
                _job_name = f"cdc-capture-{p.source_type}-{p.id}"
                await _fetch_and_log_tm_lines(p.id, _job_name)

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


async def run_loop(interval: int) -> None:
    await init_db()
    log.info("CDC monitor started — interval %d s", interval)
    while True:
        try:
            await collect_metrics()
        except Exception as e:
            log.error("Monitor error: %s", e)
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
