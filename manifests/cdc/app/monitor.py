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

                try:
                    vertices = await _flink_get(f"/jobs/{monitor_job_id}/vertices")
                    for v in vertices.get("vertices", []):
                        vname = v.get("name", "").lower()
                        if "source" in vname:
                            metrics = await _flink_get(
                                f"/jobs/{monitor_job_id}/vertices/{v['id']}/metrics"
                                "?get=currentEmitEventTimeLag,numRecordsOutPerSecond,"
                                "debezium.current_scn,debezium.min_scn,debezium.redo_log_name,"
                                "debezium.log_mining_session_count"
                            )
                            mmap = {m.get("id"): m.get("value") for m in metrics}

                            if mmap.get("currentEmitEventTimeLag"):
                                lag_ms = int(float(mmap["currentEmitEventTimeLag"]))
                            if mmap.get("numRecordsOutPerSecond"):
                                changes_per_sec = float(mmap["numRecordsOutPerSecond"])
                            if mmap.get("debezium.current_scn"):
                                redo_log_scn_high = int(float(mmap["debezium.current_scn"]))
                            if mmap.get("debezium.min_scn"):
                                redo_log_scn_low = int(float(mmap["debezium.min_scn"]))
                            if mmap.get("debezium.redo_log_name"):
                                redo_log_name = mmap["debezium.redo_log_name"]

                            if p.source_type == "oracle" and (redo_log_name or redo_log_scn_high):
                                write_log_line(p.id, "capture", "INFO",
                                    f"Oracle LogMiner: "
                                    f"redo_log={redo_log_name or 'unknown'}, "
                                    f"scn=[{redo_log_scn_low},{redo_log_scn_high}], "
                                    f"lag={lag_ms}ms"
                                    + (f", rate={changes_per_sec:.1f}/s" if changes_per_sec else ""))
                            elif p.source_type == "postgresql" and lag_ms is not None:
                                write_log_line(p.id, "capture", "INFO",
                                    f"PostgreSQL WAL: lag={lag_ms}ms"
                                    + (f", rate={changes_per_sec:.1f}/s" if changes_per_sec else ""))
                            elif p.source_type == "mongodb" and lag_ms is not None:
                                write_log_line(p.id, "capture", "INFO",
                                    f"MongoDB oplog: lag={lag_ms}ms"
                                    + (f", rate={changes_per_sec:.1f}/s" if changes_per_sec else ""))
                except Exception as e:
                    log.debug("Could not collect source metrics for pipeline %d: %s", p.id, e)

                checkpoint_age_s = None
                checkpoint_id    = None
                try:
                    chk = await _flink_get(f"/jobs/{monitor_job_id}/checkpoints")
                    latest = chk.get("latest", {}).get("completed", {})
                    if latest and latest.get("trigger_timestamp"):
                        age = (datetime.utcnow().timestamp() * 1000 - latest["trigger_timestamp"]) / 1000
                        checkpoint_age_s = int(age)
                        checkpoint_id    = latest.get("id")
                        dur_ms = latest.get("end_to_end_duration")
                        sz     = latest.get("state_size")
                        write_log_line(p.id, "routing", "INFO",
                            f"Checkpoint #{checkpoint_id} OK — "
                            f"duration={dur_ms}ms, size={sz}B, age={checkpoint_age_s}s")
                except Exception:
                    pass

                rows_applied_total = 0
                try:
                    apply_jid = next(iter(apply_job_ids.values()), None) or monitor_job_id
                    vertices2 = await _flink_get(f"/jobs/{apply_jid}/vertices")
                    for v in vertices2.get("vertices", []):
                        vname = v.get("name", "").lower()
                        if "sink" in vname or "doris" in vname:
                            try:
                                sm = await _flink_get(
                                    f"/jobs/{apply_jid}/vertices/{v['id']}/metrics"
                                    "?get=numRecordsIn,numRecordsInPerSecond,numBytesIn"
                                )
                                smmap = {m.get("id"): m.get("value") for m in sm}
                                rows_in = smmap.get("numRecordsIn")
                                rps_in  = smmap.get("numRecordsInPerSecond")
                                rows_applied_total = int(float(rows_in)) if rows_in else 0
                                write_log_line(p.id, "apply", "INFO",
                                    f"Doris sink '{v.get('name')}': "
                                    f"total_rows={rows_in}, rate={rps_in} rows/s")
                            except Exception:
                                pass
                except Exception:
                    pass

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
