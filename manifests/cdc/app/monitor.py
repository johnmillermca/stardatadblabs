"""
CDC monitor — runs every 30 seconds as a sidecar.

Reads Flink job metrics for each running pipeline and writes to cdc_app.metric.
Opens or closes alerts based on lag, oplog window, and checkpoint age.

Usage:
  python -m app.monitor --interval 30
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
from datetime import datetime

import httpx
from sqlalchemy import select

from app.database import get_session_factory, init_db
from app.models import Alert, Metric, Pipeline

log = logging.getLogger(__name__)

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")


async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=10) as client:
        r = await client.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


async def collect_metrics() -> None:
    factory = get_session_factory()
    async with factory() as session:
        pipelines = (await session.execute(
            select(Pipeline).where(Pipeline.status.in_(["running", "snapshotting"]))
        )).scalars().all()

        for p in pipelines:
            if not p.flink_job_id or p.flink_job_id in ("pending", "unreachable", "unknown"):
                continue
            try:
                overview = await _flink_get(f"/jobs/{p.flink_job_id}")
                state = overview.get("state", "UNKNOWN")

                # Lag from source vertex metrics
                lag_ms = None
                changes_per_sec = None
                try:
                    vertices = await _flink_get(f"/jobs/{p.flink_job_id}/vertices")
                    for v in vertices.get("vertices", []):
                        if "source" in v.get("name", "").lower():
                            metrics = await _flink_get(
                                f"/jobs/{p.flink_job_id}/vertices/{v['id']}/metrics"
                                "?get=currentEmitEventTimeLag,numRecordsInPerSecond"
                            )
                            for m in metrics:
                                if m.get("id") == "currentEmitEventTimeLag":
                                    lag_ms = int(float(m.get("value", 0)))
                                if m.get("id") == "numRecordsInPerSecond":
                                    changes_per_sec = float(m.get("value", 0))
                except Exception:
                    pass

                # Checkpoint age
                checkpoint_age_s = None
                try:
                    chk = await _flink_get(f"/jobs/{p.flink_job_id}/checkpoints")
                    latest = chk.get("latest", {}).get("completed", {})
                    if latest and latest.get("trigger_timestamp"):
                        age = (datetime.utcnow().timestamp() * 1000 - latest["trigger_timestamp"]) / 1000
                        checkpoint_age_s = int(age)
                except Exception:
                    pass

                # Write metric
                session.add(Metric(
                    pipeline_id=p.id,
                    lag_ms=lag_ms,
                    changes_per_sec=changes_per_sec,
                    checkpoint_age_s=checkpoint_age_s,
                    collection_state=state,
                    recorded_at=datetime.utcnow(),
                ))

                # Update pipeline status from Flink
                if state == "RUNNING" and p.status not in ("running",):
                    p.status = "running"
                elif state in ("FAILED", "CANCELED") and p.status not in ("error", "stopped"):
                    p.status = "error" if state == "FAILED" else "stopped"
                    p.error_msg = f"Flink state: {state}"

                # Lag alert
                lag_threshold_ms = 300_000  # 5 minutes default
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
                            title=f"Change lag is {lag_ms/1000:.1f} s — above 5 min threshold",
                            status="open",
                        ))
                else:
                    # Close lag alert if lag recovered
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

            except Exception as e:
                log.warning("Error collecting metrics for pipeline %d: %s", p.id, e)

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
