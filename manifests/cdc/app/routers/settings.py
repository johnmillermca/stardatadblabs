"""
CDC API — settings router (screen 9).

One common set of settings for every source type.
Values stored in cdc_app.setting (workspace defaults) and cdc_app.pipeline_setting (per-source overrides).

Endpoints:
  GET  /api/cdc/settings                       — workspace defaults
  GET  /api/cdc/settings/{source_id}            — source settings (draft values + live + defaults)
  PUT  /api/cdc/settings/{source_id}/{key}      — save one setting value
  DELETE /api/cdc/settings/{source_id}/{key}    — reset to workspace default
"""
from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import PipelineSetting, Setting

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/settings", tags=["settings"])

# ─── Setting registry ─────────────────────────────────────────
# Each entry: (key, label, section, default, unit, needs_restart, help,
#              flink_param, source_types)
# flink_param: the actual Flink/Debezium property name (shown in the UI)
# source_types: comma-separated list of source types this applies to, or "all"
SETTING_REGISTRY = [
    # ── Reading from the source ────────────────────────────────
    ("parallelism",          "Parallel readers during snapshot", "reading", "4",    "",   True,
     "Also the number of extra connections while copying",
     "scan.parallelism", "all"),

    ("snapshot_chunk_mb",    "Snapshot chunk size",             "reading", "64",   "MB", True,
     "MB for MongoDB; rows for PostgreSQL and Oracle (rows = chunk_mb × 1000)",
     "scan.incremental.snapshot.chunk.size", "all"),

    ("snapshot_fetch_size",  "Rows per read while copying",     "reading", "1024", "",   False,
     "Rows per round trip during a snapshot",
     "scan.snapshot.fetch.size", "all"),

    ("poll_max_batch_size",  "Changes per batch while streaming","reading", "2048", "",   False,
     "Bigger = faster catch-up, more memory",
     "debezium.max.batch.size", "postgresql,oracle"),

    ("heartbeat_s",          "Heartbeat",                       "reading", "30",   "s",  False,
     "Keeps the log position moving on quiet sources",
     "debezium.heartbeat.interval.ms", "all"),

    ("read_from",            "Read from",                       "reading", "secondary_preferred", "", False,
     "Keeps load off the primary where the database allows it (MongoDB: readPreference; Oracle/PG: primary only)",
     "readPreference", "mongodb"),

    ("full_changelog",       "Full row before and after a change", "reading", "true", "", True,
     "Exact versions for history and deletes. Oracle: supplemental logging ALL. MongoDB: scan.full-changelog",
     "scan.full-changelog", "mongodb"),

    # ── Oracle-specific (LogMiner) ─────────────────────────────
    ("log_mining_strategy",  "LogMiner dictionary strategy",    "reading", "online_catalog", "", True,
     "online_catalog = faster, in-memory. redo_log_catalog = more reliable for long SCN gaps",
     "debezium.log.mining.strategy", "oracle"),

    ("log_mining_buffer_type","LogMiner buffer type",           "reading", "MEMORY", "", True,
     "MEMORY (default) or INFINISPAN for very large transactions",
     "debezium.log.buffer.location", "oracle"),

    # ── Flink job ──────────────────────────────────────────────
    ("checkpoint_interval_s","Checkpoint every",                "flink",   "30",   "s",  False,
     "How often Flink takes a checkpoint. Lower = less replay after failure",
     "execution.checkpointing.interval", "all"),

    ("confirm_log_position_after","Confirm the log position after","flink","1",    "checkpoint", False,
     "Lower = less log kept on the source server. Oracle: each checkpoint (fixed). PG: scan.lsn-commit.checkpoints-num-delay",
     "scan.lsn-commit.checkpoints-num-delay", "postgresql"),

    ("restart_strategy",     "Restart after a failure",         "flink",   "exponential-delay,max 10 min","", False,
     "exponential-delay,max 10 min | fixed-delay | none. Then the source fails and alerts",
     "restart-strategy", "all"),

    ("max_restart_backoff_s","Max restart backoff",             "flink",   "600",  "s",  False,
     "Maximum wait between automatic restarts",
     "restart-strategy.exponential-delay.max-backoff", "all"),

    ("daily_savepoint",      "Daily savepoint",                 "flink",   "02:00 UTC,keep 7", "", False,
     "UTC time for daily savepoint + how many to keep. For rollback and resume",
     "console schedule", "all"),

    # ── Writing to Doris ───────────────────────────────────────
    ("sink_flush_interval_ms","Flush every",                    "doris",   "5000", "ms", False,
     "sink.buffer-flush.interval — lower = fresher data, more Doris loads",
     "sink.buffer-flush.interval", "all"),

    ("sink_flush_max_rows",  "Flush at rows / size",            "doris",   "500000","", False,
     "sink.buffer-flush.max-rows — whichever comes first (rows × 100MB)",
     "sink.buffer-flush.max-rows", "all"),

    ("sink_flush_max_bytes", "Flush at bytes",                  "doris",   "104857600","bytes", False,
     "sink.buffer-flush.max-bytes = 100 MB default",
     "sink.buffer-flush.max-bytes", "all"),

    ("sink_max_retries",     "Retries",                         "doris",   "3",    "",   False,
     "sink.max-retries — then the source fails and alerts",
     "sink.max-retries", "all"),

    # ── Alerts and schedule ────────────────────────────────────
    ("lag_alert_threshold_s","Lag alert threshold",             "alerts",  "300",  "s",  False,
     "Open an alert when lag exceeds this value",
     "console alert", "all"),

    ("oplog_warn_hours",     "Oplog-window warning level",      "alerts",  "72",   "h",  False,
     "72 hours covers a weekend outage (MongoDB oplog / Oracle archive log retention)",
     "console alert", "all"),

    ("oplog_min_hours",      "Oplog-window minimum",            "alerts",  "12",   "h",  False,
     "Below this blocks Submit (requires sufficient log retention on source)",
     "console alert", "all"),
]


class SettingValueIn(BaseModel):
    value: str


@router.get("")
async def workspace_defaults(session: AsyncSession = Depends(get_session)):
    """Return all workspace defaults from cdc_app.setting."""
    rows = (await session.execute(select(Setting))).scalars().all()
    db_defaults = {r.key: r.value for r in rows}
    return [
        {
            "key":           key,
            "label":         label,
            "section":       section,
            "default":       db_defaults.get(key, default),
            "unit":          unit,
            "needs_restart": needs_restart,
            "help":          help_,
            "flink_param":   flink_param,
            "source_types":  source_types,
        }
        for key, label, section, default, unit, needs_restart, help_, flink_param, source_types
        in SETTING_REGISTRY
    ]


@router.get("/{source_id}")
async def source_settings(source_id: int, session: AsyncSession = Depends(get_session)):
    """Return settings for one source: draft override > live override > workspace default."""
    from app.models import Pipeline
    p = await session.get(Pipeline, source_id)
    source_type = p.source_type if p else "unknown"

    # Workspace defaults
    db_defaults = {r.key: r.value for r in (await session.execute(select(Setting))).scalars().all()}
    # Pipeline overrides (latest per key)
    overrides = (await session.execute(
        select(PipelineSetting).where(PipelineSetting.pipeline_id == source_id)
    )).scalars().all()
    override_map = {r.key: r.value for r in overrides}

    registry_keys = {r[0] for r in SETTING_REGISTRY}
    result = [
        {
            "key":           key,
            "label":         label,
            "section":       section,
            "value":         override_map.get(key, db_defaults.get(key, default)),
            "default":       db_defaults.get(key, default),
            "is_overridden": key in override_map,
            "unit":          unit,
            "needs_restart": needs_restart,
            "help":          help_,
            "flink_param":   flink_param,
            "source_types":  source_types,
            # Whether this setting is relevant for this source's type
            "applies":       source_types == "all" or source_type in source_types.split(","),
        }
        for key, label, section, default, unit, needs_restart, help_, flink_param, source_types
        in SETTING_REGISTRY
    ]
    # Also return pass-through keys that are stored but not in the registry
    for k, v in override_map.items():
        if k not in registry_keys:
            result.append({"key": k, "value": v, "is_overridden": True, "section": "passthrough"})
    return result


# Prefixes whose keys are accepted as pass-through without being in the registry
_PASSTHROUGH_PREFIXES = (
    "debezium.",
    "connection.options",
    "sink.properties.",
    "table.create.",
)


def _is_valid_key(key: str) -> bool:
    if key in {r[0] for r in SETTING_REGISTRY}:
        return True
    return any(key.startswith(p) for p in _PASSTHROUGH_PREFIXES)


@router.put("/{source_id}/{key:path}")
async def save_setting(
    source_id: int,
    key: str,
    body: SettingValueIn,
    session: AsyncSession = Depends(get_session),
):
    # Validate key is in registry or is an allowed pass-through prefix
    if not _is_valid_key(key):
        raise HTTPException(400, f"Unknown setting key: {key}")

    existing = (await session.execute(
        select(PipelineSetting).where(
            PipelineSetting.pipeline_id == source_id,
            PipelineSetting.key == key,
        )
    )).scalar_one_or_none()

    if existing:
        existing.value = body.value
    else:
        session.add(PipelineSetting(pipeline_id=source_id, key=key, value=body.value))
    await session.commit()
    return {"ok": True, "key": key, "value": body.value}


@router.delete("/{source_id}/{key:path}", status_code=204)
async def reset_setting(
    source_id: int,
    key: str,
    session: AsyncSession = Depends(get_session),
):
    existing = (await session.execute(
        select(PipelineSetting).where(
            PipelineSetting.pipeline_id == source_id,
            PipelineSetting.key == key,
        )
    )).scalar_one_or_none()
    if existing:
        await session.delete(existing)
        await session.commit()
