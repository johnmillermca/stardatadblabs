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
# Each entry: (key, label, section, default, unit, needs_restart, help)
SETTING_REGISTRY = [
    # Reading from the source
    ("parallelism",          "Parallel readers during snapshot", "reading", "4",    "",   True,  "Also the number of extra connections while copying"),
    ("snapshot_chunk_mb",    "Snapshot chunk size",             "reading", "64",   "MB", True,  "MB for MongoDB; rows for PostgreSQL and Oracle"),
    ("snapshot_fetch_size",  "Rows per read while copying",     "reading", "1024", "",   False, "Rows per round trip during a snapshot"),
    ("poll_max_batch_size",  "Changes per batch while streaming","reading","2048", "",   False, "Bigger = faster catch-up, more memory"),
    ("heartbeat_s",          "Heartbeat",                       "reading", "30",   "s",  False, "Keeps the log position moving on quiet sources"),
    ("read_from",            "Read from",                       "reading", "secondary_preferred", "", False, "Keeps load off the primary where the database allows it"),
    ("full_changelog",       "Full row before and after a change","reading","true","",  True,  "Exact versions for history and deletes"),
    # Flink job
    ("checkpoint_interval_s","Checkpoint every",                "flink",   "60",   "s",  False, "How often Flink takes a checkpoint"),
    ("restart_strategy",     "Restart strategy",                "flink",   "exponential-delay","", False, "exponential-delay | fixed-delay | none"),
    ("max_restart_backoff_s","Max restart backoff",             "flink",   "300",  "s",  False, "Maximum wait between restarts"),
    # Writing to Doris
    ("sink_flush_interval_ms","Flush every",                    "doris",   "10000","ms", False, "sink.buffer-flush.interval"),
    ("sink_flush_max_rows",  "Flush at rows",                   "doris",   "50000","",  False, "sink.buffer-flush.max-rows"),
    ("sink_max_retries",     "Retries",                         "doris",   "3",    "",   False, "sink.max-retries"),
    # Alerts
    ("lag_alert_threshold_s","Lag alert threshold",             "alerts",  "300",  "s",  False, "Open an alert when lag exceeds this"),
    ("oplog_warn_hours",     "Oplog-window warning level",      "alerts",  "72",   "h",  False, "72 hours covers a weekend outage"),
    ("oplog_min_hours",      "Oplog-window minimum",            "alerts",  "12",   "h",  False, "Below this blocks Submit"),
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
            "key":          key,
            "label":        label,
            "section":      section,
            "default":      db_defaults.get(key, default),
            "unit":         unit,
            "needs_restart": needs_restart,
            "help":         help_,
        }
        for key, label, section, default, unit, needs_restart, help_ in SETTING_REGISTRY
    ]


@router.get("/{source_id}")
async def source_settings(source_id: int, session: AsyncSession = Depends(get_session)):
    """Return settings for one source: draft override > live override > workspace default."""
    # Workspace defaults
    db_defaults = {r.key: r.value for r in (await session.execute(select(Setting))).scalars().all()}
    # Pipeline overrides (latest per key)
    overrides = (await session.execute(
        select(PipelineSetting).where(PipelineSetting.pipeline_id == source_id)
    )).scalars().all()
    override_map = {r.key: r.value for r in overrides}

    return [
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
        }
        for key, label, section, default, unit, needs_restart, help_ in SETTING_REGISTRY
    ]


@router.put("/{source_id}/{key}")
async def save_setting(
    source_id: int,
    key: str,
    body: SettingValueIn,
    session: AsyncSession = Depends(get_session),
):
    # Validate key is in registry
    valid_keys = {r[0] for r in SETTING_REGISTRY}
    if key not in valid_keys:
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


@router.delete("/{source_id}/{key}", status_code=204)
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
