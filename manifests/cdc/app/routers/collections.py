"""
CDC API — collections (pipeline_table) router.

Corresponds to screen 3 (collection detail) in the design guide.

Endpoints:
  GET    /api/cdc/collections                      — list collections for a source
  POST   /api/cdc/collections                      — add a collection
  GET    /api/cdc/collections/{id}                 — collection detail
  PUT    /api/cdc/collections/{id}                 — update write/delete mode
  PATCH  /api/cdc/collections/{id}/config          — change write mode / deletes / new-field policy / field rules
  GET    /api/cdc/collections/{id}/columns         — live source columns + their rules (+ samples)
  POST   /api/cdc/collections/{id}/check-new-fields — look for new source columns and apply the policy
  DELETE /api/cdc/collections/{id}                 — permanently delete collection + field map
  GET    /api/cdc/collections/{id}/fields          — field map
  POST   /api/cdc/collections/{id}/sample          — trigger re-sample
  POST   /api/cdc/collections/{id}/field-rule      — set field landing rule
  GET    /api/cdc/collections/{id}/history         — history of one document
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Connection, FieldMap, Metric, Pipeline, PipelineTable
from app.process_engine import (
    _write_log, LANDS_AS, apply_new_field_policy, is_sensitive_name, load_table_schemas,
    oracle_columns_changed, persist_table_config, reconfigure_table, replication_mode_of, table_targets,
    ReplicationModeLocked,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/cdc/collections", tags=["collections"])


async def _stype(session: AsyncSession, tbl: PipelineTable) -> str:
    p = await session.get(Pipeline, tbl.pipeline_id)
    return (p.source_type or "").lower() if p else ""


async def _pipeline_conn(session: AsyncSession, tbl: PipelineTable):
    p = await session.get(Pipeline, tbl.pipeline_id)
    conn = await session.get(Connection, p.connection_id) if p else None
    if not p or not conn:
        raise HTTPException(404, "Pipeline or connection not found")
    return p, conn


class CollectionIn(BaseModel):
    pipeline_id:     int
    source_database: str
    collection_name: str
    doris_db:        Optional[str] = None
    doris_table:     Optional[str] = None
    write_mode:      str = "current_state"
    delete_mode:     str = "mark_deleted"
    history_on:      bool = False
    history_days:    int = 400


class FieldRuleIn(BaseModel):
    field_name: str
    lands_as:   str   # column | json_column | mask_hash | mask_last4 | exclude | extra
    mask_type:  Optional[str] = None


@router.get("")
async def list_collections(
    pipeline_id: int,
    database: Optional[str] = None,
    search: Optional[str] = None,
    filter: Optional[str] = None,
    page: int = 1,
    session: AsyncSession = Depends(get_session),
):
    q = select(PipelineTable).where(PipelineTable.pipeline_id == pipeline_id)
    if database:
        q = q.where(PipelineTable.source_database == database)
    if search:
        from sqlalchemy import func
        q = q.where(func.lower(PipelineTable.collection_name).like(f"%{search.lower()}%"))
    q = q.offset((page - 1) * 50).limit(50)
    rows = (await session.execute(q)).scalars().all()

    # Attach latest metric per collection
    result = []
    for r in rows:
        metric = (await session.execute(
            select(Metric)
            .where(Metric.pipeline_id == pipeline_id,
                   Metric.collection_name == r.collection_name)
            .order_by(Metric.recorded_at.desc())
            .limit(1)
        )).scalar_one_or_none()
        result.append({
            "id":                   r.id,
            "source_database":      r.source_database,
            "collection_name":      r.collection_name,
            "doris_db":             r.doris_db,
            "doris_table":          r.doris_table,
            "replication_mode":     replication_mode_of(r.write_mode, r.delete_mode),
            "write_mode":           r.write_mode,
            "delete_mode":          r.delete_mode,
            "history_on":           r.history_on,
            "new_field_policy":     r.new_field_policy or "extra",
            "hold_sensitive":       r.hold_sensitive is not False,
            "paused":               r.paused,
            "status":               r.status,
            "lag_ms":               metric.lag_ms if metric else None,
            "changes_per_sec":      metric.changes_per_sec if metric else None,
            # TM assignment — user-settable per table
            "tm_replicas":          r.tm_replicas,
            "tm_slots":             r.tm_slots,
            "snapshot_parallelism": r.snapshot_parallelism,
            # Initial-load chunking (Data Refresh dialog pre-selects these)
            "pk_column":            r.pk_column,
            "timestamp_column":     r.timestamp_column,
            "snapshot_chunk_size":  r.snapshot_chunk_size,
        })
    return result


@router.post("", status_code=201)
async def add_collection(body: CollectionIn, session: AsyncSession = Depends(get_session)):
    tbl = PipelineTable(**body.model_dump())
    # Default doris_table to collection_name
    if not tbl.doris_table:
        tbl.doris_table = tbl.collection_name
    session.add(tbl)
    await session.commit()
    await session.refresh(tbl)
    await _write_log(session, body.pipeline_id, "capture", "INFO",
        f"[ADD] {body.source_database}.{body.collection_name} added to replication "
        f"(id={tbl.id}, doris={tbl.doris_db}.{tbl.doris_table})")
    return {"id": tbl.id, "collection_name": tbl.collection_name}


@router.get("/{col_id}")
async def get_collection(col_id: int, session: AsyncSession = Depends(get_session)):
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    return {
        "id":                   tbl.id,
        "pipeline_id":          tbl.pipeline_id,
        "source_database":      tbl.source_database,
        "collection_name":      tbl.collection_name,
        "doris_db":             tbl.doris_db,
        "doris_table":          tbl.doris_table,
        "replication_mode":     replication_mode_of(tbl.write_mode, tbl.delete_mode),
        "write_mode":           tbl.write_mode,
        "delete_mode":          tbl.delete_mode,
        "history_on":           tbl.history_on,
        "history_days":         tbl.history_days,
        "new_field_policy":     tbl.new_field_policy or "extra",
        "hold_sensitive":       tbl.hold_sensitive is not False,
        "targets":              [{"role": x["role"], "db": x["db"], "table": x["tbl"], "kind": x["kind"]}
                                 for x in table_targets((await _stype(session, tbl)), tbl)],
        "paused":               tbl.paused,
        "status":               tbl.status,
        # TM assignment — user-settable per table
        "tm_replicas":          tbl.tm_replicas,
        "tm_slots":             tbl.tm_slots,
        "snapshot_parallelism": tbl.snapshot_parallelism,
    }


@router.put("/{col_id}")
async def update_collection(
    col_id: int,
    body: CollectionIn,
    session: AsyncSession = Depends(get_session),
):
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    for k, v in body.model_dump(exclude_unset=True).items():
        setattr(tbl, k, v)
    await session.commit()
    return {"id": tbl.id}



class TmAssignmentIn(BaseModel):
    """User-controlled Task Manager assignment for one table.
    effective_parallelism = tm_replicas × tm_slots.
    Both values are clamped to cluster free-slot capacity at job-start time.
    """
    tm_replicas:          int = 1   # number of TM pods to use
    tm_slots:             int = 1   # reader slots per TM pod
    snapshot_parallelism: Optional[int] = None   # override for snapshot phase only


@router.patch("/{col_id}/tm-assignment")
async def set_tm_assignment(
    col_id: int,
    body: TmAssignmentIn,
    session: AsyncSession = Depends(get_session),
):
    """Set Task Manager assignment for a table.

    Persists tm_replicas, tm_slots, and optional snapshot_parallelism.
    effective_parallelism = tm_replicas × tm_slots (clamped to free TM slots
    at job-start time by start_capture_process).

    Takes effect on next savepoint restart or capture start.
    """
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    if body.tm_replicas < 1:
        raise HTTPException(422, "tm_replicas must be >= 1")
    if body.tm_slots < 1:
        raise HTTPException(422, "tm_slots must be >= 1")

    tbl.tm_replicas          = body.tm_replicas
    tbl.tm_slots             = body.tm_slots
    if body.snapshot_parallelism is not None:
        tbl.snapshot_parallelism = body.snapshot_parallelism
    await session.commit()

    return {
        "ok":                   True,
        "id":                   tbl.id,
        "collection_name":      tbl.collection_name,
        "tm_replicas":          tbl.tm_replicas,
        "tm_slots":             tbl.tm_slots,
        "snapshot_parallelism": tbl.snapshot_parallelism,
        "effective_parallelism": tbl.tm_replicas * tbl.tm_slots,
        "note": (
            f"effective_parallelism={tbl.tm_replicas * tbl.tm_slots} "
            f"(clamped to free TM slots at job-start). "
            f"Takes effect on next capture start or savepoint restart."
        ),
    }



@router.get("/{col_id}/fields")
async def collection_fields(col_id: int, session: AsyncSession = Depends(get_session)):
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    rows = (await session.execute(
        select(FieldMap)
        .where(FieldMap.pipeline_id == tbl.pipeline_id,
               FieldMap.collection_name == tbl.collection_name)
    )).scalars().all()
    return [
        {
            "field_name":   r.field_name,
            "bson_types":   r.bson_types,
            "presence_pct": r.presence_pct,
            "lands_as":     r.lands_as,
            "mask_type":    r.mask_type,
            "sample_value": r.sample_value,
        }
        for r in rows
    ]


@router.post("/{col_id}/sample")
async def sample_collection(col_id: int, session: AsyncSession = Depends(get_session)):
    """
    Re-sample 1,000 documents from the source and update field_map.
    Uses source_check to do the actual sampling.
    """
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")

    # Get the pipeline's connection
    pipeline = await session.get(Pipeline, tbl.pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")
    conn = await session.get(Connection, pipeline.connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    from app.source_check import get_source_check
    checker = get_source_check(conn)
    fields = await checker.sample_collection(tbl.source_database, tbl.collection_name)

    # Upsert field_map rows
    for f in fields:
        existing = (await session.execute(
            select(FieldMap).where(
                FieldMap.pipeline_id == tbl.pipeline_id,
                FieldMap.collection_name == tbl.collection_name,
                FieldMap.field_name == f["field_name"],
            )
        )).scalar_one_or_none()
        if existing:
            existing.bson_types   = f.get("bson_types")
            existing.presence_pct = f.get("presence_pct")
            existing.sample_value = f.get("sample_value")
            existing.sampled_at   = datetime.utcnow()
        else:
            session.add(FieldMap(
                pipeline_id=tbl.pipeline_id,
                source_database=tbl.source_database,
                collection_name=tbl.collection_name,
                sampled_at=datetime.utcnow(),
                **{k: f.get(k) for k in ("field_name", "bson_types", "presence_pct", "sample_value")},
            ))
    await session.commit()
    return {"sampled_fields": len(fields)}


@router.post("/{col_id}/field-rule")
async def set_field_rule(
    col_id: int,
    body: FieldRuleIn,
    session: AsyncSession = Depends(get_session),
):
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    if body.lands_as not in LANDS_AS or body.lands_as == "pending":
        raise HTTPException(422, f"lands_as must be one of {', '.join(x for x in LANDS_AS if x != 'pending')}")

    # Update field_map
    fm = (await session.execute(
        select(FieldMap).where(
            FieldMap.pipeline_id == tbl.pipeline_id,
            FieldMap.collection_name == tbl.collection_name,
            FieldMap.field_name == body.field_name,
        )
    )).scalar_one_or_none()
    if fm:
        fm.lands_as  = body.lands_as
        fm.mask_type = body.mask_type
    else:
        session.add(FieldMap(
            pipeline_id=tbl.pipeline_id,
            source_database=tbl.source_database,
            collection_name=tbl.collection_name,
            field_name=body.field_name,
            lands_as=body.lands_as,
            mask_type=body.mask_type,
        ))
    await session.commit()
    return {"ok": True}


@router.get("/{col_id}/columns")
async def collection_columns(col_id: int, session: AsyncSession = Depends(get_session)):
    """Live source columns of the table merged with the rule stored for each, so the table
    page can show and change them.  `is_new` = no rule stored yet (policy not applied yet)."""
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    p, conn = await _pipeline_conn(session, tbl)
    from app.source_check import get_source_check
    try:
        raw = await get_source_check(conn).sample_collection(tbl.source_database, tbl.collection_name)
    except Exception as exc:
        raise HTTPException(502, f"Could not read the source table: {exc}")
    rules = {r.field_name.lower(): r.lands_as for r in (await session.execute(
        select(FieldMap).where(FieldMap.pipeline_id == tbl.pipeline_id,
                               FieldMap.source_database == tbl.source_database,
                               FieldMap.collection_name == tbl.collection_name))).scalars().all()}
    return {"columns": [{
        "name": r["field_name"], "type": r.get("bson_types"), "pct": r.get("presence_pct"),
        "sample": r.get("sample_value") or "", "key": bool(r.get("key")),
        "sensitive": is_sensitive_name(r["field_name"]),
        "lands_as": rules.get(r["field_name"].lower(), "column"),
        "is_new": bool(rules) and r["field_name"].lower() not in rules,
    } for r in raw]}


class ConfigIn(BaseModel):
    replication_mode: Optional[str]  = None   # standard | soft_delete | history  (sets write_mode + delete_mode)
    write_mode:       Optional[str]  = None   # current_state | current_state_history | append_every_change
    delete_mode:      Optional[str]  = None   # mark_deleted | ignore_deletes | delete_in_doris
    new_field_policy: Optional[str]  = None   # extra | add_column | ask
    hold_sensitive:   Optional[bool] = None
    field_rules:      Optional[dict[str, str]] = None
    apply:            bool = True             # restart a running table so the change takes effect now


@router.patch("/{col_id}/config")
async def set_collection_config(col_id: int, body: ConfigIn, session: AsyncSession = Depends(get_session)):
    """Change how a table is written (write mode, deletes, new-field policy, per-column rules).

    The change is stored in the CDC database and applied by the job generator whenever the
    table's jobs are (re)started.  With apply=true a running table is stopped with a
    savepoint and started again right away: Doris is altered in place where possible, and
    dropped + reloaded where old rows would otherwise keep the old rule (e.g. an un-masked
    value) — the response says which happened.
    """
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    p, conn = await _pipeline_conn(session, tbl)
    try:
        saved = await persist_table_config(
            session, p, conn, tbl, write_mode=body.write_mode, delete_mode=body.delete_mode,
            new_field_policy=body.new_field_policy, hold_sensitive=body.hold_sensitive,
            field_rules=body.field_rules, replication_mode=body.replication_mode, lock_mode=True)
    except ReplicationModeLocked as e:
        await session.rollback()
        raise HTTPException(409, str(e))
    except ValueError as e:
        await session.rollback()
        raise HTTPException(422, str(e))
    await session.commit()
    await _write_log(session, p.id, "capture", "INFO",
        f"[CONFIG] {tbl.source_database}.{tbl.collection_name}: replication_mode={saved['replication_mode']}, "
        f"write_mode={saved['write_mode']}, "
        f"delete_mode={saved['delete_mode']}, new_field_policy={saved['new_field_policy']}, "
        f"hold_sensitive={saved['hold_sensitive']}, rules changed: {sorted((body.field_rules or {}).keys())}")
    applied = {"restarted": False, "note": "stored; applies on the table's next start"}
    if body.apply:
        try:
            applied = await reconfigure_table(session, p, conn, tbl)
        except Exception as e:
            raise HTTPException(500, f"Saved, but applying to the running table failed: {e}")
    return {"ok": True, **saved, "applied": applied}


@router.post("/{col_id}/check-new-fields")
async def check_new_fields(col_id: int, apply: bool = True, session: AsyncSession = Depends(get_session)):
    """Compare the live source columns with the stored rules; every column without a rule is
    new and follows the table's new-field policy (extra / add as column / ask)."""
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")
    p, conn = await _pipeline_conn(session, tbl)
    found = await apply_new_field_policy(session, p, conn, [tbl])
    new = found.get(tbl.collection_name, [])
    applied = None
    if apply and (any(f["lands_as"] != "pending" for f in new)
                  or await oracle_columns_changed(conn, p.source_type.lower(), tbl)):
        applied = await reconfigure_table(session, p, conn, tbl)
    return {"ok": True, "new_fields": new, "applied": applied}


@router.delete("/{col_id}", status_code=200)
async def delete_collection(col_id: int, session: AsyncSession = Depends(get_session)):
    """
    Permanently delete a collection (PipelineTable) and its associated field map.
    Data already in Doris is preserved — only the replication configuration is removed.
    """
    tbl = await session.get(PipelineTable, col_id)
    if not tbl:
        raise HTTPException(404, "Collection not found")

    collection_name = tbl.collection_name
    source_database = tbl.source_database or ""
    pipeline_id     = tbl.pipeline_id
    doris_db        = tbl.doris_db or ""
    doris_table     = tbl.doris_table or ""

    # Delete all associated field map rows first (FK constraint)
    await session.execute(
        delete(FieldMap).where(
            FieldMap.pipeline_id     == pipeline_id,
            FieldMap.collection_name == collection_name,
        )
    )

    msg = (
        f"[DELETE] {source_database}.{collection_name} permanently removed from replication. "
        f"Doris table {doris_db}.{doris_table} preserved — only CDC configuration deleted."
    )

    # Delete the collection record
    await session.delete(tbl)
    await session.commit()

    log.info("Collection %d (%s) permanently deleted", col_id, collection_name)

    # Write to OS log file — this is the only record of the delete action
    await _write_log(session, pipeline_id, "capture", "INFO", msg)

    return {
        "ok":              True,
        "deleted_id":      col_id,
        "collection_name": collection_name,
        "note":            "Collection permanently removed. Data in Doris is preserved.",
    }
