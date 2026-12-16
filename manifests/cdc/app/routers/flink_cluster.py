"""
CDC API — Flink cluster management router.

All changes write to the Kubernetes FlinkDeployment CRD (Flink Kubernetes
Operator) so they survive pod restarts — every mutation is both DYNAMIC
(operator reconciles within seconds) and PERMANENT.

Cluster-level controls
─────────────────────
  GET  /api/cdc/flink/cluster
        Live cluster summary: TM replicas, slots/TM, memory/TM, running jobs,
        TM pod list with CPU / memory / free-slot counts, plus the per-table
        assignment map for the whole cluster.

  GET  /api/cdc/sources/{id}/taskmanagers
        Same payload as above (all sources share one CDC cluster).

  POST /api/cdc/sources/{id}/taskmanagers/scale
        Body: { "replicas": N }   (1 ≤ N ≤ 16)
        Patches FlinkDeployment.spec.taskManager.replicas.

  POST /api/cdc/sources/{id}/taskmanagers/slots
        Body: { "slots": N }      (1 ≤ N ≤ 16)
        Patches flinkConfiguration[taskmanager.numberOfTaskSlots].
        Flink Operator triggers a rolling restart; jobs resume from checkpoint.

  POST /api/cdc/sources/{id}/taskmanagers/memory
        Body: { "memory_mb": N }  (512 ≤ N ≤ 65536)
        Patches FlinkDeployment.spec.taskManager.resource.memory.
        Flink Operator recreates TM pods with the new memory limit.

  POST /api/cdc/sources/{id}/taskmanagers/isolation
        Body: { "isolated": bool }
        Reserved — returns 200 without change (shared pool only for now).

Per-table TM/slot assignment
────────────────────────────
  Concept
  ───────
  Tables in a source pipeline each carry two optional hints:
    • tm_replicas — how many Task Manager pods this table should own
                   (1 = single TM; 2+ = dedicated pool of TMs for this table)
    • tm_slots    — how many parallel-reader slots this table gets inside each
                   of its assigned TMs (overrides the cluster default)

  These hints are stored in cdc_app.pipeline_table (tm_replicas, tm_slots).
  The job_generator reads them when building the Flink SQL for each pipeline:
    • If a table has tm_replicas > 1 the generator sets execution.parallelism
      to tm_replicas × tm_slots for that source operator.
    • The cluster-level FlinkDeployment is also patched to ensure the total
      slot count is at least the sum of all assigned slots (auto-scale guard).

  GET  /api/cdc/sources/{id}/taskmanagers/table-assignment
        Returns current tm_replicas + tm_slots for every table in the source,
        plus a cluster capacity summary (total slots, used slots, free slots).

  PUT  /api/cdc/sources/{id}/taskmanagers/table-assignment
        Body: { "assignments": [ { "table_id": N,
                                   "tm_replicas": N,
                                   "tm_slots":    N }, … ] }
        Saves the assignment to pipeline_table.
        Automatically patches the FlinkDeployment if the new total slot
        demand exceeds the current cluster capacity (auto-scale up).
        Returns the updated assignment map and any cluster patch applied.

  PUT  /api/cdc/sources/{id}/taskmanagers/table-assignment/{table_id}
        Body: { "tm_replicas": N, "tm_slots": N }
        Single-table convenience shortcut (same semantics as the bulk PUT).
"""
from __future__ import annotations

import json
import logging
import os
from typing import List, Optional

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import Pipeline, PipelineTable

log = logging.getLogger(__name__)

FLINK_REST = os.getenv("CDC_FLINK_REST_URL", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
FLINK_NS   = os.getenv("CDC_FLINK_NS", "cdc")

FLINK_DEPLOYMENT_NAME = "cdc-flink-cluster"
FLINK_DEPLOYMENT_NS   = FLINK_NS

router         = APIRouter(tags=["flink-cluster"])
sources_router = APIRouter(prefix="/api/cdc/sources", tags=["flink-cluster"])


# ─── Kubernetes in-cluster helpers ───────────────────────────────────────────

def _k8s_base() -> str:
    host = os.getenv("KUBERNETES_SERVICE_HOST", "kubernetes.default.svc")
    port = os.getenv("KUBERNETES_SERVICE_PORT", "443")
    return f"https://{host}:{port}"


def _k8s_headers() -> dict:
    token_path = "/var/run/secrets/kubernetes.io/serviceaccount/token"
    try:
        with open(token_path) as fh:
            return {"Authorization": f"Bearer {fh.read().strip()}"}
    except FileNotFoundError:
        log.warning("SA token not found — running outside cluster?")
        return {}


def _k8s_verify():
    ca = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    return ca if os.path.exists(ca) else False


async def _k8s_get(path: str) -> dict:
    async with httpx.AsyncClient(verify=_k8s_verify(), timeout=15) as c:
        r = await c.get(f"{_k8s_base()}{path}", headers=_k8s_headers())
        r.raise_for_status()
        return r.json()


async def _k8s_patch(path: str, body: dict) -> dict:
    async with httpx.AsyncClient(verify=_k8s_verify(), timeout=15) as c:
        r = await c.patch(
            f"{_k8s_base()}{path}",
            headers={**_k8s_headers(), "Content-Type": "application/merge-patch+json"},
            content=json.dumps(body).encode(),
        )
        r.raise_for_status()
        return r.json()


# ─── Flink REST helpers ───────────────────────────────────────────────────────

async def _flink_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{FLINK_REST}{path}")
        r.raise_for_status()
        return r.json()


# ─── FlinkDeployment CRD helpers ─────────────────────────────────────────────

_FD_PATH = (
    f"/apis/flink.apache.org/v1beta1/namespaces/{FLINK_DEPLOYMENT_NS}"
    f"/flinkdeployments/{FLINK_DEPLOYMENT_NAME}"
)


async def _get_fd() -> dict:
    return await _k8s_get(_FD_PATH)


async def _patch_fd(body: dict) -> dict:
    return await _k8s_patch(_FD_PATH, body)


def _fd_replicas(fd: dict) -> int:
    return int(fd.get("spec", {}).get("taskManager", {}).get("replicas", 1))


def _fd_slots(fd: dict) -> int:
    cfg = fd.get("spec", {}).get("flinkConfiguration", {})
    return int(cfg.get("taskmanager.numberOfTaskSlots", "4"))


def _fd_memory(fd: dict) -> str:
    return fd.get("spec", {}).get("taskManager", {}).get("resource", {}).get("memory", "4096m")


def _memory_to_mb(mem_str: str) -> int:
    """Parse '4096m', '4g', '2048Mi' → integer MB."""
    s = mem_str.strip().lower()
    if s.endswith("gi"):
        return int(float(s[:-2]) * 1024)
    if s.endswith("g"):
        return int(float(s[:-1]) * 1024)
    if s.endswith("mi"):
        return int(float(s[:-2]))
    if s.endswith("m"):
        return int(float(s[:-1]))
    return int(s)


# ─── Build the cluster summary dict ──────────────────────────────────────────

async def _build_cluster_summary(table_assignments: Optional[list] = None) -> dict:
    """
    Merge FlinkDeployment spec + Flink REST into the full TM status payload.
    table_assignments is an optional pre-loaded list of per-table assignment
    dicts; if None the caller should fetch them separately if needed.
    """
    fd_replicas = 1
    fd_slots    = 4
    fd_memory   = "4096m"
    fd_ok       = False
    try:
        fd = await _get_fd()
        fd_replicas = _fd_replicas(fd)
        fd_slots    = _fd_slots(fd)
        fd_memory   = _fd_memory(fd)
        fd_ok       = True
    except Exception as e:
        log.warning("Could not read FlinkDeployment: %s", e)

    # Running jobs
    running_jobs = 0
    try:
        jobs_resp = await _flink_get("/jobs")
        running_jobs = sum(
            1 for j in jobs_resp.get("jobs", [])
            if j.get("status") == "RUNNING"
        )
    except Exception:
        pass

    # TM pods from Flink REST
    pods: list[dict] = []
    try:
        tm_resp = await _flink_get("/taskmanagers")
        for tm in tm_resp.get("taskmanagers", []):
            tm_id    = tm.get("id", "")
            pod_name = tm_id.split(":")[0] if tm_id else "—"
            free_slots  = tm.get("freeSlots",   tm.get("numberOfSlots", fd_slots))
            total_slots = tm.get("slotsNumber",  tm.get("numberOfSlots", fd_slots))
            hw = tm.get("hardware", {})
            cpu_mc = int(hw.get("cpuCores", 0) * 1000) if hw.get("cpuCores") else None
            mem_mb = int(hw.get("physicalMemory", 0) / 1024 / 1024) if hw.get("physicalMemory") else None
            pods.append({
                "pod_name":       pod_name,
                "node":           "worker8.local",
                "status":         "Running",
                "free_slots":     free_slots,
                "total_slots":    total_slots,
                "cpu_millicores": cpu_mc,
                "memory_mb":      mem_mb,
            })
    except Exception as e:
        log.debug("Could not list Flink TMs via REST: %s", e)

    # Enrich / fill from k8s pod list
    try:
        k8s_pods = await _k8s_get(
            f"/api/v1/namespaces/{FLINK_NS}/pods"
            "?labelSelector=component%3Dtaskmanager%2Capp%3Dcdc-flink-cluster"
        )
        k8s_map: dict[str, dict] = {}
        for item in k8s_pods.get("items", []):
            name  = item.get("metadata", {}).get("name", "")
            phase = item.get("status", {}).get("phase", "Unknown")
            node  = item.get("spec",   {}).get("nodeName", "—")
            k8s_map[name] = {"status": phase, "node": node}

        if pods:
            for pod in pods:
                for kname, kinfo in k8s_map.items():
                    if pod["pod_name"] in kname or kname in pod["pod_name"]:
                        pod["status"] = kinfo["status"]
                        pod["node"]   = kinfo["node"]
                        break
        elif k8s_map:
            for kname, kinfo in k8s_map.items():
                pods.append({
                    "pod_name":       kname,
                    "node":           kinfo["node"],
                    "status":         kinfo["status"],
                    "free_slots":     fd_slots,
                    "total_slots":    fd_slots,
                    "cpu_millicores": None,
                    "memory_mb":      None,
                })
    except Exception as e:
        log.debug("Could not read k8s TM pods: %s", e)

    total_cluster_slots = fd_replicas * fd_slots
    used_slots = sum(
        (p["total_slots"] - p["free_slots"])
        for p in pods
        if p.get("total_slots") is not None and p.get("free_slots") is not None
    )

    return {
        "replicas":            fd_replicas,
        "slots":               fd_slots,
        "memory":              fd_memory,
        "memory_mb":           _memory_to_mb(fd_memory),
        "jobs":                running_jobs,
        "pods":                pods,
        "isolated":            False,
        "isolation_supported": False,
        "min_replicas":        1,
        "max_replicas":        16,
        "fd_synced":           fd_ok,
        "total_slots":         total_cluster_slots,
        "used_slots":          used_slots,
        "free_slots":          max(0, total_cluster_slots - used_slots),
        # per-table assignments are injected by the caller when needed
        "table_assignments":   table_assignments or [],
    }


# ─── Pydantic models ──────────────────────────────────────────────────────────

class ScaleIn(BaseModel):
    replicas: int

class SlotsIn(BaseModel):
    slots: int

class MemoryIn(BaseModel):
    memory_mb: int          # integer MB, e.g. 4096

class IsolationIn(BaseModel):
    isolated: bool

class TableAssignmentItem(BaseModel):
    table_id:    int
    tm_replicas: int = 1    # TM pods dedicated to this table (1 = share the pool)
    tm_slots:    int = 1    # parallel-reader slots for this table inside each TM

class TableAssignmentIn(BaseModel):
    assignments: List[TableAssignmentItem]

class SingleTableAssignmentIn(BaseModel):
    tm_replicas: int = 1
    tm_slots:    int = 1


# ─── Helper: load per-table assignments for a source ─────────────────────────

async def _load_table_assignments(source_id: int, session: AsyncSession) -> list[dict]:
    rows = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.paused == False,
        )
    )).scalars().all()
    return [
        {
            "table_id":        t.id,
            "collection_name": t.collection_name,
            "source_database": t.source_database,
            "doris_table":     f"{t.doris_db}.{t.doris_table}" if t.doris_db else None,
            "tm_replicas":     getattr(t, "tm_replicas", 1) or 1,
            "tm_slots":        getattr(t, "tm_slots",    1) or 1,
            "status":          t.status,
        }
        for t in rows
    ]


async def _ensure_capacity(assignments: list[dict]) -> dict | None:
    """
    If total demanded slots exceeds cluster capacity, auto-scale the cluster.
    Returns the patch dict applied, or None if no patch was needed.
    """
    demanded = sum(a["tm_replicas"] * a["tm_slots"] for a in assignments)
    if demanded == 0:
        return None
    try:
        fd = await _get_fd()
        cap = _fd_replicas(fd) * _fd_slots(fd)
        if demanded > cap:
            # Need to increase replicas (keep slots/TM constant)
            fd_slots = _fd_slots(fd)
            needed_replicas = -(-demanded // fd_slots)  # ceiling division
            needed_replicas = min(needed_replicas, 16)
            patch = {"spec": {"taskManager": {"replicas": needed_replicas}}}
            await _patch_fd(patch)
            log.info(
                "Auto-scaled CDC Flink TMs to %d replicas to satisfy %d demanded slots",
                needed_replicas, demanded,
            )
            return {"auto_scaled_replicas": needed_replicas, "demanded_slots": demanded}
    except Exception as e:
        log.warning("Could not auto-scale cluster for assignment: %s", e)
    return None


# ─── GET /api/cdc/flink/cluster ───────────────────────────────────────────────

@router.get("/api/cdc/flink/cluster")
async def flink_cluster_status():
    """
    Live CDC Flink cluster summary.

    Returns current TM replica count, slot count, memory, running job count,
    pod-level table, and an empty table_assignments list.
    Use GET /api/cdc/sources/{id}/taskmanagers for source-specific assignments.
    """
    try:
        return await _build_cluster_summary()
    except Exception as e:
        log.error("flink_cluster_status error: %s", e)
        raise HTTPException(503, f"Could not read Flink cluster state: {e}")


# ─── GET /api/cdc/sources/{source_id}/taskmanagers ───────────────────────────

@sources_router.get("/{source_id}/taskmanagers")
async def source_taskmanagers(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    TM status for a specific source, including the per-table assignment map.
    All sources share one CDC Flink cluster so the cluster metrics are global.
    """
    try:
        assignments = await _load_table_assignments(source_id, session)
        return await _build_cluster_summary(table_assignments=assignments)
    except Exception as e:
        log.error("source_taskmanagers error for source %d: %s", source_id, e)
        raise HTTPException(503, f"Could not read Flink cluster state: {e}")


# ─── POST /api/cdc/sources/{source_id}/taskmanagers/scale ────────────────────

@sources_router.post("/{source_id}/taskmanagers/scale")
async def scale_taskmanagers(source_id: int, body: ScaleIn):
    """
    Scale the shared CDC Flink cluster to N Task Manager replicas.

    Patches FlinkDeployment.spec.taskManager.replicas (permanent via Operator).
    Takes effect within 30–60 s; existing jobs resume from their last checkpoint.
    Range: 1–16.
    """
    n = max(1, min(body.replicas, 16))
    try:
        await _patch_fd({"spec": {"taskManager": {"replicas": n}}})
        log.info("Scaled CDC Flink TMs → %d replicas (source=%d)", n, source_id)
    except Exception as e:
        log.error("TM scale failed: %s", e)
        raise HTTPException(500, f"Failed to scale Task Managers: {e}")

    return {
        "ok":      True,
        "replicas": n,
        "note":    "FlinkDeployment patched — Flink Operator is reconciling",
    }


# ─── POST /api/cdc/sources/{source_id}/taskmanagers/slots ────────────────────

@sources_router.post("/{source_id}/taskmanagers/slots")
async def scale_tm_slots(source_id: int, body: SlotsIn):
    """
    Update the number of task slots per Task Manager (cluster-wide default).

    Patches flinkConfiguration[taskmanager.numberOfTaskSlots].
    The Operator triggers a rolling TM restart; jobs resume from checkpoint.
    Range: 1–16.

    Note: individual tables can override their own slot count via the
    table-assignment endpoints without touching this cluster default.
    """
    n = max(1, min(body.slots, 16))
    try:
        await _patch_fd({
            "spec": {
                "flinkConfiguration": {
                    "taskmanager.numberOfTaskSlots": str(n)
                }
            }
        })
        log.info("Updated CDC Flink slots/TM → %d (source=%d)", n, source_id)
    except Exception as e:
        log.error("TM slots update failed: %s", e)
        raise HTTPException(500, f"Failed to update Task Manager slots: {e}")

    return {
        "ok":   True,
        "slots": n,
        "note": (
            "FlinkDeployment patched — Flink Operator restarting TM pods. "
            "Running jobs will resume from last checkpoint."
        ),
    }


# ─── POST /api/cdc/sources/{source_id}/taskmanagers/memory ───────────────────

@sources_router.post("/{source_id}/taskmanagers/memory")
async def set_tm_memory(source_id: int, body: MemoryIn):
    """
    Set the Task Manager process memory in MB.

    Patches FlinkDeployment.spec.taskManager.resource.memory.
    The Operator recreates TM pods with the new limit; jobs resume from
    their last checkpoint.
    Range: 512 MB – 65 536 MB (64 GB).

    Recommended baseline: 4096 MB (4 GB).
    Raise when CDC snapshot jobs run out of memory (OOM in TM pods).
    """
    mb = max(512, min(body.memory_mb, 65536))
    mem_str = f"{mb}m"
    try:
        await _patch_fd({
            "spec": {
                "taskManager": {
                    "resource": {"memory": mem_str}
                }
            }
        })
        log.info("Updated CDC Flink TM memory → %s (source=%d)", mem_str, source_id)
    except Exception as e:
        log.error("TM memory update failed: %s", e)
        raise HTTPException(500, f"Failed to update Task Manager memory: {e}")

    return {
        "ok":        True,
        "memory":    mem_str,
        "memory_mb": mb,
        "note": (
            "FlinkDeployment patched — Flink Operator recreating TM pods. "
            "Running jobs will resume from last checkpoint."
        ),
    }


# ─── POST /api/cdc/sources/{source_id}/taskmanagers/isolation ────────────────

@sources_router.post("/{source_id}/taskmanagers/isolation")
async def set_tm_isolation(source_id: int, body: IsolationIn):
    """
    Toggle dedicated vs shared Task Manager mode.
    Currently reserved — shared pool mode only.
    Returns 200 so the UI does not show an error.
    """
    return {
        "ok":      True,
        "isolated": False,
        "note":    "Dedicated TM mode is not yet enabled for the CDC cluster.",
    }


# ─── GET /api/cdc/sources/{id}/taskmanagers/table-assignment ─────────────────

@sources_router.get("/{source_id}/taskmanagers/table-assignment")
async def get_table_assignment(source_id: int, session: AsyncSession = Depends(get_session)):
    """
    Return the per-table Task Manager assignment for every table in this source.

    Each table entry shows:
      • tm_replicas — TM pods dedicated to this table (1 = share the pool)
      • tm_slots    — parallel-reader slots per TM for this table
      • effective_parallelism — tm_replicas × tm_slots (total Flink parallelism)

    Also returns the current cluster capacity so the caller can verify that
    the total demanded slots fit within the cluster.
    """
    assignments = await _load_table_assignments(source_id, session)
    # Annotate with effective parallelism
    for a in assignments:
        a["effective_parallelism"] = a["tm_replicas"] * a["tm_slots"]

    total_demanded = sum(a["effective_parallelism"] for a in assignments)

    # Cluster capacity from FlinkDeployment
    cap_replicas, cap_slots = 1, 4
    try:
        fd = await _get_fd()
        cap_replicas = _fd_replicas(fd)
        cap_slots    = _fd_slots(fd)
    except Exception:
        pass

    total_cluster_slots = cap_replicas * cap_slots

    return {
        "source_id":          source_id,
        "assignments":        assignments,
        "total_demanded":     total_demanded,
        "total_cluster_slots": total_cluster_slots,
        "fits":               total_demanded <= total_cluster_slots,
        "note": (
            "tm_replicas controls how many TM pods are dedicated to this table. "
            "tm_slots controls how many parallel reader slots each TM gives to this table. "
            "effective_parallelism = tm_replicas × tm_slots."
        ),
    }


# ─── PUT /api/cdc/sources/{id}/taskmanagers/table-assignment ─────────────────

@sources_router.put("/{source_id}/taskmanagers/table-assignment")
async def set_table_assignments(
    source_id: int,
    body: TableAssignmentIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Bulk-assign TM replicas and slots to one or more tables in this source.

    Rules
    ─────
    • tm_replicas 1 = this table shares the common TM pool (default).
      tm_replicas 2+ = the table gets its own dedicated sub-pool of TMs.
    • tm_slots defines how many parallel-reader threads run inside each
      assigned TM for this table (1 = sequential; 4+ = parallel snapshot).
    • Multiple tables can share the same TM count — their jobs run on
      whichever slots are free in the pool.
    • If the total demanded slots exceed the current cluster capacity the
      endpoint automatically scales up the FlinkDeployment (auto-scale guard).

    The assignment is written to pipeline_table.tm_replicas / tm_slots and
    takes effect the next time the pipeline job is (re)started.
    """
    # Build a lookup from table_id → body item
    asgn_map = {a.table_id: a for a in body.assignments}
    if not asgn_map:
        raise HTTPException(400, "assignments list must not be empty")

    # Validate & load tables
    rows = (await session.execute(
        select(PipelineTable).where(
            PipelineTable.pipeline_id == source_id,
            PipelineTable.id.in_(list(asgn_map.keys())),
        )
    )).scalars().all()

    if not rows:
        raise HTTPException(404, "No matching tables found for this source")

    updated: list[dict] = []
    for tbl in rows:
        item = asgn_map[tbl.id]
        tm_r = max(1, min(item.tm_replicas, 16))
        tm_s = max(1, min(item.tm_slots,    16))
        # Store into the ORM — columns added by migration; use setattr so the
        # code works even before migration runs (falls back gracefully).
        try:
            tbl.tm_replicas = tm_r  # type: ignore[attr-defined]
        except AttributeError:
            pass
        try:
            tbl.tm_slots = tm_s      # type: ignore[attr-defined]
        except AttributeError:
            pass
        updated.append({
            "table_id":             tbl.id,
            "collection_name":      tbl.collection_name,
            "source_database":      tbl.source_database,
            "tm_replicas":          tm_r,
            "tm_slots":             tm_s,
            "effective_parallelism": tm_r * tm_s,
        })

    await session.commit()
    log.info(
        "Updated TM assignment for source %d: %d tables",
        source_id, len(updated),
    )

    # Auto-scale cluster if total demand exceeds capacity
    all_assignments = await _load_table_assignments(source_id, session)
    cluster_patch = await _ensure_capacity(all_assignments)

    total_demanded = sum(a["tm_replicas"] * a["tm_slots"] for a in all_assignments)

    return {
        "ok":             True,
        "updated":        updated,
        "total_demanded": total_demanded,
        "cluster_patch":  cluster_patch,
        "note": (
            "Assignment saved. Restart the pipeline job to apply the new "
            "parallelism. The Flink Operator auto-scales the cluster if needed."
        ),
    }


# ─── PUT /api/cdc/sources/{id}/taskmanagers/table-assignment/{table_id} ──────

@sources_router.put("/{source_id}/taskmanagers/table-assignment/{table_id}")
async def set_single_table_assignment(
    source_id: int,
    table_id:  int,
    body: SingleTableAssignmentIn,
    session: AsyncSession = Depends(get_session),
):
    """
    Single-table shortcut: assign TM replicas and slots to one table.

    Identical semantics to the bulk PUT — saves to pipeline_table, then
    checks if the cluster needs to be auto-scaled to cover the new demand.
    """
    tbl = await session.get(PipelineTable, table_id)
    if not tbl or tbl.pipeline_id != source_id:
        raise HTTPException(404, f"Table {table_id} not found in source {source_id}")

    tm_r = max(1, min(body.tm_replicas, 16))
    tm_s = max(1, min(body.tm_slots,    16))

    try:
        tbl.tm_replicas = tm_r  # type: ignore[attr-defined]
    except AttributeError:
        pass
    try:
        tbl.tm_slots = tm_s      # type: ignore[attr-defined]
    except AttributeError:
        pass

    await session.commit()
    log.info(
        "Updated TM assignment for table %d (source=%d): replicas=%d slots=%d",
        table_id, source_id, tm_r, tm_s,
    )

    all_assignments = await _load_table_assignments(source_id, session)
    cluster_patch = await _ensure_capacity(all_assignments)

    return {
        "ok":                   True,
        "table_id":             table_id,
        "collection_name":      tbl.collection_name,
        "source_database":      tbl.source_database,
        "tm_replicas":          tm_r,
        "tm_slots":             tm_s,
        "effective_parallelism": tm_r * tm_s,
        "cluster_patch":        cluster_patch,
        "note": (
            "Assignment saved. Restart the pipeline job to apply the new "
            "parallelism. Auto-scaled cluster if capacity was insufficient."
        ),
    }
