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


# Hard ceiling on total task slots the Flink ResourceManager may ever request from
# Kubernetes (native-K8s mode creates TM pods on demand — without this it keeps
# requesting pods whenever jobs ask for more slots than exist).
#   max Task Managers = slotmanager.number-of-slots.max / taskmanager.numberOfTaskSlots
_CAP_KEY = "slotmanager.number-of-slots.max"


def _fd_cap_slots(fd: dict) -> Optional[int]:
    v = fd.get("spec", {}).get("flinkConfiguration", {}).get(_CAP_KEY)
    try:
        return int(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _fd_max_tms(fd: dict) -> Optional[int]:
    cap = _fd_cap_slots(fd)
    return max(1, cap // max(1, _fd_slots(fd))) if cap else None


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

_ACTIVE_JOB_STATES = ("RUNNING", "RESTARTING", "INITIALIZING", "CREATED", "RECONCILING")


async def _slots_needed() -> Optional[int]:
    """Slots the live capture jobs need: each job takes one slot per parallel subtask of its widest
    vertex (all vertices share one slot group).  None when Flink cannot be reached."""
    try:
        need = 0
        for j in (await _flink_get("/jobs/overview")).get("jobs", []):
            if j.get("state") in _ACTIVE_JOB_STATES:
                d = await _flink_get(f"/jobs/{j['jid']}")
                need += max((v.get("parallelism", 1) for v in d.get("vertices", [])), default=1)
        return need
    except Exception:
        return None


async def _guard_capacity(fd: dict, replicas: int, slots: int, what: str) -> None:
    """Refuse a change that REDUCES the slot count below what the live jobs need (they would sit in
    RESTARTING with NoResourceAvailableException).  Changes that keep or raise capacity pass."""
    new_cap = replicas * slots
    if new_cap >= _fd_replicas(fd) * _fd_slots(fd):
        return
    need = await _slots_needed()
    if need is not None and new_cap < need:
        raise HTTPException(409,
            f"{what} would leave {new_cap} slots ({replicas} Task Manager(s) x {slots}), but "
            f"{need} slots are needed by the running capture jobs. Stop some tables first, or keep at "
            f"least {need} slots.")


async def _build_cluster_summary(table_assignments: Optional[list] = None) -> dict:
    """
    Merge FlinkDeployment spec + Flink REST + k8s pod list into the full TM
    status payload.

    Pod listing strategy
    ────────────────────
    The CDC cluster uses Flink native-Kubernetes mode (fine-grained resource
    management).  TM pods are created ON DEMAND by the Flink JM when a job
    requests slots — there are NO standby TM pods when no jobs are running.

    We therefore query k8s with two label selectors:
      1. component=taskmanager,app=cdc-flink-cluster  (Flink Operator pods)
      2. type=flink-native-kubernetes,app=cdc-flink-cluster  (all Flink pods)
    and filter to non-jobmanager pods.  This catches TMs launched by both the
    Operator and the JM's own resource manager.

    When no TM pods exist (idle cluster), we build N synthetic "Configured"
    rows from the FlinkDeployment spec so the user can still see and edit
    per-TM settings.  Synthetic rows have status "Configured (idle)".
    """
    fd_replicas = 1
    fd_slots    = 4
    fd_memory   = "4096m"
    fd_max_tms: Optional[int] = None
    fd_cap:     Optional[int] = None
    fd_ok       = False
    try:
        fd = await _get_fd()
        fd_replicas = _fd_replicas(fd)
        fd_slots    = _fd_slots(fd)
        fd_memory   = _fd_memory(fd)
        fd_max_tms  = _fd_max_tms(fd)
        fd_cap      = _fd_cap_slots(fd)
        fd_ok       = True
    except Exception as e:
        log.warning("Could not read FlinkDeployment: %s", e)

    fd_memory_mb = _memory_to_mb(fd_memory)

    # Running jobs
    running_jobs = 0
    active_jobs = 0
    flink_up = False
    try:
        states = [j.get("state") for j in (await _flink_get("/jobs/overview")).get("jobs", [])]
        running_jobs = states.count("RUNNING")
        active_jobs = sum(1 for s in states if s in _ACTIVE_JOB_STATES)
        flink_up = True
    except Exception:
        pass

    # ── TM pods from Flink REST /taskmanagers ─────────────────────────────────
    # Each TM entry includes hardware info (CPU cores, physical memory in bytes).
    flink_tm_map: dict[str, dict] = {}  # pod_name_prefix → Flink TM info
    if flink_up:
        try:
            tm_resp = await _flink_get("/taskmanagers")
            for tm in tm_resp.get("taskmanagers", []):
                tm_id    = tm.get("id", "")
                # Flink TM id format: "<pod-name>:6122:6121" or "<host>:port:port"
                pod_prefix = tm_id.split(":")[0] if tm_id else ""
                hw = tm.get("hardware", {})
                flink_tm_map[pod_prefix] = {
                    "flink_id":    tm_id,
                    "free_slots":  tm.get("freeSlots",  tm.get("slotsNumber", fd_slots)),
                    "total_slots": tm.get("slotsNumber", tm.get("freeSlots", fd_slots)),
                    "cpu_mc":      int(hw.get("cpuCores", 0) * 1000) if hw.get("cpuCores") else None,
                    "mem_mb":      int(hw.get("physicalMemory", 0) / 1024 / 1024) if hw.get("physicalMemory") else None,
                }
        except Exception as e:
            log.debug("Could not read Flink /taskmanagers: %s", e)

    # ── k8s pod list — two selectors cover all TM launch modes ───────────────
    k8s_tm_pods: list[dict] = []
    try:
        # Selector 1: Operator-managed TMs
        sel1 = "component%3Dtaskmanager%2Capp%3Dcdc-flink-cluster"
        # Selector 2: JM-launched native-k8s TMs (type label set by Flink itself)
        sel2 = "type%3Dflink-native-kubernetes%2Capp%3Dcdc-flink-cluster"
        seen: set = set()
        for sel in (sel1, sel2):
            resp = await _k8s_get(f"/api/v1/namespaces/{FLINK_NS}/pods?labelSelector={sel}")
            for item in resp.get("items", []):
                name   = item.get("metadata", {}).get("name", "")
                labels = item.get("metadata", {}).get("labels", {})
                # Skip JobManager pods
                if labels.get("component") == "jobmanager":
                    continue
                if name in seen:
                    continue
                seen.add(name)
                phase = item.get("status", {}).get("phase", "Unknown")
                node  = item.get("spec",   {}).get("nodeName", "—")
                # Try to get resource limits from the container spec
                containers = item.get("spec", {}).get("containers", [])
                cpu_req_str = ""
                mem_req_str = ""
                for c in containers:
                    if c.get("name") == "flink-main-container":
                        res = c.get("resources", {})
                        cpu_req_str = res.get("limits", res.get("requests", {})).get("cpu", "")
                        mem_req_str = res.get("limits", res.get("requests", {})).get("memory", "")
                        break
                k8s_tm_pods.append({
                    "pod_name":    name,
                    "node":        node,
                    "phase":       phase,
                    "cpu_req_str": cpu_req_str,
                    "mem_req_str": mem_req_str,
                })
    except Exception as e:
        log.debug("Could not read k8s TM pods: %s", e)

    # ── Merge Flink REST info with k8s pod info ───────────────────────────────
    pods: list[dict] = []
    for kpod in k8s_tm_pods:
        pname = kpod["pod_name"]
        # Find matching Flink TM entry by pod name prefix
        finfo = {}
        for prefix, fi in flink_tm_map.items():
            if prefix and (prefix in pname or pname.startswith(prefix)):
                finfo = fi
                break
        # Parse k8s resource strings if Flink REST didn't provide them
        mem_mb = finfo.get("mem_mb") or _parse_k8s_mem(kpod["mem_req_str"]) or fd_memory_mb
        pods.append({
            "pod_name":       pname,
            "node":           kpod["node"],
            "status":         kpod["phase"],
            "free_slots":     finfo.get("free_slots", fd_slots),
            "total_slots":    finfo.get("total_slots", fd_slots),
            "cpu_millicores": finfo.get("cpu_mc"),
            "memory_mb":      mem_mb,
            # Per-TM editable fields (match cluster defaults initially)
            "configured_slots":    fd_slots,
            "configured_memory_mb": fd_memory_mb,
        })

    # ── Synthetic rows when no TM pods are running (idle cluster) ────────────
    # Show one row per configured replica so the user can see/edit per-TM settings.
    # "Idle" is only true when Flink is up and has no live job; otherwise the pods are simply not
    # there yet (JobManager / Task Manager restarting) and the jobs resume on their own.
    if not pods:
        idle = flink_up and active_jobs == 0
        for i in range(fd_replicas):
            pods.append({
                "pod_name":            f"taskmanager-{i+1} (configured)",
                "node":                "worker8.local",
                "status":              "Idle" if idle else "Starting",
                "free_slots":          fd_slots,
                "total_slots":         fd_slots,
                "cpu_millicores":      None,
                "memory_mb":           fd_memory_mb,
                "configured_slots":    fd_slots,
                "configured_memory_mb": fd_memory_mb,
            })
        if idle:
            tm_status_note = (
                f"No TM pods running — cluster is idle (no active jobs). "
                f"Showing {fd_replicas} configured TM(s). TM pods launch automatically when a job is submitted."
            )
        elif not flink_up:
            tm_status_note = (
                f"The Flink JobManager is restarting — the {fd_replicas} configured Task Manager(s) are not up yet. "
                f"Capture jobs resume from their last checkpoint when it is back."
            )
        else:
            tm_status_note = (
                f"{active_jobs} capture job(s) exist but the {fd_replicas} configured Task Manager(s) are not up yet. "
                f"The jobs start as soon as the pods are running."
            )
    else:
        tm_status_note = f"{len(pods)} Task Manager pod(s) running."

    total_cluster_slots = fd_replicas * fd_slots
    used_slots = sum(
        (p["total_slots"] - p["free_slots"])
        for p in pods
        if isinstance(p.get("total_slots"), int) and isinstance(p.get("free_slots"), int)
    )

    return {
        "replicas":            fd_replicas,
        "max_task_managers":   fd_max_tms,      # None = no cap configured
        "max_slots":           fd_cap,
        "live_task_managers":  len(pods) if k8s_tm_pods else 0,
        "slots":               fd_slots,
        "memory":              fd_memory,
        "memory_mb":           fd_memory_mb,
        "jobs":                running_jobs,
        "active_jobs":         active_jobs,
        "pods":                pods,
        "isolated":            False,
        "isolation_supported": False,
        "min_replicas":        1,
        "max_replicas":        16,
        "fd_synced":           fd_ok,
        "flink_up":            flink_up,
        "total_slots":         total_cluster_slots,
        "used_slots":          used_slots,
        "free_slots":          max(0, total_cluster_slots - used_slots),
        "tm_status_note":      tm_status_note,
        # per-table assignments are injected by the caller when needed
        "table_assignments":   table_assignments or [],
    }


def _parse_k8s_mem(mem_str: str) -> Optional[int]:
    """Parse k8s memory resource string (e.g. '4096Mi', '4Gi') → MB int."""
    if not mem_str:
        return None
    s = mem_str.strip()
    try:
        if s.endswith("Gi"):
            return int(float(s[:-2]) * 1024)
        if s.endswith("Mi"):
            return int(float(s[:-2]))
        if s.endswith("G"):
            return int(float(s[:-1]) * 1024)
        if s.endswith("M"):
            return int(float(s[:-1]))
        if s.endswith("m"):   # millicores / lowercase m = MB in Flink
            return int(float(s[:-1]))
        return int(s) // (1024 * 1024)  # assume bytes
    except (ValueError, TypeError):
        return None


# ─── Pydantic models ──────────────────────────────────────────────────────────

class ScaleIn(BaseModel):
    replicas: int

class MaxTMIn(BaseModel):
    max_task_managers: int      # 1–16: ceiling on TM pods Flink may ever create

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
            needed_replicas = min(needed_replicas, 16, _fd_max_tms(fd) or 16)  # never above the max-TM cap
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
        fd = await _get_fd()
        max_tms = _fd_max_tms(fd)
        if max_tms and n > max_tms:
            raise HTTPException(422,
                f"Cannot scale to {n} Task Managers: the cluster maximum is {max_tms}. "
                f"Raise 'Max Task Managers' first.")
        await _guard_capacity(fd, n, _fd_slots(fd), f"Scaling to {n} Task Manager(s)")
        await _patch_fd({"spec": {"taskManager": {"replicas": n}}})
        log.info("Scaled CDC Flink TMs → %d replicas (source=%d)", n, source_id)
    except HTTPException:
        raise
    except Exception as e:
        log.error("TM scale failed: %s", e)
        raise HTTPException(500, f"Failed to scale Task Managers: {e}")

    return {
        "ok":      True,
        "replicas": n,
        "note":    "FlinkDeployment patched — Flink Operator is reconciling",
    }


# ─── POST /api/cdc/sources/{source_id}/taskmanagers/max ──────────────────────

@sources_router.post("/{source_id}/taskmanagers/max")
async def set_max_taskmanagers(source_id: int, body: MaxTMIn):
    """
    Set the maximum number of Task Manager pods the Flink cluster may ever run.

    Writes flinkConfiguration[slotmanager.number-of-slots.max] =
    max_task_managers × taskmanager.numberOfTaskSlots on the FlinkDeployment
    (permanent; the key is in the cdc-flink-cluster ArgoCD ignoreDifferences so
    selfHeal does not revert it).  Flink's ResourceManager stops requesting new
    TM pods once this many slots exist.  Range 1–16.
    The Operator restarts the JobManager to apply it.
    """
    n = max(1, min(body.max_task_managers, 16))
    try:
        fd = await _get_fd()
        slots = _fd_slots(fd)
        await _guard_capacity(fd, min(n, _fd_replicas(fd)), slots, f"Setting the maximum to {n} Task Manager(s)")
        patch: dict = {"flinkConfiguration": {_CAP_KEY: str(n * slots)}}
        spec: dict = {"flinkConfiguration": patch["flinkConfiguration"]}
        if _fd_replicas(fd) > n:           # keep replicas <= max
            spec["taskManager"] = {"replicas": n}
        await _patch_fd({"spec": spec})
        log.info("Max CDC Flink TMs → %d (cap %d slots = %d × %d, source=%d)",
                 n, n * slots, n, slots, source_id)
    except HTTPException:
        raise
    except Exception as e:
        log.error("Max TM update failed: %s", e)
        raise HTTPException(500, f"Failed to set max Task Managers: {e}")
    return {
        "ok":                True,
        "max_task_managers": n,
        "max_slots":         n * slots,
        "note": "FlinkDeployment patched — Flink Operator is applying the new ceiling "
                "(JobManager restarts; capture jobs may need to be restarted).",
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
        cfg_patch = {"taskmanager.numberOfTaskSlots": str(n)}
        fd = await _get_fd()
        max_tms = _fd_max_tms(fd)          # keep "max Task Managers" constant
        await _guard_capacity(fd, _fd_replicas(fd), n, f"Setting {n} slots per Task Manager")
        if max_tms:
            cfg_patch[_CAP_KEY] = str(max_tms * n)
        await _patch_fd({"spec": {"flinkConfiguration": cfg_patch}})
        log.info("Updated CDC Flink slots/TM → %d (source=%d)", n, source_id)
    except HTTPException:
        raise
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


# ─── POST /api/cdc/sources/{id}/taskmanagers/pod-slots ───────────────────────
# Per-TM slot override.  Because Flink uses a single cluster-wide
# taskmanager.numberOfTaskSlots config, individual TM pods cannot have
# different slot counts.  This endpoint validates the request and applies
# the slot count cluster-wide (consistent with how Flink works), logging a
# clear explanation so the UI can display the right message.

class PodSlotsIn(BaseModel):
    pod_name: str
    slots:    int

@sources_router.post("/{source_id}/taskmanagers/pod-slots")
async def set_pod_slots(source_id: int, body: PodSlotsIn):
    """
    Set the slot count for a specific Task Manager pod (applies cluster-wide).

    Flink's taskmanager.numberOfTaskSlots is a cluster-wide setting — all TM
    pods must run with the same slot count.  This endpoint patches the
    FlinkDeployment flinkConfiguration so the new slot count applies to ALL
    TMs (including the named pod).  It is equivalent to POST .../slots with
    an informative response indicating the pod that triggered the change.

    Range: 1–16.
    """
    n = max(1, min(body.slots, 16))
    try:
        fd = await _get_fd()
        await _guard_capacity(fd, _fd_replicas(fd), n, f"Setting {n} slots per Task Manager")
        await _patch_fd({
            "spec": {
                "flinkConfiguration": {
                    "taskmanager.numberOfTaskSlots": str(n)
                }
            }
        })
        log.info(
            "Updated CDC Flink slots/TM → %d via pod-level request for %s (source=%d)",
            n, body.pod_name, source_id,
        )
    except HTTPException:
        raise
    except Exception as e:
        log.error("TM pod-slots update failed: %s", e)
        raise HTTPException(500, f"Failed to update Task Manager slots: {e}")

    return {
        "ok":        True,
        "pod_name":  body.pod_name,
        "slots":     n,
        "scope":     "cluster-wide",
        "note": (
            f"taskmanager.numberOfTaskSlots set to {n} for all TMs "
            f"(Flink requires the same slot count on every Task Manager). "
            "Flink Operator is restarting TM pods — running jobs resume from last checkpoint."
        ),
    }


# ─── POST /api/cdc/sources/{id}/taskmanagers/pod-memory ──────────────────────

class PodMemoryIn(BaseModel):
    pod_name:  str
    memory_mb: int

@sources_router.post("/{source_id}/taskmanagers/pod-memory")
async def set_pod_memory(source_id: int, body: PodMemoryIn):
    """
    Set the memory for a specific Task Manager pod (applies cluster-wide).

    Like slot count, TM memory is configured cluster-wide via
    FlinkDeployment.spec.taskManager.resource.memory.  This endpoint patches
    that field so the named pod's memory request is honoured on the next TM
    restart, and all TMs get the same limit.

    Range: 512 MB – 65 536 MB (64 GB).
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
        log.info(
            "Updated CDC Flink TM memory → %s via pod-level request for %s (source=%d)",
            mem_str, body.pod_name, source_id,
        )
    except Exception as e:
        log.error("TM pod-memory update failed: %s", e)
        raise HTTPException(500, f"Failed to update Task Manager memory: {e}")

    return {
        "ok":        True,
        "pod_name":  body.pod_name,
        "memory":    mem_str,
        "memory_mb": mb,
        "scope":     "cluster-wide",
        "note": (
            f"TM memory set to {mem_str} for all TMs "
            f"(Flink requires the same memory limit on every Task Manager). "
            "Flink Operator recreating TM pods — running jobs resume from last checkpoint."
        ),
    }


# ─── GET /api/cdc/flink/logs/tm  &  GET /api/cdc/flink/logs/jm ──────────────
#
# Live log stream from the Flink Task Manager / Job Manager fetched directly
# from the Flink REST API (/taskmanagers/{id}/logs/{name}).
#
# Lines are filtered server-side to only return meaningful content:
# errors, exceptions, Doris commits/stream-load, snapshot split completions,
# CDC stream start, and job lifecycle events.
# High-frequency noise (Name collision, heartbeat, Netty, GC) is stripped.
#
# Query params:
#   lines    — max lines to return (default 200, max 2000)
#   job_name — optional substring filter: only lines containing this string
# ─────────────────────────────────────────────────────────────────────────────

_TM_LOG_KEEP_PATTERNS = [
    "ERROR", "Exception", "Caused by", "WARN",
    "DorisCommitter", "DorisStreamLoad", "stream load",
    "SplitFetcher", "SourceReaderBase", "IncrementalSourceReader",
    "MongoDBStreamFetchTask", "MongoUtils",
    "cdc-capture", "snapshot", "commit txn", "load result",
    "Successfully submitted", "Job status",
    "Finished reading", "Adding split", "stream-split",
]
_TM_LOG_SKIP_PATTERNS = [
    "Name collision", "pendingCommittables",
    "Received heartbeat", "heartbeat timeout",
    "NioEventLoop", "netty", "io.netty",
    "GCMetrics", "GarbageCollector",
    "MetricGroup", "metrics.MetricGroup",
]


def _filter_tm_log(raw_text: str, job_name: str = "") -> list[dict]:
    """
    Parse raw Flink log text and return only meaningful lines as dicts.
    Each dict has: ts, level, logger (short), message, raw.
    """
    results = []
    for line in raw_text.splitlines():
        if not line.strip():
            continue
        # Skip noise
        if any(p in line for p in _TM_LOG_SKIP_PATTERNS):
            continue
        # Must match at least one interesting pattern
        if not any(p in line for p in _TM_LOG_KEEP_PATTERNS):
            continue
        # Optional job name filter
        if job_name and job_name not in line:
            continue

        # Only process lines that start with a Flink timestamp (YYYY-MM-DD)
        if len(line) < 24 or not line[:4].isdigit() or line[4] != '-':
            continue

        # Parse: "2026-12-18 20:04:59,213 INFO  org.apache.doris... [] - message"
        ts, level, logger_short, message = "", "INFO", "", line
        try:
            # timestamp: first 23 chars  "2026-12-18 20:04:59,213"
            ts   = line[:23]
            rest = line[24:].lstrip()
            parts = rest.split(None, 2)
            if len(parts) >= 3:
                level        = parts[0]
                logger_full  = parts[1]
                # Short logger: last two segments
                segs         = logger_full.rstrip(".").split(".")
                logger_short = ".".join(segs[-2:]) if len(segs) >= 2 else logger_full
                # Strip "[] - " prefix from message
                msg          = parts[2]
                if msg.startswith("[]"):
                    msg = msg[2:].lstrip(" -")
                message = msg
        except Exception:
            pass

        results.append({
            "ts":      ts,
            "level":   level,
            "logger":  logger_short,
            "message": message.rstrip(),
            "raw":     line,
        })
    return results


@router.get("/api/cdc/flink/logs/tm")
async def flink_tm_logs(lines: int = 200, job_name: str = ""):
    """
    Fetch the last N meaningful lines from the Flink Task Manager log.

    Lines are filtered to errors, warnings, Doris commits, snapshot splits,
    CDC stream events and job lifecycle — noise is stripped server-side.
    Optional ?job_name= further restricts to lines mentioning that job.
    """
    lines = max(10, min(lines, 2000))
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            # Discover TM id and log file name
            tms_r = await client.get(f"{FLINK_REST}/taskmanagers")
            tms_r.raise_for_status()
            tms = tms_r.json().get("taskmanagers", [])
            if not tms:
                raise HTTPException(503, "No Task Managers found in the Flink cluster")

            # Collect filtered lines from each TM (usually 1 in this cluster)
            all_entries: list[dict] = []
            for tm in tms:
                tm_id = tm["id"]
                logs_r = await client.get(f"{FLINK_REST}/taskmanagers/{tm_id}/logs")
                logs_r.raise_for_status()
                log_files = logs_r.json().get("logs", [])
                if not log_files:
                    continue
                # Take the largest (most active) log file
                log_file = sorted(log_files, key=lambda x: x.get("size", 0), reverse=True)[0]
                log_name = log_file["name"]
                log_size = log_file.get("size", 0)

                # Fetch last ~500 KB to cover both recent activity and older snapshot events
                fetch_bytes = min(log_size, 500 * 1024)
                start_byte  = log_size - fetch_bytes
                chunk_r = await client.get(
                    f"{FLINK_REST}/taskmanagers/{tm_id}/logs/{log_name}",
                    headers={"Range": f"bytes={start_byte}-"},
                )
                raw = chunk_r.text
                entries = _filter_tm_log(raw, job_name=job_name)
                # Tag with TM id (last 20 chars)
                for e in entries:
                    e["tm_id"] = tm_id[-20:]
                all_entries.extend(entries)

            # Sort by timestamp descending (newest first), cap at requested lines
            all_entries.sort(key=lambda x: x["ts"], reverse=True)
            all_entries = all_entries[:lines]

            return {
                "ok":    True,
                "count": len(all_entries),
                "logs":  all_entries,
            }
    except HTTPException:
        raise
    except Exception as e:
        log.error("flink_tm_logs error: %s", e)
        raise HTTPException(503, f"Could not fetch Flink TM logs: {e}")


@router.get("/api/cdc/flink/logs/jm")
async def flink_jm_logs(lines: int = 200, job_name: str = ""):
    """
    Fetch the last N meaningful lines from the Flink Job Manager log.

    Same filtering as /flink/logs/tm but from the JM log file.
    """
    lines = max(10, min(lines, 2000))
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            logs_r = await client.get(f"{FLINK_REST}/jobmanager/logs")
            logs_r.raise_for_status()
            log_files = logs_r.json().get("logs", [])
            if not log_files:
                raise HTTPException(503, "No Job Manager log files found")

            log_file  = sorted(log_files, key=lambda x: x.get("size", 0), reverse=True)[0]
            log_name  = log_file["name"]
            log_size  = log_file.get("size", 0)

            fetch_bytes = min(log_size, 200 * 1024)
            start_byte  = log_size - fetch_bytes
            chunk_r = await client.get(
                f"{FLINK_REST}/jobmanager/logs/{log_name}",
                headers={"Range": f"bytes={start_byte}-"},
            )
            raw = chunk_r.text
            entries = _filter_tm_log(raw, job_name=job_name)
            entries.sort(key=lambda x: x["ts"], reverse=True)
            entries = entries[:lines]

            return {
                "ok":    True,
                "count": len(entries),
                "logs":  entries,
            }
    except HTTPException:
        raise
    except Exception as e:
        log.error("flink_jm_logs error: %s", e)
        raise HTTPException(503, f"Could not fetch Flink JM logs: {e}")
