"""
SQLMesh subprocess runner.
Writes model .sql files to /app/models/ and runs sqlmesh CLI commands.
The /app/models directory is the sqlmesh project (mounted PVC from sqlmesh pod).
"""
from __future__ import annotations

import asyncio
import logging
import os
import re
import textwrap
from datetime import datetime
from pathlib import Path

log = logging.getLogger(__name__)

SQLMESH_PROJECT_DIR = Path(os.getenv("SQLMESH_PROJECT_DIR", "/app/models"))
SQLMESH_CONFIG = os.getenv("SQLMESH_CONFIG", "/app/config/config.yaml")
SQLMESH_BIN = os.getenv("SQLMESH_BIN", "sqlmesh")


# ─────────────────────────────────────────────────────────────
# File helpers
# ─────────────────────────────────────────────────────────────

def model_file_path(model_name: str) -> Path:
    """Return the .sql file path for a model."""
    safe_name = re.sub(r"[^a-zA-Z0-9_]", "_", model_name)
    return SQLMESH_PROJECT_DIR / "models" / f"{safe_name}.sql"


def write_model_file(model_name: str, sql_content: str) -> Path:
    """Write model SQL to disk. Creates directory if needed."""
    path = model_file_path(model_name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(sql_content, encoding="utf-8")
    log.info("Wrote model file: %s (%d bytes)", path, len(sql_content))
    return path


def read_model_file(model_name: str) -> str:
    """Read model SQL from disk."""
    path = model_file_path(model_name)
    if path.exists():
        return path.read_text(encoding="utf-8")
    return ""


def delete_model_file(model_name: str) -> None:
    """Delete model SQL file from disk."""
    path = model_file_path(model_name)
    if path.exists():
        path.unlink()
        log.info("Deleted model file: %s", path)


def build_model_sql(
    model_name: str,
    target_table: str,
    kind: str,
    cron: str,
    grain: str,
    table_type: str,
    time_col: str,
    unique_key: str,
    sql_body: str,
    audits: list[str] | None = None,
) -> str:
    """
    Build a complete SQLMesh model SQL file content.
    Handles all model kinds: INCREMENTAL_BY_TIME_RANGE, INCREMENTAL_BY_UNIQUE_KEY,
    FULL, VIEW, EMBEDDED.

    The MODEL(...) block is built by collecting non-empty property lines
    (each ending with a comma), then joining and replacing the final comma
    with the closing `);`.
    """
    # Build property lines (comma-separated, no trailing comma on last)
    prop_lines: list[str] = []

    # name is always first
    prop_lines.append(f"  name ODS_CACHING.{target_table}")

    # kind
    if kind == "INCREMENTAL_BY_TIME_RANGE" and time_col:
        prop_lines.append(f"  kind INCREMENTAL_BY_TIME_RANGE (\n    time_column {time_col}\n  )")
    elif kind == "INCREMENTAL_BY_UNIQUE_KEY" and unique_key:
        keys = ", ".join(k.strip() for k in unique_key.split(","))
        prop_lines.append(f"  kind INCREMENTAL_BY_UNIQUE_KEY (\n    unique_key ({keys})\n  )")
    elif kind in ("FULL", "VIEW", "EMBEDDED"):
        prop_lines.append(f"  kind {kind}")
    else:
        prop_lines.append(f"  kind {kind}")

    # cron
    if cron:
        prop_lines.append(f"  cron '{cron}'")

    # grain
    if grain:
        grain_keys = ", ".join(k.strip() for k in grain.split(","))
        prop_lines.append(f"  grain ({grain_keys})")

    # table_type as a custom property
    if table_type:
        prop_lines.append(f"  stardata.table_type '{table_type}'")

    # Join with commas between lines, close the block
    inner = ",\n".join(prop_lines)
    model_block = f"MODEL (\n{inner}\n);"

    # Audit blocks
    audit_section = ""
    if audits:
        audit_section = "\n" + "\n".join(audits)

    return f"{model_block}\n\n{textwrap.dedent(sql_body).strip()}\n{audit_section}\n"


# ─────────────────────────────────────────────────────────────
# SQLMesh CLI runner
# ─────────────────────────────────────────────────────────────

async def _run_cmd(args: list[str], timeout: int = 300) -> tuple[int, str, str]:
    """Run a sqlmesh command, return (returncode, stdout, stderr)."""
    cmd = [SQLMESH_BIN, "--config", str(SQLMESH_CONFIG)] + args
    log.info("Running: %s", " ".join(cmd))
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(SQLMESH_PROJECT_DIR),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            proc.communicate(), timeout=timeout
        )
        rc = proc.returncode or 0
        stdout = stdout_bytes.decode("utf-8", errors="replace")
        stderr = stderr_bytes.decode("utf-8", errors="replace")
        log.debug("sqlmesh rc=%d stdout=%.500s stderr=%.300s", rc, stdout, stderr)
        return rc, stdout, stderr
    except asyncio.TimeoutError:
        log.error("sqlmesh command timed out after %ds", timeout)
        return 1, "", "Command timed out"
    except Exception as exc:
        log.error("sqlmesh command error: %s", exc)
        return 1, "", str(exc)


def _parse_plan_output(stdout: str) -> dict:
    """Parse sqlmesh plan output into structured diff."""
    lines = stdout.splitlines()
    added: list[str] = []
    modified: list[str] = []
    backfill: list[str] = []
    summary = ""

    for line in lines:
        line_stripped = line.strip()
        if "New model" in line or "+ " in line:
            added.append(line_stripped)
        elif "Modified" in line or "~ " in line:
            modified.append(line_stripped)
        elif "Backfill" in line or "intervals" in line.lower():
            backfill.append(line_stripped)
        elif "Summary" in line.lower() or "complete" in line.lower():
            summary = line_stripped

    return {
        "added": added,
        "modified": modified,
        "backfill_intervals": backfill,
        "summary": summary or "Plan completed",
        "raw_output": stdout[:5000],
    }


def _parse_audit_output(stdout: str) -> list[dict]:
    """Parse sqlmesh audit output into structured results."""
    results: list[dict] = []
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        ok = "PASS" in line.upper() or "✓" in line or "passed" in line.lower()
        fail = "FAIL" in line.upper() or "✗" in line or "failed" in line.lower()
        if ok or fail:
            # Try to extract failing row count
            match = re.search(r"(\d+)\s+row", line)
            failing_rows = int(match.group(1)) if match and fail else 0
            results.append({
                "audit_name": line[:80],
                "result_status": "PASS" if ok else "FAIL",
                "failing_rows": failing_rows,
                "detail": line,
                "ran_at": datetime.utcnow().isoformat(),
            })
    return results


# ─────────────────────────────────────────────────────────────
# Public API
# ─────────────────────────────────────────────────────────────

async def run_plan(env: str = "dev", model_name: str | None = None) -> dict:
    """
    Run sqlmesh plan in the given environment.
    If model_name given, plans only that model.
    Returns structured plan diff.
    """
    args = ["plan", env, "--no-prompts", "--auto-apply=false"]
    if model_name:
        args += ["--select-model", f"ODS_CACHING.{model_name}"]
    rc, stdout, stderr = await _run_cmd(args, timeout=180)
    diff = _parse_plan_output(stdout)
    diff["success"] = rc == 0
    diff["stderr"] = stderr[:2000] if stderr else ""
    return diff


async def run_apply(env: str = "dev", model_name: str | None = None) -> dict:
    """
    Run sqlmesh plan --auto-apply in the given environment.
    Returns structured result.
    """
    args = ["plan", env, "--no-prompts", "--auto-apply"]
    if model_name:
        args += ["--select-model", f"ODS_CACHING.{model_name}"]
    rc, stdout, stderr = await _run_cmd(args, timeout=600)
    return {
        "success": rc == 0,
        "summary": "Apply completed successfully" if rc == 0 else "Apply failed",
        "raw_output": stdout[:5000],
        "stderr": stderr[:2000],
    }


async def run_now(model_name: str, env: str = "prod") -> dict:
    """Run sqlmesh run for a single model (current interval)."""
    args = ["run", "--select-model", f"ODS_CACHING.{model_name}"]
    rc, stdout, stderr = await _run_cmd(args, timeout=600)
    return {
        "success": rc == 0,
        "summary": f"Run completed for ODS_CACHING.{model_name}",
        "raw_output": stdout[:5000],
        "stderr": stderr[:2000],
    }


async def run_backfill(
    model_name: str,
    start: str,
    end: str,
    env: str = "prod",
) -> dict:
    """Run sqlmesh backfill for a date range."""
    args = [
        "plan", env, "--no-prompts", "--auto-apply",
        "--select-model", f"ODS_CACHING.{model_name}",
        "--start", start,
        "--end", end,
        "--restate-model", f"ODS_CACHING.{model_name}",
    ]
    rc, stdout, stderr = await _run_cmd(args, timeout=1800)
    return {
        "success": rc == 0,
        "summary": f"Backfill {start} → {end} {'completed' if rc == 0 else 'failed'}",
        "raw_output": stdout[:5000],
        "stderr": stderr[:2000],
    }


async def run_audit(model_name: str) -> list[dict]:
    """Run sqlmesh audit for a specific model."""
    args = ["audit", "--model", f"ODS_CACHING.{model_name}"]
    rc, stdout, stderr = await _run_cmd(args, timeout=120)
    results = _parse_audit_output(stdout)
    if not results:
        # No parseable output — return a summary
        results = [{
            "audit_name": "audit_run",
            "result_status": "PASS" if rc == 0 else "FAIL",
            "failing_rows": 0,
            "detail": stdout[:500] or stderr[:500] or "No output",
            "ran_at": datetime.utcnow().isoformat(),
        }]
    return results
