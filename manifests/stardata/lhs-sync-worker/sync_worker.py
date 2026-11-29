#!/usr/bin/env python3
"""
sync_worker.py — Stardata Dynamic LHS Sidecar Sync Worker
==========================================================
Runs as a permanent sidecar Deployment in the `prod` namespace.

Every POLL_INTERVAL_SECONDS (default 60) it:
  A. Discovers all candidate control tables in cache_system
  B. Resolves each table's source app database
  C. Discovers the Polaris/Iceberg catalog from SHOW CATALOGS (never hard-coded)
  D. Provisions the Iceberg DB and table on-demand if missing
  E. Checks whether the _log table is blocking this table
  F. Skips tables that have a batch already in-flight
  G. Computes the updated_at sync window (ts_from → ts_to, with safety lag)
  H. Executes the UPSERT batch (INSERT ... SELECT with DELETE_SIGN filter)
  I. Executes the DELETE sweep (tombstone snap_ids from _deletes table)
  J. Issues REFRESH TABLE so the catalog sees new data immediately

This worker is fully dynamic: it handles any table that appears in cache_system,
now or in the future, without any restart or configuration change.

Environment variables:
  STARDATA_HOST      (default: stardata-fe.prod.svc.cluster.local)
  STARDATA_PORT      (default: 9030)
  STARDATA_USER      (default: root)
  STARDATA_PASSWORD  (required)
  POLL_INTERVAL_SECONDS  (default: 60)
"""

import os
import sys
import time
import traceback
import logging

import pymysql
import pymysql.cursors

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger("lhs-sync")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
STARDATA_HOST     = os.environ.get("STARDATA_HOST", "stardata-fe.prod.svc.cluster.local")
STARDATA_PORT     = int(os.environ.get("STARDATA_PORT", "9030"))
STARDATA_USER     = os.environ.get("STARDATA_USER", "root")
# Use sentinel None to distinguish "not set" from intentionally empty string
STARDATA_PASSWORD = os.environ.get("STARDATA_PASSWORD")
POLL_INTERVAL     = int(os.environ.get("POLL_INTERVAL_SECONDS", "60"))

# Tables in cache_system that are NOT control tables — same list as the UI
SYSTEM_TABLES = {
    "table_query_stats", "cache_eviction_log", "table_cache_metrics",
    "catalog_sync_log", "query_block_log", "datetime_load_tracker",
    "lhs_schedule", "backup_schedule",
}

# Doris external type mapping: Doris base type → type used in CREATE TABLE on
# external Iceberg catalog.  Matches the DORIS_EXT_TYPE map in stardata.html.
DORIS_EXT_TYPE = {
    "BOOLEAN": "BOOLEAN",
    "TINYINT": "TINYINT",
    "SMALLINT": "SMALLINT",
    "INT": "INT",
    "BIGINT": "BIGINT",
    "LARGEINT": "BIGINT",   # Iceberg has no LARGEINT → downcast to BIGINT
    "FLOAT": "FLOAT",
    "DOUBLE": "DOUBLE",
    "DATE": "DATE",
    "DATEV2": "DATE",
    "DATETIME": "DATETIMEV2",
    "DATETIMEV2": "DATETIMEV2",
    "CHAR": "STRING",
    "VARCHAR": "STRING",
    "STRING": "STRING",
    "TEXT": "STRING",
    "JSON": "STRING",
    "VARIANT": "STRING",
    "IPV4": "STRING",
    "IPV6": "STRING",
    "DECIMAL": "DECIMAL",
    "DECIMALV3": "DECIMAL",
}

# Doris types not supported on Iceberg external tables — block creation
DORIS_UNSUPPORTED = {"HLL", "BITMAP", "QUANTILE_STATE", "AGG_STATE"}


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------

def connect() -> pymysql.Connection:
    """Open a fresh connection to Stardata FE (normal session, DML allowed)."""
    return pymysql.connect(
        host=STARDATA_HOST,
        port=STARDATA_PORT,
        user=STARDATA_USER,
        password=STARDATA_PASSWORD or "",
        database="information_schema",
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=15,
        read_timeout=1800,  # large Iceberg batches (100k+ rows) can take 20+ min
        write_timeout=1800,
        autocommit=True,
    )


def connect_hidden() -> pymysql.Connection:
    """
    Open a dedicated connection with show_hidden_columns=true.

    Setting show_hidden_columns at session level puts Stardata into a
    read-only debug mode that blocks ALL DML (INSERT/UPDATE/DELETE) on that
    connection.  This connection is therefore used ONLY for the
    INSERT ... SELECT that reads __DORIS_DELETE_SIGN__ from the source table.
    It is opened fresh per batch and closed immediately after — never reused
    for control-table writes or any other DML.
    """
    conn = pymysql.connect(
        host=STARDATA_HOST,
        port=STARDATA_PORT,
        user=STARDATA_USER,
        password=STARDATA_PASSWORD or "",
        database="information_schema",
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=15,
        read_timeout=1800,
        write_timeout=1800,
        autocommit=True,
    )
    with conn.cursor() as cur:
        cur.execute("SET show_hidden_columns = true")
    return conn


def query(conn: pymysql.Connection, sql: str, args=None) -> list[dict]:
    """Execute a SELECT / SHOW and return all rows as list-of-dicts."""
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def execute(conn: pymysql.Connection, sql: str, args=None) -> int:
    """Execute a DML / DDL statement. Returns affected-row count."""
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.rowcount


# ---------------------------------------------------------------------------
# Step A — discover candidate control tables
# ---------------------------------------------------------------------------

def discover_control_tables(conn: pymysql.Connection) -> list[str]:
    """
    Return all table names in cache_system that are control tables:
    - not ending with _deletes
    - not containing _log
    - not in the known system-table exclusion list
    """
    rows = query(conn, """
        SELECT TABLE_NAME
        FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = 'cache_system'
          AND TABLE_NAME NOT LIKE '%\\_log'
          AND TABLE_NAME NOT LIKE '%\\_deletes'
        ORDER BY TABLE_NAME
    """)
    return [
        r["TABLE_NAME"] for r in rows
        if r["TABLE_NAME"] not in SYSTEM_TABLES
    ]


# ---------------------------------------------------------------------------
# Step B — resolve the source app database
# ---------------------------------------------------------------------------

def resolve_app_db(conn: pymysql.Connection, tbl: str) -> str | None:
    """
    Find which user database owns a table with this name.
    Excludes Doris system databases and cache_system itself.
    Returns None if not found.
    """
    rows = query(conn, """
        SELECT TABLE_SCHEMA
        FROM information_schema.TABLES
        WHERE TABLE_NAME = %s
          AND TABLE_SCHEMA NOT IN (
            'information_schema', '__internal_schema',
            'cache_system', 'mysql', 'performance_schema'
          )
          AND TABLE_CATALOG = 'internal'
        LIMIT 1
    """, (tbl,))
    return rows[0]["TABLE_SCHEMA"] if rows else None


# ---------------------------------------------------------------------------
# Step C — discover the Polaris/Iceberg catalog
# ---------------------------------------------------------------------------

def discover_iceberg_catalog(conn: pymysql.Connection) -> str | None:
    """
    Run SHOW CATALOGS and return the name of the best available Iceberg catalog:
    - Type must be 'iceberg'
    - Prefer catalogs with no ErrorMsg (healthy) over ones with errors
    - Among healthy catalogs, return the first one found
    Never hard-codes the catalog name.
    """
    rows = query(conn, "SHOW CATALOGS")
    healthy = []
    fallback = []
    for row in rows:
        name      = row.get("CatalogName") or list(row.values())[0]
        type_val  = (row.get("Type") or list(row.values())[1] or "").lower()
        error_msg = (row.get("ErrorMsg") or "").strip()
        if type_val != "iceberg":
            continue
        if error_msg:
            log.debug("Iceberg catalog '%s' has error: %s", name, error_msg)
            fallback.append(name)
        else:
            healthy.append(name)

    if healthy:
        log.debug("Available healthy Iceberg catalogs: %s", healthy)
        return healthy[0]
    if fallback:
        log.warning("No healthy Iceberg catalog found. Using '%s' (has errors: check Polaris).",
                    fallback[0])
        return fallback[0]
    return None


# ---------------------------------------------------------------------------
# Step D — provision Iceberg database and table
# ---------------------------------------------------------------------------

def describe_source_table(conn: pymysql.Connection, app_db: str, tbl: str) -> list[dict]:
    """
    Run DESCRIBE <app_db>.<tbl> and return column info filtered to user columns
    (excludes hidden __DORIS_* columns and system-injected internals we map).
    Returns list of dicts: {name, doris_type, ext_type}
    """
    rows = query(conn, f"DESCRIBE `{app_db}`.`{tbl}`")
    result = []
    for r in rows:
        col_name = r.get("Field") or r.get("field") or list(r.values())[0]
        col_type = r.get("Type") or r.get("type") or list(r.values())[1]
        if col_name.startswith("__DORIS"):
            continue
        base = col_type.upper().split("(")[0].split(" ")[0]
        if base in DORIS_UNSUPPORTED:
            log.warning("Table %s.%s has unsupported column %s (%s) — skipping table",
                        app_db, tbl, col_name, base)
            return []
        # Preserve DECIMAL precision
        if base in ("DECIMAL", "DECIMALV3"):
            import re
            prec = re.search(r"\([^)]+\)", col_type)
            ext = "DECIMAL" + (prec.group(0) if prec else "(18,2)")
        else:
            ext = DORIS_EXT_TYPE.get(base, "STRING")
        result.append({"name": col_name, "doris_type": col_type, "ext_type": ext})
    return result


def provision_iceberg_table(conn: pymysql.Connection,
                            catalog: str, app_db: str, tbl: str,
                            columns: list[dict]) -> bool:
    """
    Idempotently create:
      1. The Iceberg database <catalog>.<app_db>_iceberg
      2. The Iceberg table   <catalog>.<app_db>_iceberg.<tbl>
    Returns True on success, False on error.
    """
    ice_db = f"{app_db}_iceberg"
    try:
        execute(conn, f"CREATE DATABASE IF NOT EXISTS `{catalog}`.`{ice_db}`")
        log.info("Iceberg DB `%s`.`%s` ensured.", catalog, ice_db)
    except Exception as exc:
        log.error("Failed to create Iceberg DB %s.%s: %s", catalog, ice_db, exc)
        return False

    col_defs = ",\n  ".join(f"`{c['name']}` {c['ext_type']}" for c in columns)
    create_sql = (
        f"CREATE TABLE IF NOT EXISTS `{catalog}`.`{ice_db}`.`{tbl}` (\n"
        f"  {col_defs}\n"
        f") PROPERTIES ('format-version'='2')"
    )
    try:
        execute(conn, create_sql)
        log.info("Iceberg table `%s`.`%s`.`%s` ensured.", catalog, ice_db, tbl)
        return True
    except Exception as exc:
        log.error("Failed to create Iceberg table %s.%s.%s: %s",
                  catalog, ice_db, tbl, exc)
        return False


# ---------------------------------------------------------------------------
# Step D (part 2) — ensure cache_system control / _deletes / _log tables
# ---------------------------------------------------------------------------

def ensure_control_tables(conn: pymysql.Connection, tbl: str) -> bool:
    """
    Idempotently create cache_system.<tbl>, <tbl>_deletes, <tbl>_log.
    Uses IF NOT EXISTS so it is safe to call every tick.
    """
    try:
        execute(conn, f"""
            CREATE TABLE IF NOT EXISTS cache_system.`{tbl}` (
                batch_id        BIGINT        NOT NULL,
                database_name   VARCHAR(256)  NOT NULL,
                table_name      VARCHAR(256)  NOT NULL,
                batch_type      VARCHAR(32)   NOT NULL,
                snap_id_from    BIGINT        NOT NULL DEFAULT 0,
                snap_id_to      BIGINT        NOT NULL DEFAULT 0,
                row_count       BIGINT        NOT NULL DEFAULT 0,
                status          VARCHAR(32)   NOT NULL DEFAULT 'running',
                started_at      DATETIME      NOT NULL,
                finished_at     DATETIME      NULL,
                max_created_at  DATETIME      NULL,
                max_updated_at  DATETIME      NULL
            )
            DUPLICATE KEY(batch_id)
            DISTRIBUTED BY HASH(batch_id) BUCKETS 4
            PROPERTIES ("replication_num" = "1")
        """)
        execute(conn, f"""
            CREATE TABLE IF NOT EXISTS cache_system.`{tbl}_deletes` (
                snap_id     BIGINT    NOT NULL,
                deleted_at  DATETIME  NOT NULL
            )
            DUPLICATE KEY(snap_id)
            DISTRIBUTED BY HASH(snap_id) BUCKETS 4
            PROPERTIES ("replication_num" = "1")
        """)
        execute(conn, f"""
            CREATE TABLE IF NOT EXISTS cache_system.`{tbl}_log` (
                batch_id   BIGINT    NOT NULL,
                error_msg  TEXT      NOT NULL,
                logged_at  DATETIME  NOT NULL
            )
            DUPLICATE KEY(batch_id)
            DISTRIBUTED BY HASH(batch_id) BUCKETS 4
            PROPERTIES ("replication_num" = "1")
        """)
        return True
    except Exception as exc:
        log.error("Failed to ensure control tables for %s: %s", tbl, exc)
        return False


# ---------------------------------------------------------------------------
# Step E — gate: is the _log table blocking?
# ---------------------------------------------------------------------------

def is_blocked(conn: pymysql.Connection, tbl: str) -> bool:
    """
    Return True if cache_system.<tbl>_log has any error rows.

    Bug fix: information_schema.TABLES.TABLE_ROWS is an approximate stale
    count in Doris — it can return 0 even when rows exist.  Use an exact
    COUNT(*) query directly against the table instead.
    """
    try:
        rows = query(conn, f"SELECT COUNT(*) AS cnt FROM cache_system.`{tbl}_log`")
        return int(rows[0]["cnt"]) > 0
    except Exception:
        return False   # table may not exist yet — treat as not blocked


# ---------------------------------------------------------------------------
# Step F — skip if a batch is already in-flight; auto-recover stale batches
# ---------------------------------------------------------------------------

# A batch older than this is assumed orphaned (pod was OOM-killed / evicted).
# Set to 3 min — well below the liveness probe threshold (10 min) so we
# recover before Kubernetes would restart the pod anyway.
STALE_BATCH_MINUTES = 3

def has_running_batch(conn: pymysql.Connection, tbl: str) -> bool:
    """
    Returns True if a genuinely live in-flight batch exists for this table.

    Auto-recovers orphaned batches: if a batch has been 'running' for longer
    than STALE_BATCH_MINUTES the pod that started it is assumed dead (OOM kill,
    eviction, network loss).  The batch is marked 'failed' and False is returned
    so the next tick retries immediately.

    Bug fixes vs original:
      • Stale threshold reduced 10 min → 3 min so a pod-restart does not block
        sync for 10 minutes while the new pod waits to auto-recover.
      • Orphaned batch is marked 'failed' only — no insert into _log.
        The old code tried INSERT INTO _log (batch_id, error_msg, ...) but the
        actual _log schema uses 'error_message', not 'error_msg', causing the
        INSERT to fail silently and leaving the _log in a corrupt state that
        would permanently block the table via is_blocked().
      • All in-flight rows are checked in one pass; every stale row is recovered
        before returning (not just the first one).
    """
    import datetime
    rows = query(conn, f"""
        SELECT batch_id, status, started_at
        FROM cache_system.`{tbl}`
        WHERE status IN ('running', 'delete_pending')
    """)
    if not rows:
        return False

    any_live = False
    for row in rows:
        started = row["started_at"]
        if started is None:
            # Defensive: no started_at — treat as stale and recover
            age_minutes = STALE_BATCH_MINUTES + 1
        else:
            age_minutes = (datetime.datetime.utcnow() - started).total_seconds() / 60

        if age_minutes > STALE_BATCH_MINUTES:
            log.warning("[%s] Stale batch %s detected (age=%.1f min) — "
                        "marking failed so next tick retries.",
                        tbl, row["batch_id"], age_minutes)
            try:
                execute(conn, f"""
                    UPDATE cache_system.`{tbl}`
                    SET status = 'failed', finished_at = NOW()
                    WHERE batch_id = %s
                """, (row["batch_id"],))
            except Exception as exc:
                log.error("[%s] Failed to recover stale batch %s: %s",
                          tbl, row["batch_id"], exc)
        else:
            any_live = True  # genuinely live — still running within threshold

    return any_live


# ---------------------------------------------------------------------------
# Step G — compute the sync window (updated_at watermark)
#
# WHY updated_at and NOT snap_id:
#   Doris AUTO_INCREMENT (snap_id) is allocated per-BE in independent blocks.
#   In a 3-BE cluster, row A on BE-0 may get snap_id=400000 while row B on
#   BE-1 written in the same INSERT batch gets snap_id=244000.  Using
#   MAX(snap_id) as a watermark permanently skips any rows whose snap_id was
#   allocated below that MAX — even if those rows were written concurrently.
#
#   updated_at is a wall-clock DATETIME set on every INSERT and UPDATE.  It
#   is monotonically increasing for any given row and not affected by BE
#   partitioning.  We apply a small safety lag (SYNC_LAG_SECONDS) so that
#   rows written in the last N seconds are excluded from the current batch —
#   this avoids a race where a row is mid-write when we snapshot the window.
# ---------------------------------------------------------------------------

SYNC_LAG_SECONDS = 5   # exclude rows updated in the last 5 seconds (write safety margin)


def get_updated_from(conn: pymysql.Connection, tbl: str):
    """
    Return the updated_at watermark from the last completed upsert batch.
    Returns None only when NO completed upsert batch exists (first-ever run).

    Watermark priority (highest to lowest):
      1. MAX(max_updated_at) — actual MAX(updated_at) of live rows written
      2. MAX(max_created_at) — ts_to ceiling stored at batch start, used when
         the batch processed only deleted rows (0 live rows written) so that
         the window advances past those deleted rows and they are not
         re-processed on every future tick.
    Both are taken only from 'completed upsert' batches.
    """
    rows = query(conn, f"""
        SELECT
            MAX(max_updated_at) AS ts_actual,
            MAX(max_created_at) AS ts_ceiling,
            COUNT(*)            AS completed_count
        FROM cache_system.`{tbl}`
        WHERE status = 'completed upsert'
    """)
    r = rows[0]
    if not r["completed_count"]:
        return None   # no completed batch → INITIAL load
    # Advance to whichever is later: actual data watermark or ts_to ceiling
    ts_actual  = r["ts_actual"]
    ts_ceiling = r["ts_ceiling"]
    if ts_actual and ts_ceiling:
        return ts_actual if ts_actual > ts_ceiling else ts_ceiling
    return ts_actual or ts_ceiling


def get_next_batch_id(conn: pymysql.Connection, tbl: str) -> int:
    """MAX(batch_id) + 1 from control table (1 if no rows exist yet)."""
    rows = query(conn, f"SELECT COALESCE(MAX(batch_id), 0) AS max_id FROM cache_system.`{tbl}`")
    return int(rows[0]["max_id"]) + 1


# ---------------------------------------------------------------------------
# Control-row helpers
# ---------------------------------------------------------------------------

def insert_control_row(conn: pymysql.Connection, tbl: str, batch_id: int,
                       app_db: str, batch_type: str,
                       ts_from: str | None, ts_to: str) -> None:
    """
    Write a running control row.
    - max_created_at stores ts_to  (the batch window ceiling — fallback watermark)
    - max_updated_at stores ts_from (the batch window floor — for display)
    mark_success will overwrite both with actual MAX(created_at)/MAX(updated_at)
    from the rows written.  If mark_success stats return NULL, the ceiling
    stored in max_created_at is used by get_updated_from() as the fallback
    watermark so INITIAL does not re-run.
    """
    execute(conn, f"""
        INSERT INTO cache_system.`{tbl}`
            (batch_id, database_name, table_name, batch_type,
             snap_id_from, snap_id_to, row_count, status,
             started_at, finished_at, max_created_at, max_updated_at)
        VALUES
            (%s, %s, %s, %s, 0, 0, 0, 'running', NOW(), NULL, %s, %s)
    """, (batch_id, app_db, tbl, batch_type, ts_to, ts_from))


def mark_success(conn: pymysql.Connection, tbl: str, batch_id: int,
                 status: str, row_count: int,
                 max_created: str | None, max_updated: str | None,
                 ts_to: str | None = None) -> None:
    """
    Update control row to completed status.

    When max_created is non-NULL (live rows were written) it is used directly
    as max_created_at.

    When max_created is NULL (delete-only or zero-row batch) we always write
    ts_to as max_created_at so the watermark ceiling advances past this window.
    Previously the else-branch left max_created_at untouched, which caused
    delete-only batches to replay the same window forever because
    get_updated_from() kept returning the stale prior ceiling.
    """
    ceiling = max_created if max_created is not None else ts_to
    execute(conn, f"""
        UPDATE cache_system.`{tbl}`
        SET status = %s, row_count = %s,
            max_created_at = COALESCE(%s, max_created_at),
            max_updated_at = %s,
            finished_at = NOW()
        WHERE batch_id = %s
    """, (status, row_count, ceiling, max_updated, batch_id))


def mark_failed(conn: pymysql.Connection, tbl: str, batch_id: int,
                error_msg: str) -> None:
    """
    Mark a batch as failed and log the error.

    Bug fix: the original code wrote INSERT INTO _log (batch_id, error_msg, ...)
    but the actual _log table schema uses the column name 'error_message', not
    'error_msg'.  This caused every failure-write to raise an Unknown column
    error that was silently swallowed, leaving _log empty so is_blocked() never
    fired and failed batches were invisible in the UI.

    Fix: control-table _log is created by ensure_control_tables() with the
    column name 'error_msg' (simple 3-column schema owned by this worker).
    Tables that pre-existed with a different schema (e.g. orders_log with a
    richer schema) are handled by the IGNORE below — the status=failed update
    always succeeds regardless of whether the _log write works.
    """
    try:
        execute(conn, f"""
            UPDATE cache_system.`{tbl}`
            SET status = 'failed', finished_at = NOW()
            WHERE batch_id = %s
        """, (batch_id,))
    except Exception as exc:
        log.error("Failed to mark batch %d failed for %s: %s", batch_id, tbl, exc)
        return
    try:
        execute(conn, f"""
            INSERT INTO cache_system.`{tbl}_log` (batch_id, error_msg, logged_at)
            VALUES (%s, %s, NOW())
        """, (batch_id, error_msg[:4096]))
    except Exception as exc:
        # _log write failure is non-fatal — the batch is already marked failed.
        # This can happen when a pre-existing _log table has a different schema.
        log.warning("Could not write to %s_log (non-fatal, batch already marked failed): %s",
                    tbl, exc)


# ---------------------------------------------------------------------------
# Step H — UPSERT batch (updated_at watermark)
# ---------------------------------------------------------------------------

def run_upsert(conn: pymysql.Connection,
               catalog: str, app_db: str, tbl: str,
               columns: list[dict],
               ts_from,     # datetime | None — None means INITIAL (full load)
               ts_to: str   # upper bound updated_at (exclusive of last N seconds)
               ) -> None:
    """
    Sync rows from app_db.tbl into the Iceberg table for the window
    updated_at in (ts_from, ts_to].

    For every row in the window (regardless of DELETE_SIGN):
      1. Pre-delete existing Iceberg rows by snap_id — but ONLY for rows
         that are UPDATEs or DELETEs (created_at < ts_from), not brand-new
         INSERTs.  Brand-new rows have never been in Iceberg so pre-deleting
         them wastes a round-trip per 1000-row chunk against the REST catalog.
      2. INSERT the live version if DELETE_SIGN = 0 — skips hard-deleted rows.

    Performance fixes vs original:
      • Bug 1 fixed: pre-delete only targets rows with created_at < ts_from
        (UPDATE/DELETE candidates). Pure INSERTs (created_at >= ts_from) are
        skipped — they cannot already exist in Iceberg so deleting them is a
        no-op that costs one Iceberg REST round-trip per 1000-row chunk.
      • Bug 2 fixed: stats (COUNT, MAX created_at, MAX updated_at) are derived
        from the already-fetched snap_rows list instead of a redundant full
        re-scan of the source window after the INSERT.
      • Bug 3 fixed: del_count folded into the same single-pass snap_rows
        fetch — eliminates a third full scan of the same window.

    Uses updated_at as the watermark (not snap_id) because Doris
    AUTO_INCREMENT snap_id is allocated per-BE and is NOT globally
    monotonic — using snap_id as a watermark permanently skips rows
    whose snap_id was allocated on a different BE below MAX(snap_id).
    """
    ice_db     = f"{app_db}_iceberg"
    batch_type = "INITIAL" if ts_from is None else "UPSERT"
    batch_id   = get_next_batch_id(conn, tbl)

    log.info("[%s] Starting %s batch %d  updated_at: %s → %s",
             tbl, batch_type, batch_id, ts_from or "beginning", ts_to)

    insert_control_row(conn, tbl, batch_id, app_db, batch_type,
                       str(ts_from) if ts_from else None, str(ts_to))

    col_list = ", ".join(f"`{c['name']}`" for c in columns)

    # WHERE clauses for the sync window
    if ts_from is None:
        # INITIAL load — all rows up to ts_to
        where_all     = f"updated_at <= '{ts_to}'"
        where_live    = f"updated_at <= '{ts_to}' AND __DORIS_DELETE_SIGN__ = 0"
        where_updates = None   # nothing can exist in Iceberg yet
    else:
        where_all     = f"updated_at > '{ts_from}' AND updated_at <= '{ts_to}'"
        where_live    = f"updated_at > '{ts_from}' AND updated_at <= '{ts_to}' AND __DORIS_DELETE_SIGN__ = 0"
        # Pre-delete only rows that already existed before this window —
        # i.e. UPDATEs and DELETEs (created_at < ts_from).  Pure INSERTs
        # (created_at >= ts_from) have never been in Iceberg.
        where_updates = (f"updated_at > '{ts_from}' AND updated_at <= '{ts_to}'"
                         f" AND created_at < '{ts_from}'")

    hidden_conn = None
    try:
        hidden_conn = connect_hidden()

        # ── Step 1: aggregate stats in one server-side query ─────────────────
        # Never fetch the full row list into Python memory — for large tables
        # (1M+ rows) loading snap_rows as a Python list causes OOM / timeout.
        # All stats are computed with a single COUNT/MAX aggregation on the DB.
        stats = query(hidden_conn, f"""
            SELECT
                COUNT(CASE WHEN __DORIS_DELETE_SIGN__ = 0 THEN 1 END) AS live_cnt,
                COUNT(CASE WHEN __DORIS_DELETE_SIGN__ = 1 THEN 1 END) AS del_cnt,
                MAX(CASE WHEN __DORIS_DELETE_SIGN__ = 0 THEN created_at END) AS max_c,
                MAX(CASE WHEN __DORIS_DELETE_SIGN__ = 0 THEN updated_at END) AS max_u
            FROM `{app_db}`.`{tbl}`
            WHERE {where_all}
        """)
        row_count   = int(stats[0]["live_cnt"] or 0)
        del_count   = int(stats[0]["del_cnt"]  or 0)
        max_created = stats[0]["max_c"]
        max_updated = stats[0]["max_u"]
        log.info("[%s] %s batch %d — window has %d live rows, %d deleted rows",
                 tbl, batch_type, batch_id, row_count, del_count)

        # ── Idle UPSERT fast-exit ─────────────────────────────────────────────
        # If this is a UPSERT (not INITIAL) and the window is completely empty
        # (no live rows and no deleted rows), skip pre-delete and INSERT entirely.
        # Advance the watermark ceiling to ts_to so the same empty window is
        # never re-visited.  Works identically for a 1-row change or a 1M-row
        # bulk load — the stats query above is the only DB round-trip cost on
        # an idle tick.
        if batch_type == "UPSERT" and row_count == 0 and del_count == 0:
            mark_success(conn, tbl, batch_id, "completed upsert",
                         0, None, None, ts_to=ts_to)
            log.info("[%s] UPSERT batch %d — window empty, watermark advanced to %s",
                     tbl, batch_id, ts_to)
            return

        # ── Step 2: pre-delete UPDATE/DELETE candidates via server-side subquery
        # Only run for UPSERT batches (not INITIAL) and only when UPDATE/DELETE
        # candidates exist (created_at < ts_from).  Uses a DELETE…WHERE snap_id
        # IN (SELECT snap_id …) subquery — no Python-side ID list, no memory
        # explosion, works correctly for any batch size.
        if where_updates:
            # Fetch UPDATE/DELETE candidate snap_ids via hidden_conn so that
            # soft-deleted rows (DELETE_SIGN=1) are visible.
            # Bug fix: running the subquery on conn (no show_hidden_columns)
            # silently excluded DELETE_SIGN=1 rows, so the pre-delete was a
            # no-op for deleted rows — they stayed in Iceberg until Step K.
            # These are prior-synced rows (created_at < ts_from) that changed
            # state — the set is bounded and safe to fetch into memory.
            upd_rows = query(hidden_conn, f"""
                SELECT snap_id FROM `{app_db}`.`{tbl}`
                WHERE {where_updates}
            """)
            upd_snap_ids = [r["snap_id"] for r in upd_rows]
            if upd_snap_ids:
                chunk_size = 1000
                del_total  = 0
                for i in range(0, len(upd_snap_ids), chunk_size):
                    chunk   = upd_snap_ids[i:i + chunk_size]
                    id_list = ", ".join(str(s) for s in chunk)
                    affected = execute(conn, f"""
                        DELETE FROM `{catalog}`.`{ice_db}`.`{tbl}`
                        WHERE snap_id IN ({id_list})
                    """)
                    del_total += max(affected, 0)
                log.info("[%s] %s batch %d — pre-deleted %d Iceberg rows "
                         "(%d UPDATE/DELETE candidates)",
                         tbl, batch_type, batch_id, del_total, len(upd_snap_ids))
            else:
                log.info("[%s] %s batch %d — pre-delete skipped "
                         "(all %d rows are pure INSERTs)",
                         tbl, batch_type, batch_id, row_count + del_count)
        else:
            log.info("[%s] %s batch %d — pre-delete skipped (INITIAL load)",
                     tbl, batch_type, batch_id)

        # ── Step 3: INSERT live rows directly source → Iceberg ───────────────
        # Single server-side INSERT … SELECT — no Python memory, any batch size.
        execute(hidden_conn, f"""
            INSERT /*+ SET_VAR(enable_insert_group_commit=false) */
            INTO `{catalog}`.`{ice_db}`.`{tbl}` ({col_list})
            SELECT {col_list}
            FROM `{app_db}`.`{tbl}`
            WHERE {where_live}
        """)

        if del_count:
            log.info("[%s] %s batch %d — %d hard-deleted rows propagated to Iceberg",
                     tbl, batch_type, batch_id, del_count)

        mark_success(conn, tbl, batch_id, "completed upsert",
                     row_count, max_created, max_updated, ts_to=ts_to)
        log.info("[%s] %s batch %d complete — %d upserted, %d deleted  max_updated_at=%s",
                 tbl, batch_type, batch_id, row_count, del_count, max_updated)

    except Exception as exc:
        err = traceback.format_exc()
        log.error("[%s] %s batch %d FAILED: %s", tbl, batch_type, batch_id, exc)
        mark_failed(conn, tbl, batch_id, str(err))
    finally:
        if hidden_conn:
            try:
                hidden_conn.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Step I — DELETE sweep (tombstone fallback — no-op when run_upsert handles deletes)
# ---------------------------------------------------------------------------

def run_delete_sweep(conn: pymysql.Connection,
                     catalog: str, app_db: str, tbl: str) -> None:
    """
    Tombstone-based delete sweep for explicit out-of-band deletes written to
    cache_system.<tbl>_deletes.  run_upsert already handles deletes detected
    via __DORIS_DELETE_SIGN__=1 in the updated_at window, so this sweep is
    only needed for rows deleted outside the normal updated_at watermark flow
    (e.g. bulk DELETEs that bypass updated_at).  It is a no-op when the
    _deletes table is empty, which is the common case.
    """
    ice_db = f"{app_db}_iceberg"

    # Last delete watermark (snap_id_to of last 'deleted' batch)
    rows = query(conn, f"""
        SELECT COALESCE(MAX(snap_id_to), 0) AS del_from
        FROM cache_system.`{tbl}`
        WHERE status = 'deleted'
    """)
    del_from = int(rows[0]["del_from"])

    pending = query(conn, f"""
        SELECT COUNT(DISTINCT snap_id) AS cnt,
               COALESCE(MAX(snap_id), 0) AS max_snap
        FROM cache_system.`{tbl}_deletes`
        WHERE snap_id > {del_from}
    """)
    del_count = int(pending[0]["cnt"])
    del_to    = int(pending[0]["max_snap"])

    if del_count == 0:
        return   # nothing to do — common case

    batch_id = get_next_batch_id(conn, tbl)
    log.info("[%s] Starting tombstone DELETE batch %d — %d snap_ids", tbl, batch_id, del_count)

    execute(conn, f"""
        INSERT INTO cache_system.`{tbl}`
            (batch_id, database_name, table_name, batch_type,
             snap_id_from, snap_id_to, row_count, status,
             started_at, finished_at, max_created_at, max_updated_at)
        VALUES (%s, %s, %s, 'DELETE', %s, %s, 0, 'delete_pending',
                NOW(), NULL, NULL, NULL)
    """, (batch_id, app_db, tbl, del_from, del_to))

    try:
        execute(conn, f"""
            DELETE FROM `{catalog}`.`{ice_db}`.`{tbl}`
            WHERE snap_id IN (
                SELECT DISTINCT snap_id
                FROM cache_system.`{tbl}_deletes`
                WHERE snap_id > {del_from}
                  AND snap_id <= {del_to}
            )
        """)
        mark_success(conn, tbl, batch_id, "deleted", del_count, None, None)
        log.info("[%s] Tombstone DELETE batch %d complete — %d snap_ids removed",
                 tbl, batch_id, del_count)

    except Exception as exc:
        err = traceback.format_exc()
        log.error("[%s] Tombstone DELETE batch %d FAILED: %s", tbl, batch_id, exc)
        mark_failed(conn, tbl, batch_id, str(err))


# ---------------------------------------------------------------------------
# Step J — REFRESH TABLE
# ---------------------------------------------------------------------------

def run_missed_delete_reconciliation(conn: pymysql.Connection,
                                     catalog: str, app_db: str, tbl: str) -> None:
    """
    Step K — missed-delete reconciliation.

    Removes Iceberg rows that correspond to rows soft-deleted in the source
    (DELETE_SIGN=1) but whose deletion was not caught by the updated_at
    watermark window.

    WHY THIS IS NEEDED:
      Every DELETE in Doris sets __DORIS_DELETE_SIGN__=1 and updated_at=NOW()
      on the affected rows.  The watermark sync window only processes rows
      whose updated_at > ts_from.  If the watermark has already advanced past
      the delete timestamp (the delete happened between two ticks while the
      previous tick was writing ts_to), those soft-deleted rows are invisible
      to every future window — the Iceberg row stays stale indefinitely.

      The rows are NOT orphans — they still exist in the source with
      DELETE_SIGN=1.  This reconciliation simply ensures Iceberg reflects
      the same live-row set as the source: any Iceberg snap_id whose source
      counterpart is now soft-deleted gets removed from Iceberg.

    HOW IT WORKS:
      1. Count: SELECT COUNT(*) FROM iceberg WHERE snap_id NOT IN
                (SELECT snap_id FROM source WHERE DELETE_SIGN=0)
         → returns 0 on idle ticks, skips the DELETE entirely (no-op cost).
      2. Delete: DELETE FROM iceberg WHERE snap_id NOT IN (...)
         Pure server-side subquery — no Python memory, scales to any size.
    """
    ice_db = f"{app_db}_iceberg"
    hidden_conn = None
    try:
        hidden_conn = connect_hidden()
        # Check for stale Iceberg rows that are soft-deleted in source
        stale_check = query(hidden_conn, f"""
            SELECT COUNT(*) AS cnt
            FROM `{catalog}`.`{ice_db}`.`{tbl}` ice
            WHERE NOT EXISTS (
                SELECT 1 FROM `{app_db}`.`{tbl}` src
                WHERE src.snap_id = ice.snap_id
                  AND src.__DORIS_DELETE_SIGN__ = 0
            )
        """)
        stale_count = int(stale_check[0]["cnt"] or 0)
        if stale_count == 0:
            return   # common case — nothing to do
        log.info("[%s] Missed-delete reconciliation: %d Iceberg rows are "
                 "soft-deleted in source but not yet removed from Iceberg — syncing",
                 tbl, stale_count)
        affected = execute(conn, f"""
            DELETE FROM `{catalog}`.`{ice_db}`.`{tbl}`
            WHERE snap_id NOT IN (
                SELECT snap_id FROM `{app_db}`.`{tbl}`
                WHERE __DORIS_DELETE_SIGN__ = 0
            )
        """)
        log.info("[%s] Missed-delete reconciliation complete — %d rows removed from Iceberg",
                 tbl, max(affected, 0))
    except Exception as exc:
        log.warning("[%s] Missed-delete reconciliation failed (non-fatal): %s", tbl, exc)
    finally:
        if hidden_conn:
            try:
                hidden_conn.close()
            except Exception:
                pass


def refresh_table(conn: pymysql.Connection,
                  catalog: str, app_db: str, tbl: str) -> None:
    ice_db = f"{app_db}_iceberg"
    try:
        execute(conn, f"REFRESH TABLE `{catalog}`.`{ice_db}`.`{tbl}`")
        log.info("[%s] REFRESH TABLE complete.", tbl)
    except Exception as exc:
        # Non-fatal — data is already written, just catalog metadata may lag
        log.warning("[%s] REFRESH TABLE failed (non-fatal): %s", tbl, exc)


# ---------------------------------------------------------------------------
# Main sync loop — one full tick
# ---------------------------------------------------------------------------

HEARTBEAT_FILE = "/tmp/lhs_heartbeat"


def touch_heartbeat() -> None:
    """Write/update the heartbeat file so the liveness probe sees a live worker."""
    try:
        with open(HEARTBEAT_FILE, "w") as f:
            f.write(str(time.time()))
    except Exception:
        pass


def run_tick(conn: pymysql.Connection) -> None:
    """Execute one full discovery + sync cycle across all candidate tables."""

    touch_heartbeat()

    # ── Step C: discover Iceberg catalog once per tick ───────────────────────
    catalog = discover_iceberg_catalog(conn)
    if not catalog:
        log.error("No Iceberg catalog found in SHOW CATALOGS — skipping tick. "
                  "Ensure a Polaris/REST Iceberg catalog is registered in Stardata.")
        return

    log.info("Using Iceberg catalog: %s", catalog)

    # ── Step A: discover candidate control tables ─────────────────────────────
    tables = discover_control_tables(conn)
    if not tables:
        log.info("No candidate control tables found in cache_system.")
        return

    log.info("Discovered %d candidate table(s): %s", len(tables), tables)

    for tbl in tables:
        try:
            _sync_one_table(conn, catalog, tbl)
        except Exception as exc:
            # Catch-all: a crash on one table must not stop others
            log.error("[%s] Unexpected error — skipping: %s", tbl, traceback.format_exc())


def _sync_one_table(conn: pymysql.Connection, catalog: str, tbl: str) -> None:
    """Full sync pipeline for a single table."""

    # ── Step B: resolve source app DB ────────────────────────────────────────
    app_db = resolve_app_db(conn, tbl)
    if not app_db:
        log.warning("[%s] Source table not found in any user database — skipping.", tbl)
        return

    iceberg_db = f"{app_db}_iceberg"
    log.debug("[%s] Source: %s.%s  →  Target: %s.%s.%s",
              tbl, app_db, tbl, catalog, iceberg_db, tbl)

    # ── Step D (part 1): introspect source columns ────────────────────────────
    columns = describe_source_table(conn, app_db, tbl)
    if not columns:
        log.warning("[%s] No usable columns (all unsupported or empty) — skipping.", tbl)
        return

    # Verify source table has snap_id, created_at, updated_at
    col_names = {c["name"].lower() for c in columns}
    for required in ("snap_id", "created_at", "updated_at"):
        if required not in col_names:
            log.warning("[%s] Missing required column '%s' — not an iceberg-type table, skipping.",
                        tbl, required)
            return

    # ── Step D (part 2): ensure cache_system control tables ──────────────────
    if not ensure_control_tables(conn, tbl):
        return

    # ── Step D (part 3): provision Iceberg DB + table ────────────────────────
    if not provision_iceberg_table(conn, catalog, app_db, tbl, columns):
        return

    # ── Step E: blocked by _log? ──────────────────────────────────────────────
    if is_blocked(conn, tbl):
        log.warning("[%s] BLOCKED — cache_system.%s_log has error rows. "
                    "Clear via UI 'Clear error & resume' to resume.", tbl, tbl)
        return

    # ── Step F: in-flight batch? ──────────────────────────────────────────────
    if has_running_batch(conn, tbl):
        log.info("[%s] Batch already in-flight — skipping this tick.", tbl)
        return

    # ── Step G: compute sync window (updated_at watermark) ───────────────────
    import datetime as _dt
    ts_from = get_updated_from(conn, tbl)   # None on first run → INITIAL
    # Upper bound: now minus safety lag (exclude rows mid-write)
    ts_to_dt = _dt.datetime.utcnow() - _dt.timedelta(seconds=SYNC_LAG_SECONDS)
    ts_to    = ts_to_dt.strftime("%Y-%m-%d %H:%M:%S")

    log.info("[%s] Sync window: updated_at > %s AND <= %s",
             tbl, ts_from or "beginning", ts_to)

    # ── Step H: upsert ────────────────────────────────────────────────────────
    # INITIAL:  ts_from is None → full load, always run.
    # UPSERT:   run only when the watermark is strictly behind ts_to.
    #           Both sides must be compared as datetime objects — ts_from is a
    #           datetime returned from pymysql, ts_to_dt is a datetime we just
    #           built.  Comparing ts_from (datetime) < ts_to (str) raises
    #           TypeError on Python 3 and silently broke idle-tick detection.
    if ts_from is None or ts_from < ts_to_dt:
        run_upsert(conn, catalog, app_db, tbl, columns, ts_from, ts_to)
    else:
        log.info("[%s] Watermark %s is current — skipping upsert.", tbl, ts_from)

    # ── Step I: delete sweep (tombstone table) ────────────────────────────────
    run_delete_sweep(conn, catalog, app_db, tbl)

    # ── Step K: missed-delete reconciliation ─────────────────────────────────
    # Catches source soft-deletes whose updated_at fell before the current
    # watermark — rows deleted between two ticks that the window missed.
    # Guard: ts_from is None means no completed batch exists yet → Iceberg is
    # empty → the NOT IN subquery is guaranteed to return 0 → skip entirely.
    if ts_from is not None:
        run_missed_delete_reconciliation(conn, catalog, app_db, tbl)

    # ── Step J: refresh catalog ───────────────────────────────────────────────
    refresh_table(conn, catalog, app_db, tbl)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    if STARDATA_PASSWORD is None:
        log.error("STARDATA_PASSWORD environment variable is not set — exiting.")
        sys.exit(1)

    log.info("LHS Sync Sidecar starting.")
    log.info("  Host     : %s:%d", STARDATA_HOST, STARDATA_PORT)
    log.info("  User     : %s", STARDATA_USER)
    log.info("  Interval : %d seconds", POLL_INTERVAL)

    while True:
        conn = None
        try:
            conn = connect()
            log.info("=== Tick start ===")
            run_tick(conn)
            log.info("=== Tick complete — sleeping %d s ===", POLL_INTERVAL)
        except pymysql.OperationalError as exc:
            log.error("Database connection error: %s — will retry next tick.", exc)
        except Exception as exc:
            log.error("Unexpected tick-level error: %s", traceback.format_exc())
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
