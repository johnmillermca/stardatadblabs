"""Pydantic request/response schemas for all ETL API endpoints."""
from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


# ─────────────────────────────────────────────────────────────
# Shared / common
# ─────────────────────────────────────────────────────────────

class ColumnInfo(BaseModel):
    name: str
    type: str = "STRING"
    nullable: bool = True
    key: bool = False
    comment: str = ""


class APIResponse(BaseModel):
    success: bool
    data: Any = None
    error: str | None = None


# ─────────────────────────────────────────────────────────────
# CDC schemas
# ─────────────────────────────────────────────────────────────

class CdcPipelineCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=256)
    src_type: str = Field(..., pattern="^(oracle|mongodb|postgres)$")
    tables: list[str] = Field(..., min_length=1)
    target_db: str = "ODS_CACHING"
    prefix: str = ""
    table_type: str = Field(default="native", pattern="^(native|iceberg)$")
    change_mode: str = Field(default="upsert", pattern="^(upsert|append)$")
    connection_id: int = Field(..., description="ID of the source connection to use (must have been tested successfully)")

    model_config = {"json_schema_extra": {
        "example": {
            "name": "oracle_cache_cdc",
            "src_type": "oracle",
            "tables": ["CUSTOMERS", "ORDERS", "PRODUCTS"],
            "prefix": "ods_oracle_",
            "table_type": "native",
            "change_mode": "upsert",
            "connection_id": 1,
        }
    }}


class CdcPipelineOut(BaseModel):
    id: int
    name: str
    src_type: str
    schema_name: str
    tables: list[str]
    target_db: str
    prefix: str
    table_type: str
    change_mode: str
    generated_sql: str
    flink_job_ids: list[str]
    status: str
    error_msg: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class CdcStatusOut(BaseModel):
    pipeline_id: int
    pipeline_name: str
    status: str
    flink_job_ids: list[str]
    job_states: list[dict]
    metrics: dict
    checkpoints: list[dict]


# ─────────────────────────────────────────────────────────────
# Flink ETL schemas
# ─────────────────────────────────────────────────────────────

class CanvasNode(BaseModel):
    id: str
    kind: str    # src / trf / tgt / rej
    sub: str     # oracle / mongodb / postgres / filter / map / join / window / dedup / quality / doris / rejects
    label: str = ""
    x: float = 0
    y: float = 0
    # UI-format data bag — carries dbtype, table, pk, conn, etc. so the
    # browser canvas can drive preview/introspect without an extra lookup.
    data: dict[str, Any] = {}


class FlinkJobCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=256)
    src_type: str = Field(..., pattern="^(oracle|mongodb|postgres)$")
    src_table: str
    target_table: str
    target_db: str = "ODS_CACHING"
    table_type: str = Field(default="native", pattern="^(native|iceberg)$")
    canvas_nodes: list[CanvasNode] = []
    canvas_edges: list[list[str]] = []
    src_pks: list[str] = []
    connection_id: int | None = None   # references SourceConnection.id


class FlinkJobUpdate(BaseModel):
    canvas_nodes: list[CanvasNode] | None = None
    canvas_edges: list[list[str]] | None = None
    table_type: str | None = None
    target_table: str | None = None
    src_pks: list[str] | None = None


class FlinkJobStart(BaseModel):
    startup_mode: str = Field(
        default="resume",
        description=(
            "resume          — restore from last savepoint (default)\n"
            "snapshot        — full snapshot then stream (drops+recreates Doris table)\n"
            "never           — stream from current log position only\n"
            "timestamp       — stream from a specific wall-clock time\n"
            "specific-offset — stream from a specific log position (SCN / LSN / binlog)\n"
        ),
    )
    savepoint_path: str | None = None   # explicit savepoint override
    # For startup_mode=timestamp: wall-clock time to start reading CDC logs from.
    # ISO-8601 string (e.g. "2026-11-29T09:30:00") or Unix epoch milliseconds as string.
    start_timestamp: str | None = None
    # For startup_mode=specific-offset: DB-native log position identifier.
    # Oracle: "SCN:1234567"
    # PostgreSQL: "LSN:0/1A2B3C4"
    # MongoDB: "OPTIME:1234567890:1" (seconds:increment of BSON Timestamp)
    # MySQL/Binlog: "FILE:mysql-bin.000001:4"
    log_position: str | None = None


class FlinkJobStop(BaseModel):
    # stop_mode selects the stop behaviour:
    #   "savepoint"        — STOP WITH SAVEPOINT; resumes with zero data loss (default)
    #   "drain"            — STOP WITH SAVEPOINT + drain; flushes open windows/timers
    #                        then takes a final savepoint. All data written to Doris
    #                        before the job exits.
    #   "cancel"           — hard PATCH /jobs/{id}?mode=cancel; no savepoint saved
    #   "delete"           — cancel then DELETE the job record from the database
    stop_mode: str = Field(
        default="savepoint",
        description="savepoint | drain | cancel | delete",
    )
    # Legacy field — kept for backward compatibility with older UI versions.
    # If stop_mode is not given, with_savepoint=True maps to "savepoint" and
    # with_savepoint=False maps to "cancel".
    with_savepoint: bool = True


class FlinkJobOut(BaseModel):
    id: int
    name: str
    src_type: str
    src_table: str
    target_table: str
    target_db: str
    table_type: str
    canvas_nodes: list[dict]
    canvas_edges: list[list[str]]
    generated_sql: str
    flink_job_id: str | None
    savepoint_path: str | None
    status: str
    throughput: str
    error_msg: str | None
    created_at: datetime
    updated_at: datetime
    src_pks: list[str] = []
    connection_id: int | None = None

    model_config = {"from_attributes": True}


# ─────────────────────────────────────────────────────────────
# SQLMesh schemas
# ─────────────────────────────────────────────────────────────

class SqlmeshModelCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=256)
    src_type: str = Field(..., pattern="^(oracle|mongodb|postgres)$")
    src_tables: list[str] = Field(..., min_length=1)
    kind: str = Field(default="INCREMENTAL_BY_TIME_RANGE")
    cron: str = "@daily"
    time_col: str = ""
    unique_key: str = ""
    grain: str = ""
    target_table: str
    table_type: str = Field(default="native", pattern="^(native|iceberg)$")
    sql_body: str = Field(..., min_length=10)
    connection_id: int = Field(..., description="ID of the source connection to use")

    model_config = {"json_schema_extra": {
        "example": {
            "name": "ods_oracle_orders",
            "src_type": "oracle",
            "src_tables": ["ORDERS"],
            "kind": "INCREMENTAL_BY_TIME_RANGE",
            "cron": "@daily",
            "time_col": "created_at",
            "grain": "id, created_at",
            "target_table": "ods_oracle_orders",
            "table_type": "native",
            "sql_body": "SELECT id, customer_id, total_amount, status, created_at FROM oracle_cache_testing.CACHE_TESTING.ORDERS WHERE created_at BETWEEN @start_dt AND @end_dt",
        }
    }}


class SqlmeshModelUpdate(BaseModel):
    sql_body: str | None = None
    kind: str | None = None
    cron: str | None = None
    time_col: str | None = None
    unique_key: str | None = None
    grain: str | None = None
    table_type: str | None = None


class SqlmeshModelOut(BaseModel):
    id: int
    name: str
    src_type: str
    src_tables: list[str]
    kind: str
    cron: str
    time_col: str
    grain: str
    target_table: str
    table_type: str
    sql_body: str
    sql_file_path: str
    env: str
    status: str
    last_run: str
    error_msg: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class PlanRequest(BaseModel):
    env: str = "dev"
    start: str | None = None


class ApplyRequest(BaseModel):
    env: str = "dev"
    start: str | None = None


class RunRequest(BaseModel):
    env: str = "prod"


class BackfillRequest(BaseModel):
    start: str    # YYYY-MM-DD
    end: str      # YYYY-MM-DD
    env: str = "prod"


class PlanResult(BaseModel):
    success: bool
    added: list[str]
    modified: list[str]
    backfill_intervals: list[str]
    summary: str
    raw_output: str
    stderr: str


class RunHistoryOut(BaseModel):
    id: int
    model_name: str
    model_type: str
    env: str
    kind: str
    interval_start: str | None
    interval_end: str | None
    rows_processed: int
    status: str
    error_msg: str | None
    started_at: datetime
    finished_at: datetime | None

    model_config = {"from_attributes": True}


class AuditResultOut(BaseModel):
    id: int
    audit_name: str
    columns_checked: str
    result_status: str
    failing_rows: int
    detail: str | None
    ran_at: datetime

    model_config = {"from_attributes": True}


# ─────────────────────────────────────────────────────────────
# Introspection schemas
# ─────────────────────────────────────────────────────────────

class SourceInfo(BaseModel):
    id: str
    name: str
    catalog: str
    schema: str
    kind: str
    status: str = "unknown"


class TableInfo(BaseModel):
    name: str
    source: str
    schema: str


class ColumnInfoOut(BaseModel):
    name: str
    type: str
    nullable: bool
    key: bool
    comment: str


# ─────────────────────────────────────────────────────────────
# Source Connection schemas
# ─────────────────────────────────────────────────────────────

class SourceConnectionCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=256,
                      description="Human-readable name, e.g. 'Production Oracle' or 'Analytics PG'")
    db_type: str = Field(..., pattern="^(oracle|postgres|mongodb)$")

    # Oracle / Postgres
    host: str | None = None
    port: str | None = None
    username: str | None = None
    password: str | None = None

    # Oracle-specific
    oracle_cdb: str | None = Field(None, description="CDB service name, e.g. XE")
    oracle_pdb: str | None = Field(None, description="PDB name, e.g. XEPDB1")
    oracle_schema: str | None = Field(None, description="Schema to monitor, e.g. MYSCHEMA")

    # Postgres-specific
    pg_database: str | None = None
    pg_schema: str | None = Field(None, description="Schema, defaults to public")

    # MongoDB-specific
    mongo_hosts: str | None = Field(None, description="host:port or comma-separated replica hosts")
    mongo_database: str | None = None
    mongo_replica_set: str | None = None
    mongo_auth_source: str | None = "admin"

    model_config = {"json_schema_extra": {"examples": [
        {
            "name": "Prod Oracle XE",
            "db_type": "oracle",
            "host": "oracle-xe.prod.svc.cluster.local",
            "port": "1521",
            "username": "C##DBZUSER",
            "password": "secret",
            "oracle_cdb": "XE",
            "oracle_pdb": "XEPDB1",
            "oracle_schema": "MYSCHEMA",
        },
        {
            "name": "Analytics Postgres",
            "db_type": "postgres",
            "host": "pg.prod.svc.cluster.local",
            "port": "5432",
            "username": "analytics",
            "password": "secret",
            "pg_database": "analytics",
            "pg_schema": "public",
        },
        {
            "name": "Events MongoDB",
            "db_type": "mongodb",
            "username": "root",
            "password": "secret",
            "mongo_hosts": "mongodb.prod.svc.cluster.local:27017",
            "mongo_database": "events",
            "mongo_replica_set": "rs0",
            "mongo_auth_source": "admin",
        },
    ]}}


class SourceConnectionUpdate(BaseModel):
    name: str | None = None
    host: str | None = None
    port: str | None = None
    username: str | None = None
    password: str | None = None
    oracle_cdb: str | None = None
    oracle_pdb: str | None = None
    oracle_schema: str | None = None
    pg_database: str | None = None
    pg_schema: str | None = None
    mongo_hosts: str | None = None
    mongo_database: str | None = None
    mongo_replica_set: str | None = None
    mongo_auth_source: str | None = None


class SourceConnectionOut(BaseModel):
    id: int
    name: str
    db_type: str
    host: str | None
    port: str | None
    username: str | None
    oracle_cdb: str | None
    oracle_pdb: str | None
    oracle_schema: str | None
    pg_database: str | None
    pg_schema: str | None
    mongo_hosts: str | None
    mongo_database: str | None
    mongo_replica_set: str | None
    mongo_auth_source: str | None
    doris_catalog: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}
    # Note: password is intentionally excluded from the output schema
