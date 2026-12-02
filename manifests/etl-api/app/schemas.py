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

    model_config = {"json_schema_extra": {
        "example": {
            "name": "oracle_cache_cdc",
            "src_type": "oracle",
            "tables": ["CUSTOMERS", "ORDERS", "PRODUCTS"],
            "prefix": "ods_oracle_",
            "table_type": "native",
            "change_mode": "upsert",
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


class FlinkJobCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=256)
    src_type: str = Field(..., pattern="^(oracle|mongodb|postgres)$")
    src_table: str
    target_table: str
    target_db: str = "ODS_CACHING"
    table_type: str = Field(default="native", pattern="^(native|iceberg)$")
    canvas_nodes: list[CanvasNode] = []
    canvas_edges: list[list[str]] = []


class FlinkJobUpdate(BaseModel):
    canvas_nodes: list[CanvasNode] | None = None
    canvas_edges: list[list[str]] | None = None
    table_type: str | None = None
    target_table: str | None = None


class FlinkJobStart(BaseModel):
    startup_mode: str = Field(
        default="resume",
        description="resume | snapshot | never | timestamp",
    )
    savepoint_path: str | None = None   # explicit savepoint override


class FlinkJobStop(BaseModel):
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
