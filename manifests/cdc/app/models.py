"""
CDC API — SQLAlchemy ORM models.

Tables in PostgreSQL cdc_app schema per the development guide:
  tenant, app_user, role, connection, pipeline (source), source_database,
  release, pipeline_table, field_map, column_rule, sensitive_name_rule,
  shard_merge, change_policy, approval, run, savepoint, metric, alert, event, setting.
"""
from __future__ import annotations

import enum
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


# ─── Enums ────────────────────────────────────────────────────

class SourceType(str, enum.Enum):
    mongodb    = "mongodb"
    postgresql = "postgresql"
    oracle     = "oracle"


class PipelineStatus(str, enum.Enum):
    draft        = "draft"
    in_review    = "in_review"
    approved     = "approved"
    starting     = "starting"
    snapshotting = "snapshotting"
    running      = "running"
    paused       = "paused"
    failed       = "failed"
    stopped      = "stopped"
    deleted      = "deleted"


class ReleaseStatus(str, enum.Enum):
    draft     = "draft"
    in_review = "in_review"
    approved  = "approved"
    live      = "live"
    retired   = "retired"


class WriteMode(str, enum.Enum):
    current_state         = "current_state"
    current_state_history = "current_state_history"
    append_every_change   = "append_every_change"


class DeleteMode(str, enum.Enum):
    delete_in_doris = "delete_in_doris"
    mark_deleted    = "mark_deleted"
    ignore_deletes  = "ignore_deletes"


class AlertKind(str, enum.Enum):
    new_field       = "new_field"
    job_failed      = "job_failed"
    lag_high        = "lag_high"
    oplog_low       = "oplog_low"
    checkpoint_old  = "checkpoint_old"
    setup           = "setup"


# ─── Models ───────────────────────────────────────────────────

class Tenant(Base):
    __tablename__ = "tenant"
    id:         Mapped[int]  = mapped_column(Integer, primary_key=True, autoincrement=True)
    name:       Mapped[str]  = mapped_column(String(120), unique=True, nullable=False)
    flink_rest: Mapped[str]  = mapped_column(String(255), nullable=False,
                                             default="http://cdc-flink-rest.cdc.svc.cluster.local:8081")
    doris_host: Mapped[str]  = mapped_column(String(255), nullable=False,
                                             default="stardata-fe.prod.svc.cluster.local")
    doris_port: Mapped[int]  = mapped_column(Integer, default=9030)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AppUser(Base):
    __tablename__ = "app_user"
    id:         Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id:  Mapped[int] = mapped_column(ForeignKey("tenant.id"), nullable=False)
    username:   Mapped[str] = mapped_column(String(120), nullable=False)
    email:      Mapped[str] = mapped_column(String(255), nullable=False)
    role:       Mapped[str] = mapped_column(String(80), default="operator")


class Connection(Base):
    __tablename__ = "connection"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id:   Mapped[int] = mapped_column(ForeignKey("tenant.id"), nullable=False)
    name:        Mapped[str] = mapped_column(String(120), nullable=False)
    source_type: Mapped[str] = mapped_column(String(20), nullable=False)
    host:        Mapped[str] = mapped_column(String(255), nullable=False)
    port:        Mapped[int] = mapped_column(Integer, nullable=False)
    username:    Mapped[str] = mapped_column(String(120), nullable=False)
    password:    Mapped[str] = mapped_column(String(255), nullable=False)
    database:    Mapped[Optional[str]] = mapped_column(String(120))
    extra_opts:  Mapped[Optional[str]] = mapped_column(Text)   # JSON
    created_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class Pipeline(Base):
    """One CDC source = one pipeline row (unique on tenant+connection)."""
    __tablename__ = "pipeline"
    __table_args__ = (UniqueConstraint("tenant_id", "connection_id"),)

    id:            Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id:     Mapped[int] = mapped_column(ForeignKey("tenant.id"), nullable=False)
    connection_id: Mapped[int] = mapped_column(ForeignKey("connection.id"), nullable=False)
    name:          Mapped[str] = mapped_column(String(120), nullable=False)
    source_type:   Mapped[str] = mapped_column(String(20), nullable=False)
    status:        Mapped[str] = mapped_column(String(30), default="draft")
    flink_job_id:  Mapped[Optional[str]] = mapped_column(String(64))
    error_msg:     Mapped[Optional[str]] = mapped_column(Text)
    created_at:    Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at:    Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class SourceDatabase(Base):
    __tablename__ = "source_database"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    db_name:     Mapped[str] = mapped_column(String(120), nullable=False)
    doris_db:    Mapped[Optional[str]] = mapped_column(String(120))


class Release(Base):
    __tablename__ = "release"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    version:     Mapped[int] = mapped_column(Integer, nullable=False)
    status:      Mapped[str] = mapped_column(String(20), default="draft")
    settings:    Mapped[Optional[str]] = mapped_column(Text)   # JSON
    start_mode:  Mapped[Optional[str]] = mapped_column(String(30), default="continue")
    note:        Mapped[Optional[str]] = mapped_column(Text)
    created_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class PipelineTable(Base):
    __tablename__ = "pipeline_table"
    id:              Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id:     Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    source_database: Mapped[str] = mapped_column(String(120), nullable=False)
    collection_name: Mapped[str] = mapped_column(String(255), nullable=False)
    doris_db:        Mapped[Optional[str]] = mapped_column(String(120))
    doris_table:     Mapped[Optional[str]] = mapped_column(String(255))
    write_mode:      Mapped[str] = mapped_column(String(30), default="current_state")
    delete_mode:     Mapped[str] = mapped_column(String(30), default="mark_deleted")
    history_on:      Mapped[bool] = mapped_column(Boolean, default=False)
    history_days:    Mapped[int]  = mapped_column(Integer, default=400)
    paused:          Mapped[bool] = mapped_column(Boolean, default=False)
    status:          Mapped[str]  = mapped_column(String(30), default="pending")
    # ── Per-table Task Manager assignment ─────────────────────────────────────
    # tm_replicas: how many TM pods are dedicated to this table.
    #   1 (default) = share the common pool; 2+ = dedicated sub-pool.
    # tm_slots: parallel-reader slots per TM for this table.
    #   Overrides the cluster default for this table's Flink operator.
    # effective_parallelism = tm_replicas × tm_slots.
    tm_replicas:     Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    tm_slots:        Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    # ── Snapshot / start options ───────────────────────────────────────────────
    # Stored so they persist across restarts and are available to the job generator.
    pk_column:            Mapped[Optional[str]] = mapped_column(String(255))
    snapshot_chunk_size:  Mapped[Optional[int]] = mapped_column(Integer)
    timestamp_column:     Mapped[Optional[str]] = mapped_column(String(255))
    snapshot_parallelism: Mapped[Optional[int]] = mapped_column(Integer)


class FieldMap(Base):
    __tablename__ = "field_map"
    id:              Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id:     Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    source_database: Mapped[str] = mapped_column(String(120), nullable=False)
    collection_name: Mapped[str] = mapped_column(String(255), nullable=False)
    field_name:      Mapped[str] = mapped_column(String(255), nullable=False)
    bson_types:      Mapped[Optional[str]] = mapped_column(String(255))
    presence_pct:    Mapped[Optional[float]] = mapped_column(Float)
    lands_as:        Mapped[str] = mapped_column(String(30), default="column")
    mask_type:       Mapped[Optional[str]] = mapped_column(String(20))
    sample_value:    Mapped[Optional[str]] = mapped_column(Text)
    sampled_at:      Mapped[Optional[datetime]] = mapped_column(DateTime)


class ColumnRule(Base):
    __tablename__ = "column_rule"
    id:              Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id:     Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    collection_name: Mapped[Optional[str]] = mapped_column(String(255))   # null = all collections
    field_name:      Mapped[str] = mapped_column(String(255), nullable=False)
    lands_as:        Mapped[str] = mapped_column(String(30), default="column")
    mask_type:       Mapped[Optional[str]] = mapped_column(String(20))


class Alert(Base):
    __tablename__ = "alert"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    kind:        Mapped[str] = mapped_column(String(30), nullable=False)
    title:       Mapped[str] = mapped_column(String(255), nullable=False)
    body:        Mapped[Optional[str]] = mapped_column(Text)
    object_key:  Mapped[Optional[str]] = mapped_column(String(255))
    status:      Mapped[str] = mapped_column(String(20), default="open")
    due_at:      Mapped[Optional[datetime]] = mapped_column(DateTime)
    created_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    closed_at:   Mapped[Optional[datetime]] = mapped_column(DateTime)


class Run(Base):
    __tablename__ = "run"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    flink_job_id: Mapped[Optional[str]] = mapped_column(String(64))
    status:      Mapped[str] = mapped_column(String(20), default="starting")
    start_mode:  Mapped[Optional[str]] = mapped_column(String(30))
    error_msg:   Mapped[Optional[str]] = mapped_column(Text)
    started_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime)


class Savepoint(Base):
    __tablename__ = "savepoint"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    sp_type:     Mapped[str] = mapped_column(String(20), default="pause")
    path:        Mapped[str] = mapped_column(Text, nullable=False)
    created_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class Metric(Base):
    __tablename__ = "metric"
    id:              Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id:     Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    source_database: Mapped[Optional[str]] = mapped_column(String(120))
    collection_name: Mapped[Optional[str]] = mapped_column(String(255))
    lag_ms:          Mapped[Optional[int]] = mapped_column(BigInteger)
    changes_per_sec: Mapped[Optional[float]] = mapped_column(Float)
    changes_today:   Mapped[Optional[int]] = mapped_column(BigInteger)
    oplog_hours:     Mapped[Optional[float]] = mapped_column(Float)
    checkpoint_age_s: Mapped[Optional[int]] = mapped_column(Integer)
    collection_state: Mapped[Optional[str]] = mapped_column(String(30))
    recorded_at:     Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class Event(Base):
    __tablename__ = "event"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    kind:        Mapped[str] = mapped_column(String(30), nullable=False)
    actor:       Mapped[Optional[str]] = mapped_column(String(120))
    description: Mapped[Optional[str]] = mapped_column(Text)
    created_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class Setting(Base):
    __tablename__ = "setting"
    id:    Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    key:   Mapped[str] = mapped_column(String(120), unique=True, nullable=False)
    value: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text)


class PipelineSetting(Base):
    __tablename__ = "pipeline_setting"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    release_id:  Mapped[Optional[int]] = mapped_column(ForeignKey("release.id"))
    key:         Mapped[str] = mapped_column(String(120), nullable=False)
    value:       Mapped[str] = mapped_column(Text, nullable=False)


class PipelineLog(Base):
    """
    Structured CDC pipeline log — written by the monitor and job controller.

    phase:  capture  — log reader (Oracle LogMiner / PostgreSQL WAL / MongoDB oplog)
            routing  — Flink topology / routing decisions
            apply    — Doris sink (stream load)
    """
    __tablename__ = "pipeline_log"
    id:          Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[int] = mapped_column(ForeignKey("pipeline.id"), nullable=False)
    phase:       Mapped[str] = mapped_column(String(20), nullable=False)   # capture|routing|apply
    level:       Mapped[str] = mapped_column(String(10), default="INFO")   # INFO|WARN|ERROR
    message:     Mapped[str] = mapped_column(Text, nullable=False)
    # Oracle-specific: which redo/archive log is being read
    redo_log_name:    Mapped[Optional[str]] = mapped_column(String(255))
    redo_log_seq:     Mapped[Optional[int]] = mapped_column(Integer)
    redo_log_scn_low: Mapped[Optional[int]] = mapped_column(BigInteger)
    redo_log_scn_high:Mapped[Optional[int]] = mapped_column(BigInteger)
    # Flink job details
    flink_job_id:     Mapped[Optional[str]] = mapped_column(String(64))
    flink_checkpoint: Mapped[Optional[int]] = mapped_column(BigInteger)
    # Routing / apply details
    table_name:       Mapped[Optional[str]] = mapped_column(String(255))
    rows_applied:     Mapped[Optional[int]] = mapped_column(BigInteger)
    created_at:  Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
