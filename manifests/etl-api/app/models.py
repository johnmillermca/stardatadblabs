"""
SQLAlchemy ORM models — PostgreSQL backend.
Database: etl_api  on postgresql.prod.svc.cluster.local:5432
"""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean, DateTime, ForeignKey, Integer, String, Text,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship




class Base(DeclarativeBase):
    pass


class SourceConnection(Base):
    """
    A named, user-defined source connection that can be referenced by any
    Flink ETL job.  Stores all connector parameters needed to generate the
    Flink CDC source DDL and to introspect tables/columns via Doris catalogs.
    """
    __tablename__ = "source_connections"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(256), unique=True, nullable=False, index=True)

    # Connector type: oracle | postgres | mongodb
    db_type: Mapped[str] = mapped_column(String(32), nullable=False)

    # Oracle / Postgres shared fields
    host: Mapped[str | None] = mapped_column(String(512), nullable=True)
    port: Mapped[str | None] = mapped_column(String(16),  nullable=True)
    username: Mapped[str | None] = mapped_column(String(256), nullable=True)
    password: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Oracle-specific
    oracle_cdb: Mapped[str | None] = mapped_column(String(128), nullable=True)   # e.g. XE
    oracle_pdb: Mapped[str | None] = mapped_column(String(128), nullable=True)   # e.g. XEPDB1
    oracle_schema: Mapped[str | None] = mapped_column(String(128), nullable=True) # e.g. CACHE_TESTING

    # Postgres-specific
    pg_database: Mapped[str | None] = mapped_column(String(128), nullable=True)  # e.g. cache_testing
    pg_schema: Mapped[str | None] = mapped_column(String(128), nullable=True)    # e.g. public

    # MongoDB-specific
    mongo_hosts: Mapped[str | None] = mapped_column(String(512), nullable=True)  # host:port[,host:port]
    mongo_database: Mapped[str | None] = mapped_column(String(128), nullable=True)
    mongo_replica_set: Mapped[str | None] = mapped_column(String(128), nullable=True)
    mongo_auth_source: Mapped[str | None] = mapped_column(String(128), nullable=True, default="admin")

    # Doris external catalog name created for this connection (used by introspect)
    doris_catalog: Mapped[str | None] = mapped_column(String(256), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CdcPipeline(Base):
    """A Flink CDC replication pipeline (one source → ODS_CACHING)."""
    __tablename__ = "cdc_pipelines"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(256), unique=True, nullable=False, index=True)

    # Source
    src_type: Mapped[str] = mapped_column(String(32))   # oracle / mongodb / postgres
    schema_name: Mapped[str] = mapped_column(String(128))  # CACHE_TESTING / cache_testing
    tables_json: Mapped[str] = mapped_column(Text, default="[]")     # JSON list of table names
    columns_json: Mapped[str] = mapped_column(Text, default="{}")    # JSON {table: [{name,type}]}
    pk_map_json: Mapped[str] = mapped_column(Text, default="{}")     # JSON {table: [pk_cols]}

    # Target
    target_db: Mapped[str] = mapped_column(String(128), default="ODS_CACHING")
    prefix: Mapped[str] = mapped_column(String(128), default="")
    table_type: Mapped[str] = mapped_column(String(32), default="native")   # native / iceberg
    change_mode: Mapped[str] = mapped_column(String(32), default="upsert")  # upsert / append

    # Flink
    generated_sql: Mapped[str] = mapped_column(Text, default="")
    flink_job_ids_json: Mapped[str] = mapped_column(Text, default="[]")  # JSON list of job IDs
    flink_session_handle: Mapped[str | None] = mapped_column(String(256), nullable=True)

    # State
    status: Mapped[str] = mapped_column(String(32), default="draft")
    # draft / running / stopped / error
    error_msg: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class FlinkJob(Base):
    """A Flink ETL canvas job."""
    __tablename__ = "flink_jobs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(256), unique=True, nullable=False, index=True)

    # Source
    src_type: Mapped[str] = mapped_column(String(32))
    src_table: Mapped[str] = mapped_column(String(256))
    connection_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("source_connections.id", ondelete="SET NULL"), nullable=True
    )

    # Canvas
    canvas_nodes_json: Mapped[str] = mapped_column(Text, default="[]")
    canvas_edges_json: Mapped[str] = mapped_column(Text, default="[]")

    # Target
    target_table: Mapped[str] = mapped_column(String(256))
    target_db: Mapped[str] = mapped_column(String(128), default="ODS_CACHING")
    table_type: Mapped[str] = mapped_column(String(32), default="native")

    # Generated
    generated_sql: Mapped[str] = mapped_column(Text, default="")
    src_columns_json: Mapped[str] = mapped_column(Text, default="[]")
    src_pks_json: Mapped[str] = mapped_column(Text, default="[]")

    # Flink
    flink_job_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    flink_session_handle: Mapped[str | None] = mapped_column(String(256), nullable=True)
    savepoint_path: Mapped[str | None] = mapped_column(Text, nullable=True)

    # State
    status: Mapped[str] = mapped_column(String(32), default="draft")
    throughput: Mapped[str] = mapped_column(String(64), default="—")
    error_msg: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class SqlmeshModel(Base):
    """A SQLMesh ETL model."""
    __tablename__ = "sqlmesh_models"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(256), unique=True, nullable=False, index=True)

    # Source
    src_type: Mapped[str] = mapped_column(String(32))
    src_tables_json: Mapped[str] = mapped_column(Text, default="[]")

    # Model config
    kind: Mapped[str] = mapped_column(String(64), default="INCREMENTAL_BY_TIME_RANGE")
    cron: Mapped[str] = mapped_column(String(64), default="@daily")
    time_col: Mapped[str] = mapped_column(String(128), default="")
    unique_key: Mapped[str] = mapped_column(String(256), default="")
    grain: Mapped[str] = mapped_column(String(256), default="")

    # Target
    target_table: Mapped[str] = mapped_column(String(256))
    table_type: Mapped[str] = mapped_column(String(32), default="native")

    # SQL
    sql_body: Mapped[str] = mapped_column(Text, default="")
    sql_file_path: Mapped[str] = mapped_column(String(512), default="")

    # State
    env: Mapped[str] = mapped_column(String(32), default="dev")
    status: Mapped[str] = mapped_column(String(32), default="draft")
    last_run: Mapped[str] = mapped_column(String(64), default="—")
    error_msg: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

    runs: Mapped[list["RunHistory"]] = relationship(
        "RunHistory",
        back_populates="model",
        cascade="all, delete-orphan",
        primaryjoin="and_(RunHistory.model_id==SqlmeshModel.id, RunHistory.model_type=='sqlmesh')",
        foreign_keys="RunHistory.model_id",
    )
    audits: Mapped[list["AuditResult"]] = relationship(
        "AuditResult",
        back_populates="model",
        cascade="all, delete-orphan",
    )


class RunHistory(Base):
    """Run history for all three ETL types."""
    __tablename__ = "run_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    model_id: Mapped[int] = mapped_column(Integer, ForeignKey("sqlmesh_models.id", ondelete="CASCADE"), nullable=True)
    model_name: Mapped[str] = mapped_column(String(256), index=True)
    model_type: Mapped[str] = mapped_column(String(32))   # cdc / flink / sqlmesh

    env: Mapped[str] = mapped_column(String(32), default="prod")
    kind: Mapped[str] = mapped_column(String(64), default="incremental")
    interval_start: Mapped[str | None] = mapped_column(String(64), nullable=True)
    interval_end: Mapped[str | None] = mapped_column(String(64), nullable=True)
    rows_processed: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String(32), default="running")
    error_msg: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw_output: Mapped[str | None] = mapped_column(Text, nullable=True)

    started_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

    model: Mapped["SqlmeshModel | None"] = relationship(
        "SqlmeshModel", back_populates="runs",
        foreign_keys=[model_id],
    )


class AuditResult(Base):
    """Audit results for SQLMesh models."""
    __tablename__ = "audit_results"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    model_id: Mapped[int] = mapped_column(Integer, ForeignKey("sqlmesh_models.id", ondelete="CASCADE"))
    model_name: Mapped[str] = mapped_column(String(256))

    audit_name: Mapped[str] = mapped_column(String(256))
    columns_checked: Mapped[str] = mapped_column(String(512), default="")
    result_status: Mapped[str] = mapped_column(String(32))   # PASS / FAIL / NOT_RUN
    failing_rows: Mapped[int] = mapped_column(Integer, default=0)
    detail: Mapped[str | None] = mapped_column(Text, nullable=True)

    ran_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())

    model: Mapped["SqlmeshModel"] = relationship("SqlmeshModel", back_populates="audits")
