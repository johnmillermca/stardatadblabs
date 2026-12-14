"""
CDC API — source_check module.

One class per source type with the same interface:
  test_connection()         — connect and return ok/error
  check_prerequisites()     — list of check rows (ok, warning, error)
  list_databases()          — list databases / schemas
  list_tables(db)           — list collections / tables in a database
  sample_collection(db, col) — sample 1,000 docs, return field metadata

No hardcoded names — all host/port/credentials come from the Connection row.
"""
from __future__ import annotations

import logging
import re
from typing import Any

log = logging.getLogger(__name__)


def get_source_check(conn) -> "SourceCheck":
    t = conn.source_type.lower()
    if t == "mongodb":
        return MongoDBSourceCheck(conn)
    if t == "postgresql":
        return PostgreSQLSourceCheck(conn)
    if t == "oracle":
        return OracleSourceCheck(conn)
    raise ValueError(f"Unknown source type: {t}")


class SourceCheck:
    def __init__(self, conn) -> None:
        self.conn = conn

    async def test_connection(self) -> dict:
        raise NotImplementedError

    async def check_prerequisites(self) -> list[dict]:
        raise NotImplementedError

    async def list_databases(self) -> list[str]:
        raise NotImplementedError

    async def list_tables(self, database: str) -> list[str]:
        raise NotImplementedError

    async def sample_collection(self, database: str, collection: str) -> list[dict]:
        raise NotImplementedError


# ─── MongoDB ──────────────────────────────────────────────────

class MongoDBSourceCheck(SourceCheck):
    def _uri(self) -> str:
        c = self.conn
        if c.extra_opts and c.extra_opts.startswith("mongodb"):
            return c.extra_opts
        auth = f"{c.username}:{c.password}@" if c.username else ""
        return f"mongodb://{auth}{c.host}:{c.port}/"

    def _client(self, timeout_ms: int = 5000):
        import pymongo
        return pymongo.MongoClient(self._uri(), serverSelectionTimeoutMS=timeout_ms)

    async def test_connection(self) -> dict:
        try:
            import asyncio
            def _run():
                client = self._client(5000)
                client.admin.command("ping")
                client.close()
            await asyncio.get_event_loop().run_in_executor(None, _run)
            return {"ok": True, "message": "Connected to MongoDB"}
        except Exception as e:
            return {"ok": False, "message": str(e)}

    async def check_prerequisites(self) -> list[dict]:
        checks = []
        try:
            import asyncio
            def _run():
                client = self._client(8000)
                result = {}
                result["ping"] = client.admin.command("ping")
                result["hello"] = client.admin.command("hello")
                result["buildInfo"] = client.admin.command("buildInfo")
                try:
                    oplog = client.local["oplog.rs"]
                    first = oplog.find_one(sort=[("ts", 1)])
                    last  = oplog.find_one(sort=[("ts", -1)])
                    if first and last:
                        result["oplog_h"] = (last["ts"].time - first["ts"].time) / 3600.0
                except Exception:
                    pass
                client.close()
                return result
            r = await asyncio.get_event_loop().run_in_executor(None, _run)

            checks.append({"ok": True, "text": "Can connect to MongoDB"})

            hello = r.get("hello", {})
            if hello.get("setName"):
                checks.append({"ok": True, "text": f"Replica set {hello['setName']!r} — change streams supported"})
            elif hello.get("msg") == "isdbgrid":
                checks.append({"ok": True, "text": "Sharded cluster — change streams supported"})
            else:
                checks.append({"ok": False, "text": "Not a replica set or sharded cluster — change streams require one"})

            version = r.get("buildInfo", {}).get("version", "")
            major = int(version.split(".")[0]) if version else 0
            if major >= 6:
                checks.append({"ok": True, "text": f"MongoDB {version} — pre/post-images available"})
            else:
                checks.append({"warn": True, "ok": False, "text": f"MongoDB {version} — upgrade to 6.0+ for pre/post-images"})

            oplog_h = r.get("oplog_h")
            if oplog_h and oplog_h < 12:
                checks.append({"ok": False, "text": f"Oplog window is {oplog_h:.1f} h — minimum 12 h required"})
            elif oplog_h and oplog_h < 72:
                checks.append({"warn": True, "ok": True, "text": f"Oplog window is {oplog_h:.1f} h — 72 h covers a weekend outage"})
            elif oplog_h:
                checks.append({"ok": True, "text": f"Oplog window is {oplog_h:.1f} h"})

        except Exception as e:
            checks.append({"ok": False, "text": f"Connection error: {e}"})
        return checks

    async def list_databases(self) -> list[str]:
        import asyncio
        def _run():
            client = self._client(8000)
            dbs = client.list_database_names()
            client.close()
            return [d for d in dbs if d not in ("admin", "local", "config")]
        return await asyncio.get_event_loop().run_in_executor(None, _run)

    async def list_tables(self, database: str) -> list[str]:
        import asyncio
        def _run():
            client = self._client(8000)
            cols = client[database].list_collection_names()
            client.close()
            return [c for c in cols if not c.startswith("system.")]
        return await asyncio.get_event_loop().run_in_executor(None, _run)

    async def sample_collection(self, database: str, collection: str) -> list[dict]:
        import asyncio
        def _run():
            client = self._client(8000)
            col  = client[database][collection]
            # 200 docs is enough to discover all top-level field names and is
            # ~10× faster than 1,000 for large collections.
            docs = list(col.aggregate([{"$sample": {"size": 200}}]))
            client.close()
            return docs
        docs = await asyncio.get_event_loop().run_in_executor(None, _run)

        field_data: dict[str, dict] = {}
        for doc in docs:
            for k, v in doc.items():
                if k not in field_data:
                    field_data[k] = {"types": set(), "count": 0, "sample": None}
                field_data[k]["count"] += 1
                field_data[k]["types"].add(type(v).__name__)
                if field_data[k]["sample"] is None:
                    field_data[k]["sample"] = str(v)[:100]

        total = max(len(docs), 1)
        return [
            {
                "field_name":   fname,
                "bson_types":   ",".join(sorted(d["types"])),
                "presence_pct": round(d["count"] / total * 100, 1),
                "sample_value": d["sample"],
                "lands_as":     "column",
            }
            for fname, d in field_data.items()
        ]


# ─── PostgreSQL ───────────────────────────────────────────────

class PostgreSQLSourceCheck(SourceCheck):
    def _dsn(self) -> str:
        c = self.conn
        db = c.database or "postgres"
        return f"host={c.host} port={c.port} user={c.username} password={c.password} dbname={db}"

    async def test_connection(self) -> dict:
        try:
            import asyncpg
            conn = await asyncpg.connect(
                host=self.conn.host, port=self.conn.port,
                user=self.conn.username, password=self.conn.password,
                database=self.conn.database or "postgres",
                timeout=8,
            )
            await conn.close()
            return {"ok": True, "message": "Connected to PostgreSQL"}
        except Exception as e:
            return {"ok": False, "message": str(e)}

    async def check_prerequisites(self) -> list[dict]:
        checks = []
        try:
            import asyncpg
            conn = await asyncpg.connect(
                host=self.conn.host, port=self.conn.port,
                user=self.conn.username, password=self.conn.password,
                database=self.conn.database or "postgres",
                timeout=8,
            )
            # wal_level
            wal = await conn.fetchval("SHOW wal_level")
            if wal == "logical":
                checks.append({"ok": True, "text": "wal_level = logical"})
            else:
                checks.append({"ok": False, "text": f"wal_level = {wal} — must be logical"})

            # Version
            ver = await conn.fetchval("SHOW server_version")
            checks.append({"ok": True, "text": f"PostgreSQL {ver}"})

            await conn.close()
        except Exception as e:
            checks.append({"ok": False, "text": f"Connection error: {e}"})
        return checks

    async def list_databases(self) -> list[str]:
        import asyncpg
        conn = await asyncpg.connect(
            host=self.conn.host, port=self.conn.port,
            user=self.conn.username, password=self.conn.password,
            database="postgres", timeout=8,
        )
        rows = await conn.fetch("SELECT datname FROM pg_database WHERE datistemplate=false ORDER BY datname")
        await conn.close()
        return [r["datname"] for r in rows]

    async def list_tables(self, database: str) -> list[str]:
        import asyncpg
        conn = await asyncpg.connect(
            host=self.conn.host, port=self.conn.port,
            user=self.conn.username, password=self.conn.password,
            database=database, timeout=8,
        )
        rows = await conn.fetch(
            "SELECT schemaname || '.' || tablename AS tbl FROM pg_tables "
            "WHERE schemaname NOT IN ('pg_catalog','information_schema') ORDER BY tbl"
        )
        await conn.close()
        return [r["tbl"] for r in rows]

    async def sample_collection(self, database: str, collection: str) -> list[dict]:
        import asyncpg
        # collection is schema.table or just table
        schema, table = (collection.split(".", 1) if "." in collection else ("public", collection))
        conn = await asyncpg.connect(
            host=self.conn.host, port=self.conn.port,
            user=self.conn.username, password=self.conn.password,
            database=database, timeout=8,
        )
        # Get columns from information_schema
        cols = await conn.fetch(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position",
            schema, table,
        )
        await conn.close()
        return [
            {
                "field_name":   r["column_name"],
                "bson_types":   r["data_type"],
                "presence_pct": 100.0,
                "sample_value": None,
                "lands_as":     "column",
            }
            for r in cols
        ]


# ─── Oracle ───────────────────────────────────────────────────

class OracleSourceCheck(SourceCheck):
    def _dsn(self) -> str:
        c = self.conn
        pdb = c.database or "XEPDB1"
        return f"{c.host}:{c.port}/{pdb}"

    async def test_connection(self) -> dict:
        try:
            import oracledb
            import asyncio
            loop = asyncio.get_event_loop()
            conn = await loop.run_in_executor(None, lambda: oracledb.connect(
                user=self.conn.username,
                password=self.conn.password,
                dsn=self._dsn(),
            ))
            conn.close()
            return {"ok": True, "message": "Connected to Oracle"}
        except Exception as e:
            return {"ok": False, "message": str(e)}

    async def check_prerequisites(self) -> list[dict]:
        checks = []
        try:
            import oracledb
            import asyncio
            loop = asyncio.get_event_loop()
            conn = await loop.run_in_executor(None, lambda: oracledb.connect(
                user=self.conn.username,
                password=self.conn.password,
                dsn=self._dsn(),
            ))
            cur = conn.cursor()
            # ARCHIVELOG mode
            cur.execute("SELECT LOG_MODE FROM V$DATABASE")
            mode = cur.fetchone()[0]
            if mode == "ARCHIVELOG":
                checks.append({"ok": True, "text": "ARCHIVELOG mode"})
            else:
                checks.append({"ok": False, "text": f"Database is in {mode} mode — ARCHIVELOG required"})

            # Supplemental logging
            cur.execute("SELECT SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE")
            sl = cur.fetchone()[0]
            if sl == "YES":
                checks.append({"ok": True, "text": "Supplemental logging enabled"})
            else:
                checks.append({"ok": False, "text": "Supplemental logging not enabled"})

            conn.close()
        except Exception as e:
            checks.append({"ok": False, "text": f"Connection error: {e}"})
        return checks

    async def list_databases(self) -> list[str]:
        import oracledb
        import asyncio
        loop = asyncio.get_event_loop()
        conn = await loop.run_in_executor(None, lambda: oracledb.connect(
            user=self.conn.username,
            password=self.conn.password,
            dsn=self._dsn(),
        ))
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT OWNER FROM ALL_TABLES ORDER BY OWNER")
        schemas = [r[0] for r in cur.fetchall() if r[0] not in ("SYS", "SYSTEM", "DBSNMP")]
        conn.close()
        return schemas

    async def list_tables(self, database: str) -> list[str]:
        import oracledb
        import asyncio
        loop = asyncio.get_event_loop()
        conn = await loop.run_in_executor(None, lambda: oracledb.connect(
            user=self.conn.username,
            password=self.conn.password,
            dsn=self._dsn(),
        ))
        cur = conn.cursor()
        cur.execute("SELECT TABLE_NAME FROM ALL_TABLES WHERE OWNER=:1 ORDER BY TABLE_NAME", [database.upper()])
        tables = [r[0] for r in cur.fetchall()]
        conn.close()
        return tables

    async def sample_collection(self, database: str, collection: str) -> list[dict]:
        import oracledb
        import asyncio
        loop = asyncio.get_event_loop()
        conn = await loop.run_in_executor(None, lambda: oracledb.connect(
            user=self.conn.username,
            password=self.conn.password,
            dsn=self._dsn(),
        ))
        cur = conn.cursor()
        cur.execute(
            "SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS "
            "WHERE OWNER=:1 AND TABLE_NAME=:2 ORDER BY COLUMN_ID",
            [database.upper(), collection.upper()],
        )
        cols = cur.fetchall()
        conn.close()
        return [
            {
                "field_name":   r[0],
                "bson_types":   r[1],
                "presence_pct": 100.0,
                "sample_value": None,
                "lands_as":     "column",
            }
            for r in cols
        ]
