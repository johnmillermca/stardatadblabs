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
from typing import Any, Optional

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



def _sample_summary(names: list[str], rows: list, max_len: int = 80) -> dict[str, tuple[Optional[str], float]]:
    """{column: (first non-null value as short text | None, % of the sampled rows where it is set)}."""
    out: dict[str, tuple[Optional[str], float]] = {}
    n = len(rows)
    for i, nm in enumerate(names):
        vals = [r[i] for r in rows if r[i] is not None]
        first = None
        if vals:
            first = str(vals[0])
            first = first if len(first) <= max_len else first[:max_len] + "…"
        out[nm] = (first, round(100.0 * len(vals) / n, 1) if n else 100.0)
    return out


class SourceCheck:
    def __init__(self, conn) -> None:
        self.conn = conn

    async def test_connection(self) -> dict:
        raise NotImplementedError

    async def check_prerequisites(self) -> list[dict]:
        raise NotImplementedError

    async def check_table_pk(self, database: str, table: str) -> dict:
        """Check whether the table has a primary key.
        Returns: {ok, text, pk_columns: [str]}
        """
        raise NotImplementedError

    async def check_table_supplemental_logging(self, database: str, table: str) -> dict:
        """Check the table-level setting that makes updates/deletes capturable:
        Oracle supplemental logging, PostgreSQL REPLICA IDENTITY FULL, MongoDB pre/post-images.
        Returns: {ok, text, fix}
        """
        return {"ok": True, "text": "No table-level logging prerequisite for this source type."}

    async def get_current_position(self) -> dict:
        """Capture the current log position (SCN, LSN, or timestamp) from the source.
        Returns: {position_type, position_value, captured_at}
        """
        from datetime import datetime
        return {
            "position_type":  "timestamp",
            "position_value": datetime.utcnow().isoformat() + "Z",
            "captured_at":    datetime.utcnow().isoformat() + "Z",
        }

    async def list_databases(self) -> list[str]:
        raise NotImplementedError

    async def list_tables(self, database: str) -> list[str]:
        raise NotImplementedError

    async def sample_collection(self, database: str, collection: str) -> list[dict]:
        raise NotImplementedError

    async def describe_table(self, database: str, collection: str) -> list[dict]:
        """Typed column metadata used to build the Doris DDL and the Flink CDC SQL.

        Returns one dict per source column, in source order:
          name, data_type, nullable, char_len, precision, scale, key, key_pos
        ``key`` is True for primary-key columns; ``key_pos`` is the 1-based position
        inside the primary key (None for non-key columns).
        """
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

    async def check_table_pk(self, database: str, table: str) -> dict:
        """MongoDB collections don't have a traditional PK — _id is always present."""
        return {
            "ok": True,
            "text": f"MongoDB collection '{database}.{table}': _id field serves as the primary key.",
            "pk_columns": ["_id"],
        }

    async def check_table_supplemental_logging(self, database: str, table: str) -> dict:
        """MongoDB equivalent: the collection needs changeStreamPreAndPostImages, otherwise the
        change stream (scan.full-changelog) fails on the first update / replace / delete."""
        import asyncio
        fix = (f'db.getSiblingDB("{database}").runCommand({{collMod: "{table}", '
               f'changeStreamPreAndPostImages: {{enabled: true}}}})')
        def _run():
            client = self._client(8000)
            try:
                infos = list(client[database].list_collections(filter={"name": table}))
                return bool(infos and (infos[0].get("options") or {})
                            .get("changeStreamPreAndPostImages", {}).get("enabled"))
            finally:
                client.close()
        try:
            enabled = await asyncio.get_event_loop().run_in_executor(None, _run)
        except Exception as e:
            return {"ok": False, "text": f"Pre/post-image check failed: {e}", "fix": fix}
        if enabled:
            return {"ok": True, "text": f"changeStreamPreAndPostImages is enabled on '{database}.{table}'"}
        return {"ok": False, "fix": fix,
                "text": (f"changeStreamPreAndPostImages is NOT enabled on '{database}.{table}' — "
                         f"updates and deletes cannot be captured. Run: {fix}")}

    async def get_current_position(self) -> dict:
        """Get the latest oplog timestamp as the current position."""
        import asyncio
        from datetime import datetime
        try:
            def _run():
                client = self._client(5000)
                oplog = client.local["oplog.rs"]
                last = oplog.find_one(sort=[("ts", -1)])
                client.close()
                return last["ts"].time if last else None
            ts = await asyncio.get_event_loop().run_in_executor(None, _run)
            return {
                "position_type":  "oplog_timestamp",
                "position_value": str(ts) if ts else datetime.utcnow().isoformat() + "Z",
                "captured_at":    datetime.utcnow().isoformat() + "Z",
            }
        except Exception as e:
            from datetime import datetime
            return {
                "position_type":  "timestamp",
                "position_value": datetime.utcnow().isoformat() + "Z",
                "captured_at":    datetime.utcnow().isoformat() + "Z",
                "warn":           f"Could not read oplog: {e}",
            }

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
            # A random sample can miss a few documents that store a field with another type
            # (e.g. product_id is a number in 400k docs and a string in 6).  Typing the column
            # from the sample alone would make the Flink job fail on those documents, so for
            # every field of a single non-text type ask the server for one document that breaks it.
            bson = {"int": ["int", "long"], "float": ["int", "long", "double", "decimal"],
                    "bool": ["bool"], "datetime": ["date"], "ObjectId": ["objectId"],
                    "Int64": ["int", "long"], "Decimal128": ["decimal", "int", "long", "double"]}
            seen: dict[str, set] = {}
            for d in docs:
                for k, v in d.items():
                    seen.setdefault(k, set()).add(type(v).__name__)
            extra: dict[str, str] = {}
            for k, ts in seen.items():
                if not ts <= set(bson):
                    continue
                allowed = sorted({a for t in ts for a in bson[t]} | ({"int", "long", "double", "decimal"} if ts & {"int", "float", "Int64"} else set()))
                try:
                    odd = col.find_one({k: {"$exists": True, "$nin": [None], "$not": {"$type": allowed}}},
                                       {k: 1}, max_time_ms=6000)
                except Exception as e:     # timeout on a huge collection: keep the sampled type
                    log.warning("type check of %s.%s.%s skipped: %s", database, collection, k, e)
                    continue
                if odd is not None:
                    extra[k] = type(odd.get(k)).__name__
            client.close()
            return docs, extra
        docs, extra_types = await asyncio.get_event_loop().run_in_executor(None, _run)

        field_data: dict[str, dict] = {}
        for doc in docs:
            for k, v in doc.items():
                if k not in field_data:
                    field_data[k] = {"types": set(), "count": 0, "sample": None}
                field_data[k]["count"] += 1
                field_data[k]["types"].add(type(v).__name__)
                if field_data[k]["sample"] is None:
                    field_data[k]["sample"] = str(v)[:100]
        for k, tname in extra_types.items():
            field_data[k]["types"].add(tname)

        total = max(len(docs), 1)
        return [
            {
                "field_name":   fname,
                "bson_types":   ",".join(sorted(d["types"])),
                "presence_pct": round(d["count"] / total * 100, 1),
                "sample_value": d["sample"],
                "lands_as":     "column",
                "key":          fname == "_id",
            }
            for fname, d in field_data.items()
        ]


    async def describe_table(self, database: str, collection: str) -> list[dict]:
        # MongoDB is schemaless: the column list is discovered by sampling documents.
        # _id is always the key and is always present, even for an empty collection.
        raw = await self.sample_collection(database, collection)
        out = [{
            "name": r["field_name"], "data_type": r.get("bson_types") or "str",
            "nullable": r["field_name"] != "_id", "char_len": None,
            "precision": None, "scale": None,
            "key": r["field_name"] == "_id", "key_pos": 1 if r["field_name"] == "_id" else None,
        } for r in raw]
        if not any(c["name"] == "_id" for c in out):
            out.insert(0, {"name": "_id", "data_type": "ObjectId", "nullable": False,
                           "char_len": None, "precision": None, "scale": None,
                           "key": True, "key_pos": 1})
        return out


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

    async def check_table_pk(self, database: str, table: str) -> dict:
        """Check whether the table has a primary key in PostgreSQL."""
        import asyncpg
        schema, tbl = (table.split(".", 1) if "." in table else ("public", table))
        try:
            conn = await asyncpg.connect(
                host=self.conn.host, port=self.conn.port,
                user=self.conn.username, password=self.conn.password,
                database=database, timeout=8,
            )
            rows = await conn.fetch(
                "SELECT kcu.column_name "
                "FROM information_schema.table_constraints tc "
                "JOIN information_schema.key_column_usage kcu "
                "  ON tc.constraint_name = kcu.constraint_name "
                " AND tc.table_schema = kcu.table_schema "
                " AND tc.table_name = kcu.table_name "
                "WHERE tc.constraint_type = 'PRIMARY KEY' "
                "  AND tc.table_schema = $1 AND tc.table_name = $2 "
                "ORDER BY kcu.ordinal_position",
                schema, tbl,
            )
            await conn.close()
            pk_cols = [r["column_name"] for r in rows]
            if pk_cols:
                return {
                    "ok": True,
                    "text": f"Primary key found on '{database}.{table}': {', '.join(pk_cols)}",
                    "pk_columns": pk_cols,
                }
            return {
                "ok": False,
                "text": f"No primary key found on '{database}.{table}'. Provide unique_column to proceed.",
                "pk_columns": [],
            }
        except Exception as e:
            return {"ok": False, "text": f"PK check failed: {e}", "pk_columns": []}

    async def check_table_supplemental_logging(self, database: str, table: str) -> dict:
        """PostgreSQL equivalent: the table must have REPLICA IDENTITY FULL, otherwise
        the connector fails on the first UPDATE/DELETE (no 'before' image)."""
        import asyncpg
        schema, tbl = (table.split(".", 1) if "." in table else ("public", table))
        fix = f'ALTER TABLE "{schema}"."{tbl}" REPLICA IDENTITY FULL;'
        try:
            conn = await asyncpg.connect(
                host=self.conn.host, port=self.conn.port,
                user=self.conn.username, password=self.conn.password,
                database=database, timeout=8,
            )
            ident = await conn.fetchval(
                "SELECT c.relreplident::text FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = $1 AND c.relname = $2", schema, tbl)
            await conn.close()
            if ident == "f":
                return {"ok": True, "text": f"REPLICA IDENTITY FULL is set on '{schema}.{tbl}'"}
            return {
                "ok": False,
                "text": (f"REPLICA IDENTITY FULL is NOT set on '{schema}.{tbl}' — updates and "
                         f"deletes cannot be captured. Run: {fix}"),
                "fix": fix,
            }
        except Exception as e:
            return {"ok": False, "text": f"Replica identity check failed: {e}", "fix": fix}

    async def get_current_position(self) -> dict:
        """Get the current PostgreSQL WAL LSN as the current position."""
        import asyncpg
        from datetime import datetime
        try:
            conn = await asyncpg.connect(
                host=self.conn.host, port=self.conn.port,
                user=self.conn.username, password=self.conn.password,
                database=self.conn.database or "postgres", timeout=8,
            )
            lsn = await conn.fetchval("SELECT pg_current_wal_lsn()::text")
            await conn.close()
            return {
                "position_type":  "lsn",
                "position_value": str(lsn),
                "captured_at":    datetime.utcnow().isoformat() + "Z",
            }
        except Exception as e:
            return {
                "position_type":  "timestamp",
                "position_value": datetime.utcnow().isoformat() + "Z",
                "captured_at":    datetime.utcnow().isoformat() + "Z",
                "warn":           f"Could not read WAL LSN: {e}",
            }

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
        # Primary-key columns (flagged as key so the UI can offer them for chunking)
        pk_rows = await conn.fetch(
            "SELECT kcu.column_name "
            "FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu "
            "  ON tc.constraint_name = kcu.constraint_name "
            " AND tc.table_schema = kcu.table_schema "
            " AND tc.table_name = kcu.table_name "
            "WHERE tc.constraint_type = 'PRIMARY KEY' "
            "  AND tc.table_schema = $1 AND tc.table_name = $2",
            schema, table,
        )
        summ: dict = {}
        try:
            srows = await conn.fetch(f'SELECT * FROM "{schema}"."{table}" LIMIT 200')
            if srows:
                names = list(srows[0].keys())
                summ = _sample_summary(names, [list(r.values()) for r in srows])
        except Exception as e:
            log.warning("postgres sample values for %s.%s unavailable: %s", schema, table, e)
        await conn.close()
        pk_cols = {r["column_name"] for r in pk_rows}
        return [
            {
                "field_name":   r["column_name"],
                "bson_types":   r["data_type"],
                "presence_pct": summ.get(r["column_name"], (None, 100.0))[1],
                "sample_value": summ.get(r["column_name"], (None, 100.0))[0],
                "lands_as":     "column",
                "key":          r["column_name"] in pk_cols,
            }
            for r in cols
        ]


    async def describe_table(self, database: str, collection: str) -> list[dict]:
        import asyncpg
        schema, table = (collection.split(".", 1) if "." in collection else ("public", collection))
        conn = await asyncpg.connect(
            host=self.conn.host, port=self.conn.port,
            user=self.conn.username, password=self.conn.password,
            database=database, timeout=8,
        )
        try:
            cols = await conn.fetch(
                "SELECT column_name, data_type, is_nullable, character_maximum_length, "
                "numeric_precision, numeric_scale, datetime_precision "
                "FROM information_schema.columns "
                "WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position",
                schema, table,
            )
            pk_rows = await conn.fetch(
                "SELECT kcu.column_name, kcu.ordinal_position "
                "FROM information_schema.table_constraints tc "
                "JOIN information_schema.key_column_usage kcu "
                "  ON tc.constraint_name = kcu.constraint_name "
                " AND tc.table_schema = kcu.table_schema "
                " AND tc.table_name = kcu.table_name "
                "WHERE tc.constraint_type = 'PRIMARY KEY' "
                "  AND tc.table_schema = $1 AND tc.table_name = $2 "
                "ORDER BY kcu.ordinal_position",
                schema, table,
            )
        finally:
            await conn.close()
        pk_pos = {r["column_name"]: r["ordinal_position"] for r in pk_rows}
        return [{
            "name": r["column_name"], "data_type": r["data_type"],
            "nullable": r["is_nullable"] == "YES",
            "char_len": r["character_maximum_length"],
            "precision": r["datetime_precision"] if ("timestamp" in r["data_type"] or r["data_type"] == "time")
                         else r["numeric_precision"],
            "scale": r["numeric_scale"],
            "key": r["column_name"] in pk_pos, "key_pos": pk_pos.get(r["column_name"]),
        } for r in cols]


# ─── Oracle ───────────────────────────────────────────────────

class OracleSourceCheck(SourceCheck):
    def _pdb(self) -> str:
        """Resolve the PDB name: extra_opts.pdb → conn.database → XEPDB1 fallback."""
        c = self.conn
        try:
            import json
            eo = json.loads(c.extra_opts or "{}")
            if eo.get("pdb"):
                return eo["pdb"]
        except Exception:
            pass
        return c.database or "XEPDB1"

    def _dsn(self) -> str:
        c = self.conn
        return f"{c.host}:{c.port}/{self._pdb()}"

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

    async def check_table_pk(self, database: str, table: str) -> dict:
        """Check whether the Oracle table has a primary key."""
        import oracledb
        import asyncio
        loop = asyncio.get_event_loop()
        schema = database.upper()
        tbl    = table.upper()
        try:
            conn = await loop.run_in_executor(None, lambda: oracledb.connect(
                user=self.conn.username,
                password=self.conn.password,
                dsn=self._dsn(),
            ))
            cur = conn.cursor()
            cur.execute(
                "SELECT cols.COLUMN_NAME "
                "FROM ALL_CONSTRAINTS cons "
                "JOIN ALL_CONS_COLUMNS cols "
                "  ON cons.CONSTRAINT_NAME = cols.CONSTRAINT_NAME "
                " AND cons.OWNER = cols.OWNER "
                "WHERE cons.OWNER = :1 "
                "  AND cons.TABLE_NAME = :2 "
                "  AND cons.CONSTRAINT_TYPE = 'P' "
                "ORDER BY cols.POSITION",
                [schema, tbl],
            )
            pk_cols = [r[0] for r in cur.fetchall()]
            conn.close()
            if pk_cols:
                return {
                    "ok": True,
                    "text": f"Primary key found on '{schema}.{tbl}': {', '.join(pk_cols)}",
                    "pk_columns": pk_cols,
                }
            return {
                "ok": False,
                "text": f"No primary key found on '{schema}.{tbl}'. Provide unique_column to proceed.",
                "pk_columns": [],
            }
        except Exception as e:
            return {"ok": False, "text": f"PK check failed: {e}", "pk_columns": []}

    async def check_table_supplemental_logging(self, database: str, table: str) -> dict:
        """
        Check that supplemental logging for ALL COLUMNS is enabled on the Oracle table.

        Flink oracle-cdc requires ALL COLUMNS supplemental logging so that every
        column value is included in redo log entries (not just changed columns).

        Oracle provides this via ALL_LOG_GROUPS:
          - LOG_GROUP_TYPE = 'ALL COLUMN LOGGING' means ALL COLUMNS is enabled
        OR via ALL_TAB_SUPPLEMENTAL_LOG:
          - LOG_ALL = 'YES' means ALL COLUMNS is enabled
        """
        import oracledb
        import asyncio
        loop = asyncio.get_event_loop()
        schema = database.upper()
        tbl    = table.upper()
        try:
            conn = await loop.run_in_executor(None, lambda: oracledb.connect(
                user=self.conn.username,
                password=self.conn.password,
                dsn=self._dsn(),
            ))
            cur = conn.cursor()

            # Method 1: check ALL_LOG_GROUPS for all-column logging
            cur.execute(
                "SELECT LOG_GROUP_TYPE "
                "FROM ALL_LOG_GROUPS "
                "WHERE OWNER = :1 AND TABLE_NAME = :2 "
                "  AND LOG_GROUP_TYPE IN ('ALL COLUMN LOGGING', 'USER LOG GROUP')",
                [schema, tbl],
            )
            rows = cur.fetchall()
            has_all_col = any(r[0] == "ALL COLUMN LOGGING" for r in rows)

            # Method 2: check ALL_TAB_SUPPLEMENTAL_LOG (available in Oracle 12c+)
            if not has_all_col:
                try:
                    cur.execute(
                        "SELECT LOG_ALL "
                        "FROM ALL_TAB_SUPPLEMENTAL_LOG "
                        "WHERE OWNER = :1 AND TABLE_NAME = :2",
                        [schema, tbl],
                    )
                    r2 = cur.fetchone()
                    if r2 and r2[0] == "YES":
                        has_all_col = True
                except Exception:
                    pass  # view may not exist on older Oracle versions

            conn.close()

            if has_all_col:
                return {
                    "ok": True,
                    "text": (
                        f"ALL COLUMNS supplemental logging is enabled on '{schema}.{tbl}' — "
                        "Flink oracle-cdc will capture full row images."
                    ),
                }
            return {
                "ok": False,
                "text": (
                    f"ALL COLUMNS supplemental logging is NOT enabled on '{schema}.{tbl}'. "
                    f"Run: ALTER TABLE {schema}.{tbl} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;"
                ),
                "fix": f"ALTER TABLE {schema}.{tbl} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;",
            }
        except Exception as e:
            return {
                "ok": False,
                "text": f"Supplemental logging check failed: {e}",
                "fix": f"ALTER TABLE {schema}.{tbl} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;",
            }

    async def get_current_position(self) -> dict:
        """Get the current Oracle SCN as the position before initial load."""
        import oracledb
        import asyncio
        from datetime import datetime
        loop = asyncio.get_event_loop()
        try:
            conn = await loop.run_in_executor(None, lambda: oracledb.connect(
                user=self.conn.username,
                password=self.conn.password,
                dsn=self._dsn(),
            ))
            cur = conn.cursor()
            cur.execute("SELECT CURRENT_SCN FROM V$DATABASE")
            scn = cur.fetchone()[0]
            conn.close()
            return {
                "position_type":  "scn",
                "position_value": str(scn),
                "captured_at":    datetime.utcnow().isoformat() + "Z",
            }
        except Exception as e:
            from datetime import datetime
            return {
                "position_type":  "timestamp",
                "position_value": datetime.utcnow().isoformat() + "Z",
                "captured_at":    datetime.utcnow().isoformat() + "Z",
                "warn":           f"Could not read SCN from V$DATABASE: {e}",
            }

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
        # Fetch columns
        cur.execute(
            "SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS "
            "WHERE OWNER=:1 AND TABLE_NAME=:2 ORDER BY COLUMN_ID",
            [database.upper(), collection.upper()],
        )
        cols = cur.fetchall()
        # Fetch primary key columns for this table
        cur.execute(
            "SELECT cols.COLUMN_NAME "
            "FROM ALL_CONSTRAINTS cons "
            "JOIN ALL_CONS_COLUMNS cols "
            "  ON cons.CONSTRAINT_NAME = cols.CONSTRAINT_NAME "
            " AND cons.OWNER = cols.OWNER "
            "WHERE cons.OWNER = :1 "
            "  AND cons.TABLE_NAME = :2 "
            "  AND cons.CONSTRAINT_TYPE = 'P'",
            [database.upper(), collection.upper()],
        )
        pk_cols = {r[0] for r in cur.fetchall()}
        # Real sample values / fill rate from the first rows of the table (CLOBs read as text)
        summ: dict = {}
        try:
            def _lob_as_text(cursor, md):
                if md.type_code in (oracledb.DB_TYPE_CLOB, oracledb.DB_TYPE_NCLOB):
                    return cursor.var(oracledb.DB_TYPE_LONG, arraysize=cursor.arraysize)
            cur2 = conn.cursor()
            cur2.outputtypehandler = _lob_as_text
            cur2.execute(f'SELECT * FROM "{database.upper()}"."{collection.upper()}" FETCH FIRST 200 ROWS ONLY')
            summ = _sample_summary([d[0] for d in cur2.description], cur2.fetchall())
        except Exception as e:
            log.warning("oracle sample values for %s.%s unavailable: %s", database, collection, e)
        conn.close()
        return [
            {
                "field_name":   r[0],
                "bson_types":   r[1],
                "presence_pct": summ.get(r[0], (None, 100.0))[1],
                "sample_value": summ.get(r[0], (None, 100.0))[0],
                "lands_as":     "column",
                "key":          r[0] in pk_cols,
            }
            for r in cols
        ]


    async def describe_table(self, database: str, collection: str) -> list[dict]:
        import oracledb
        import asyncio

        def _run():
            c = oracledb.connect(user=self.conn.username, password=self.conn.password,
                                 dsn=self._dsn())
            try:
                cur = c.cursor()
                cur.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE, NULLABLE, CHAR_LENGTH, "
                    "DATA_PRECISION, DATA_SCALE "
                    "FROM ALL_TAB_COLS WHERE OWNER=:1 AND TABLE_NAME=:2 "
                    "AND HIDDEN_COLUMN='NO' AND VIRTUAL_COLUMN='NO' ORDER BY COLUMN_ID",
                    [database.upper(), collection.upper()],
                )
                cols = cur.fetchall()
                cur.execute(
                    "SELECT cols.COLUMN_NAME, cols.POSITION "
                    "FROM ALL_CONSTRAINTS cons "
                    "JOIN ALL_CONS_COLUMNS cols "
                    "  ON cons.CONSTRAINT_NAME = cols.CONSTRAINT_NAME AND cons.OWNER = cols.OWNER "
                    "WHERE cons.OWNER = :1 AND cons.TABLE_NAME = :2 AND cons.CONSTRAINT_TYPE = 'P' "
                    "ORDER BY cols.POSITION",
                    [database.upper(), collection.upper()],
                )
                return cols, {r[0]: r[1] for r in cur.fetchall()}
            finally:
                c.close()

        cols, pk_pos = await asyncio.get_event_loop().run_in_executor(None, _run)
        return [{
            "name": r[0], "data_type": r[1], "nullable": r[2] == "Y",
            "char_len": r[3] or None, "precision": r[4], "scale": r[5],
            "key": r[0] in pk_pos, "key_pos": pk_pos.get(r[0]),
        } for r in cols]
