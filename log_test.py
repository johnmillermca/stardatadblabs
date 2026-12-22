"""
Live test: verify detailed [START] and [STOP] log entries appear in Capture Logs.
Tests exactly what a user clicking Start/Stop in the UI produces.
"""
import urllib.request, json, asyncio, sys
sys.path.insert(0, '/app')
from app.database import get_session_factory
from sqlalchemy import text

API = 'http://127.0.0.1:8010'

def api(method, path, body=None):
    req = urllib.request.Request(
        API + path,
        data=json.dumps(body).encode() if body else None,
        headers={'Content-Type': 'application/json'} if body else {},
        method=method)
    try:
        r = urllib.request.urlopen(req, timeout=180)
        return r.getcode(), json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:300]

async def get_logs(limit=8):
    async with get_session_factory()() as s:
        r = await s.execute(text(
            "SELECT phase, level, message, created_at FROM pipeline_log "
            "WHERE pipeline_id=3 AND message LIKE '[START]%' OR "
            "(pipeline_id=3 AND message LIKE '[STOP]%') "
            "ORDER BY created_at DESC LIMIT :n"),
            {"n": limit})
        return r.all()

# Ensure PRODUCTS and ORDER_ITEMS are running, CUSTOMERS and ORDERS are stopped
print("=== SETUP: get tables into known state ===")
for t in ['PRODUCTS', 'ORDER_ITEMS']:
    code, r = api('POST', '/api/cdc/process/3/tables/add',
        {'collection_name': t, 'source_database': 'CACHE_TESTING', 'resume_only': True})
    print(f"  Start {t}: HTTP {code} action={r.get('action') if isinstance(r,dict) else 'err'}")
for t in ['CUSTOMERS', 'ORDERS']:
    code, r = api('POST', '/api/cdc/process/3/tables/remove',
        {'collection_name': t, 'source_database': 'CACHE_TESTING', 'stop_mode': 'graceful'})
    print(f"  Stop  {t}: HTTP {code}")

print()
_, colls = api('GET', '/api/cdc/collections?pipeline_id=3')
print("Table states:")
for c in colls:
    print(f"  {c['collection_name']:<15} status={c['status']}")

# ── ACTION 1: START CUSTOMERS (from last checkpoint) ─────────────────────────
print()
print("=" * 60)
print("ACTION 1: START CUSTOMERS (last checkpoint)")
print("=" * 60)
code, r = api('POST', '/api/cdc/process/3/tables/add',
    {'collection_name': 'CUSTOMERS', 'source_database': 'CACHE_TESTING',
     'start_mode': 'continue', 'resume_only': True})
print(f"HTTP {code}")
print(f"note: {r.get('note','') if isinstance(r,dict) else r[:200]}")

# ── ACTION 2: STOP CUSTOMERS (graceful) ──────────────────────────────────────
print()
print("=" * 60)
print("ACTION 2: STOP CUSTOMERS (graceful)")
print("=" * 60)
code, r = api('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name': 'CUSTOMERS', 'source_database': 'CACHE_TESTING', 'stop_mode': 'graceful'})
print(f"HTTP {code}")
print(f"note: {r.get('note','') if isinstance(r,dict) else r[:200]}")

# ── ACTION 3: STOP ORDER_ITEMS (force) ───────────────────────────────────────
print()
print("=" * 60)
print("ACTION 3: STOP ORDER_ITEMS (force)")
print("=" * 60)
code, r = api('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name': 'ORDER_ITEMS', 'source_database': 'CACHE_TESTING', 'stop_mode': 'force'})
print(f"HTTP {code}")
print(f"note: {r.get('note','') if isinstance(r,dict) else r[:200]}")

# ── READ BACK THE LOGS ────────────────────────────────────────────────────────
print()
print("=" * 60)
print("CAPTURE LOGS — [START]/[STOP] entries (what UI shows):")
print("=" * 60)
logs = asyncio.run(get_logs(10))
if logs:
    for row in logs:
        print(f"  [{row[0]}] {row[1]} {str(row[3])[:19]}")
        print(f"    {row[2]}")
        print()
else:
    print("  NO [START]/[STOP] log entries found — something is wrong!")

print("TEST COMPLETE")
