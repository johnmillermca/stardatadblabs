import urllib.request, json

base = 'http://127.0.0.1:8010'
FLINK = 'http://cdc-flink-rest.cdc.svc.cluster.local:8081'

def call(m, p, d=None):
    req = urllib.request.Request(
        base+p,
        data=json.dumps(d).encode() if d else None,
        headers={'Content-Type':'application/json'} if d else {},
        method=m)
    try:
        r = urllib.request.urlopen(req, timeout=30)
        return r.getcode(), json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:300]

def flink(path):
    try:
        r = urllib.request.urlopen(FLINK+path, timeout=5)
        return json.loads(r.read())
    except Exception as e:
        return {'error': str(e)[:100]}

# --- Current Flink jobs ---
print('=== Flink jobs ===')
jobs = flink('/jobs/overview')
for j in (jobs.get('jobs') or []):
    print(f'  jid={j["jid"]} name={j["name"]} state={j["state"]}')
if not jobs.get('jobs'):
    print('  (none)')
print()

# --- Initial table state ---
_, colls = call('GET', '/api/cdc/collections?pipeline_id=3')
print('=== Initial table states ===')
for c in colls: print(f'  {c["collection_name"]:<15} paused={c["paused"]} status={c["status"]}')
print()

# --- Make sure ORDERS is running first ---
_, r = call('POST', '/api/cdc/process/3/tables/add',
    {'collection_name':'ORDERS','source_database':'CACHE_TESTING','resume_only':True})
print(f'Start ORDERS: {r.get("action") if isinstance(r,dict) else r[:100]}')

# --- GRACEFUL STOP ---
print('\n=== TEST 1: STOP ORDERS (graceful) ===')
code, r = call('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name':'ORDERS','source_database':'CACHE_TESTING','stop_mode':'graceful'})
print(f'HTTP {code}')
print(f'note: {r.get("note","?")[:200] if isinstance(r,dict) else r[:200]}')
_, colls = call('GET', '/api/cdc/collections?pipeline_id=3')
orders = next((c for c in colls if c['collection_name']=='ORDERS'), None)
print(f'ORDERS: paused={orders and orders["paused"]} status={orders and orders["status"]}')
print(f'  => UI would show STATE: {"Stopped" if (orders and orders["paused"]) else "Pending/Running"}')

# Check log
import sys; sys.path.insert(0,'/app')
import asyncio
from app.database import get_session_factory
from sqlalchemy import text
async def last_logs(n=3):
    async with get_session_factory()() as s:
        r = await s.execute(text(
            f"SELECT phase,level,message FROM pipeline_log WHERE pipeline_id=3 ORDER BY created_at DESC LIMIT {n}"))
        for row in r.all(): print(f'  LOG [{row[0]}] {row[1]}: {row[2][:100]}')
asyncio.run(last_logs())

# --- FORCE STOP ---
print('\n=== TEST 2: FORCE STOP ORDERS ===')
# Restart first
call('POST', '/api/cdc/process/3/tables/add',
    {'collection_name':'ORDERS','source_database':'CACHE_TESTING','resume_only':True})
code, r = call('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name':'ORDERS','source_database':'CACHE_TESTING','stop_mode':'force'})
print(f'HTTP {code}')
print(f'note: {r.get("note","?")[:200] if isinstance(r,dict) else r[:200]}')
_, colls = call('GET', '/api/cdc/collections?pipeline_id=3')
orders = next((c for c in colls if c['collection_name']=='ORDERS'), None)
print(f'ORDERS: paused={orders and orders["paused"]} status={orders and orders["status"]}')

# --- Final Flink jobs ---
print('\n=== Final Flink jobs ===')
jobs = flink('/jobs/overview')
for j in (jobs.get('jobs') or []):
    print(f'  jid={j["jid"]} name={j["name"]} state={j["state"]}')
if not jobs.get('jobs'): print('  (none)')

asyncio.run(last_logs(5))
print('\nALL STOP TESTS COMPLETE')
