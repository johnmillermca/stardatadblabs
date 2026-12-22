"""
Live test: per-table Stop (graceful and force) against running API.
Tests exactly what the UI Stop modal does.
"""
import urllib.request, json

API  = 'http://127.0.0.1:8010'
FLINK = 'http://cdc-flink-rest.cdc.svc.cluster.local:8081'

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

def flink_jobs():
    try:
        r = urllib.request.urlopen(FLINK + '/jobs/overview', timeout=5)
        return json.loads(r.read()).get('jobs', [])
    except Exception as e:
        return [{'error': str(e)}]

def show_tables():
    _, colls = api('GET', '/api/cdc/collections?pipeline_id=3')
    for c in colls:
        print(f'    {c["collection_name"]:<15} paused={c["paused"]} status={c["status"]}')
    return colls

def show_flink():
    for j in flink_jobs():
        if 'error' in j:
            print(f'    Flink unreachable: {j["error"]}')
        else:
            print(f'    jid={j["jid"][:8]}… name={j["name"]} state={j["state"]}')

# ── Setup: ensure at least ORDERS and CUSTOMERS are active (not paused) ──────
print('=' * 60)
print('SETUP: start CUSTOMERS and ORDERS so we have tables to stop')
print('=' * 60)
for tbl in ['CUSTOMERS', 'ORDERS']:
    code, r = api('POST', '/api/cdc/process/3/tables/add',
        {'collection_name': tbl, 'source_database': 'CACHE_TESTING', 'resume_only': True})
    action = r.get('action', '?') if isinstance(r, dict) else 'err'
    note   = (r.get('note', '') if isinstance(r, dict) else r[:80])[:80]
    print(f'  Start {tbl}: HTTP {code} action={action} | {note}')

print('\nTable states after setup:')
show_tables()
print('\nFlink jobs after setup:')
show_flink()

# ── TEST 1: GRACEFUL STOP CUSTOMERS ─────────────────────────────────────────
print()
print('=' * 60)
print('TEST 1: GRACEFUL STOP — CUSTOMERS')
print('  Expected: paused=True, status=paused, note says "Gracefully stopped"')
print('  Expected: checkpoint saved, in-transit transactions drained first')
print('=' * 60)
code, r = api('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name': 'CUSTOMERS', 'source_database': 'CACHE_TESTING', 'stop_mode': 'graceful'})
print(f'HTTP {code}')
if isinstance(r, dict):
    print(f'stop_mode returned: {r.get("stop_mode", "not in response")}')
    print(f'note: {r.get("note", "")}')
else:
    print(r[:200])
print()
_, colls = api('GET', '/api/cdc/collections?pipeline_id=3')
c = next((x for x in colls if x['collection_name'] == 'CUSTOMERS'), None)
paused = c['paused'] if c else '?'
status = c['status'] if c else '?'
print(f'DB state: paused={paused} status={status}')
print(f'UI STATE chip: {"Stopped ✓" if paused else "WRONG — still showing active!"}')

# ── TEST 2: FORCE STOP ORDERS ────────────────────────────────────────────────
print()
print('=' * 60)
print('TEST 2: FORCE STOP — ORDERS')
print('  Expected: paused=True, status=paused, note says "Force stopped"')
print('  Expected: checkpoint saved, job killed immediately (no drain)')
print('=' * 60)
code, r = api('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name': 'ORDERS', 'source_database': 'CACHE_TESTING', 'stop_mode': 'force'})
print(f'HTTP {code}')
if isinstance(r, dict):
    print(f'stop_mode returned: {r.get("stop_mode", "not in response")}')
    print(f'note: {r.get("note", "")}')
else:
    print(r[:200])
print()
_, colls = api('GET', '/api/cdc/collections?pipeline_id=3')
c = next((x for x in colls if x['collection_name'] == 'ORDERS'), None)
paused = c['paused'] if c else '?'
status = c['status'] if c else '?'
print(f'DB state: paused={paused} status={status}')
print(f'UI STATE chip: {"Stopped ✓" if paused else "WRONG — still showing active!"}')

# ── Flink state after both stops ─────────────────────────────────────────────
print()
print('=' * 60)
print('FLINK STATE after both stops:')
print('=' * 60)
show_flink()

# ── TEST 3: Try stopping a table that is already stopped ─────────────────────
print()
print('=' * 60)
print('TEST 3: Stop CUSTOMERS again (already stopped) — should not error')
print('=' * 60)
code, r = api('POST', '/api/cdc/process/3/tables/remove',
    {'collection_name': 'CUSTOMERS', 'source_database': 'CACHE_TESTING', 'stop_mode': 'graceful'})
print(f'HTTP {code}: {r.get("note", r)[:150] if isinstance(r, dict) else r[:150]}')

# ── Final table states ────────────────────────────────────────────────────────
print()
print('=' * 60)
print('FINAL TABLE STATES:')
print('=' * 60)
show_tables()
print()
print('STOP TEST COMPLETE')
