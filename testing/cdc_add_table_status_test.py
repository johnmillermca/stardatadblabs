"""
Live API test: adding a table to a CDC pipeline must leave it in 'configured',
not 'running'. Talks to the real cdc-api (default: kubectl port-forward on 18010).

Usage: python3 testing/cdc_add_table_status_test.py [TABLE] [PIPELINE_ID]
"""
import json
import sys
import urllib.error
import urllib.request

API = 'http://127.0.0.1:18010/api/cdc'
TABLE = sys.argv[1] if len(sys.argv) > 1 else 'ORDERS'
PIPE = sys.argv[2] if len(sys.argv) > 2 else '3'
SCHEMA = 'CACHE_TESTING'


def api(method, path, body=None):
    req = urllib.request.Request(
        API + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={'Content-Type': 'application/json'} if body is not None else {},
        method=method)
    try:
        r = urllib.request.urlopen(req, timeout=200)
        return r.getcode(), json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:400]


def show(tag):
    _, colls = api('GET', '/collections?pipeline_id=' + PIPE)
    print(tag, {c['collection_name']: (c['status'], 'paused' if c['paused'] else 'active') for c in colls})
    return {c['collection_name']: c for c in colls}


before = show('BEFORE   ')
code, r = api('POST', '/process/%s/tables/add' % PIPE,
              {'collection_name': TABLE, 'source_database': SCHEMA})
print('add %s -> HTTP %s' % (TABLE, code))
if isinstance(r, dict):
    print('  response status =', r.get('status'), '| action =', r.get('action'))
    print('  note =', r.get('note'))
else:
    print(' ', r)
after = show('AFTER ADD')

status = after.get(TABLE, {}).get('status')
print('RESULT: %s status after add = %r (expected "configured")' % (TABLE, status))
sys.exit(0 if status == 'configured' else 1)
