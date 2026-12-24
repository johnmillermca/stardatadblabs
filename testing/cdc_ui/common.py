"""Shared helpers for the CDC console UI tests (real Chrome via Playwright).

The page under test is the deployed cdc-replication.html served by /tmp/uiserver.py
(same HTML as the cdc-replication-html ConfigMap) with /api/cdc proxied to the live cdc-api.
"""
from playwright.sync_api import sync_playwright
import json
import urllib.error
import urllib.request

BASE = 'http://127.0.0.1:18080'


def api(method, path, body=None):
    req = urllib.request.Request(BASE + '/api/cdc' + path,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 method=method, headers={'Content-Type': 'application/json'})
    try:
        r = urllib.request.urlopen(req, timeout=120)
        return r.status, json.loads(r.read() or b'null')
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, None


def launch(p):
    b = p.chromium.launch(executable_path='/usr/bin/google-chrome', headless=True, args=['--no-sandbox'])
    pg = b.new_page(viewport={'width': 1500, 'height': 1100})
    errs = []
    pg.on('pageerror', lambda e: errs.append('PAGEERROR ' + str(e)))
    pg.on('console', lambda m: errs.append('CONSOLE ' + m.text) if m.type == 'error' else None)
    pg.on('dialog', lambda d: (print('  [dialog]', d.message[:120]), d.accept()))
    return b, pg, errs
