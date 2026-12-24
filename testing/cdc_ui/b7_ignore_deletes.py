from common import *
import sys

# Table-page edit and save in real Chrome: switch CDCDEV_LOB (a CLOB table) to "Ignore deletes".
MODE = sys.argv[1] if len(sys.argv) > 1 else 'ignore_deletes'
TABLE = sys.argv[2] if len(sys.argv) > 2 else 'CDCDEV_LOB'
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=clob_test'); pg.wait_for_timeout(3000)
    rows = pg.locator('#coll-tbody tr')
    idx = [i for i in range(rows.count()) if rows.nth(i).inner_text().strip().split('\n')[0] == TABLE][0]
    rows.nth(idx).locator('td').nth(1).click(); pg.wait_for_timeout(3000)
    print('header:', pg.inner_text('#coll-title'), '|', pg.inner_text('#del-chip'))
    pg.click('#tp-del-og .opt[data-val="%s"]' % MODE); pg.wait_for_timeout(500)
    print('save enabled:', not pg.is_disabled('#tp-save-btn'))
    pg.click('#tp-save-btn')
    for i in range(60):
        pg.wait_for_timeout(2000)
        s = pg.inner_text('#tp-save-status')
        if '✓' in s or '⚠' in s: break
    print('status:', s.replace('\n', ' | ')[:300])
    pg.wait_for_timeout(2000)
    print('header after:', pg.inner_text('#del-chip'))
    print('errors:', errs)
    b.close()
