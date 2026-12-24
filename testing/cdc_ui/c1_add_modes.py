from common import *
import sys

# Add-table dialog: step 4 offers exactly the 3 replication modes (default Standard);
# adding a table with "Soft delete" stores that mode.  usage: c1_add_modes.py TABLE LABEL SOURCE_NAME
tbl, label, src = sys.argv[1], sys.argv[2], sys.argv[3]
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=' + src); pg.wait_for_timeout(2500)
    pg.click('button:has-text("+ Add table")'); pg.wait_for_timeout(2500)
    print('schemas:', pg.eval_on_selector_all('#at-schema-sel option', 'e=>e.map(x=>x.value)'))
    sel = pg.eval_on_selector_all('#at-schema-sel option', 'e=>e.map(x=>x.value)')
    pg.select_option('#at-schema-sel', [v for v in sel if v][0]); pg.wait_for_timeout(3500)
    pg.click('#at-table-list > *:has-text("%s")' % tbl); pg.wait_for_timeout(500)
    pg.click('#at-next-btn')
    for i in range(30):
        pg.wait_for_timeout(2000)
        if not pg.is_disabled('#at-checks-next-btn'): break
    print('checks:', pg.inner_text('#at-checks-list').replace('\n', ' | ')[:400])
    pg.click('#at-checks-next-btn'); pg.wait_for_timeout(3000)
    pg.click('button:has-text("Next: Replication mode")'); pg.wait_for_timeout(1500)
    print('modes offered:', pg.eval_on_selector_all('#at-mode-og .opt b', 'e=>e.map(x=>x.innerText)'))
    print('cards:', pg.eval_on_selector_all('#at-dest-cards .card > b', 'e=>e.map(x=>x.innerText)'))
    print('default:', pg.evaluate("readDest('at')"))
    pg.screenshot(path='/tmp/step4.png')
    pg.click('#at-dest-cards >> text=' + label); pg.wait_for_timeout(500)
    print('selected:', pg.evaluate("readDest('at')"))
    pg.click('button:has-text("Next: Confirm")'); pg.wait_for_timeout(2500)
    print('summary:', pg.inner_text('#at-step5-summary').replace('\n', ' | ')[:500])
    pg.click('#at-add-btn')
    for i in range(30):
        pg.wait_for_timeout(2000)
        s = pg.inner_text('#at-status')
        if 'added' in s or '⚠' in s: break
    print('status:', s.replace('\n', ' | ')[:400])
    pg.wait_for_timeout(2500)
    print('rows:', pg.eval_on_selector_all('#coll-tbody tr', 'e=>e.map(x=>x.innerText.replace(/\\n/g," ").replace(/\\t/g," | ").slice(0,160))'))
    print('errors:', errs)
    b.close()
