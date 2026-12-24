from common import *

# B10-B14 through the UI: add CDCDEV_H as "Current state + history" via the Add-table modal.
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=clob_test'); pg.wait_for_timeout(2500)
    pg.click('button:has-text("+ Add table")'); pg.wait_for_timeout(2500)
    pg.select_option('#at-schema-sel', 'CACHE_TESTING'); pg.wait_for_timeout(3500)
    pg.click('#at-table-list > *:has-text("CDCDEV_H")'); pg.wait_for_timeout(500)
    # make sure ONLY CDCDEV_H is ticked
    boxes = pg.eval_on_selector_all('#at-table-list input[type=checkbox]',
                                    'e=>e.map(x=>[x.checked, x.closest("label,div").innerText.trim().split("\\n")[0]])')
    print('ticked:', [n for c, n in boxes if c])
    pg.click('#at-next-btn')
    for i in range(30):
        pg.wait_for_timeout(2000)
        if not pg.is_disabled('#at-checks-next-btn'): break
    print('checks:', pg.inner_text('#at-checks-list').replace('\n', ' | ')[:300])
    pg.click('#at-checks-next-btn'); pg.wait_for_timeout(3000)
    pg.click('button:has-text("Next: Write mode")'); pg.wait_for_timeout(1500)
    pg.click('#at-dest-cards >> text=Current state + history'); pg.wait_for_timeout(500)
    pg.click('#at-dest-cards >> text=Mark deleted'); pg.wait_for_timeout(500)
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
    print(errs)
    b.close()
