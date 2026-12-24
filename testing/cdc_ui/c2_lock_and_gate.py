from common import *

# 1) table page shows the fixed mode and the API's refusal reaches the user
# 2) the Add dialog shows the source-table prerequisite error (PostgreSQL REPLICA IDENTITY FULL)
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.on('response', lambda r: print('HTTP', r.status, r.request.method, r.url[:120]) if r.status >= 400 and '/api/cdc' not in r.url or r.status >= 500 else None)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=cache_testing_postgresql'); pg.wait_for_timeout(2500)
    pg.click('#coll-tbody tr:has-text("cdc_ui_soft") td >> nth=1'); pg.wait_for_timeout(3000)
    print('note:', pg.inner_text('#tp-legacy-note')[:260])
    print('options:', pg.eval_on_selector_all('#tp-mode-og .opt', 'e=>e.map(x=>[x.dataset.val, x.classList.contains("on"), x.style.pointerEvents])'))
    print('chips:', pg.inner_text('#del-chip'), '|', pg.inner_text('#wm-chip'))
    # force the change anyway (bypassing the disabled look) and save
    pg.evaluate("""(()=>{var og=document.getElementById('tp-mode-og');
      og.querySelectorAll('.opt').forEach(o=>o.classList.toggle('on', o.dataset.val==='history')); _tpMarkDirty();})()""")
    pg.click('#tp-save-btn'); pg.wait_for_timeout(3000)
    print('save status:', pg.inner_text('#tp-save-status')[:300])
    # gate in the Add dialog
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=cache_testing_postgresql'); pg.wait_for_timeout(2500)
    pg.click('button:has-text("+ Add table")'); pg.wait_for_timeout(2500)
    pg.select_option('#at-schema-sel', 'cache_testing'); pg.wait_for_timeout(3500)
    pg.click('#at-table-list > *:has-text("cdc_ui_noident")'); pg.wait_for_timeout(500)
    pg.click('#at-next-btn')
    for i in range(30):
        pg.wait_for_timeout(2000)
        if not pg.is_disabled('#at-checks-next-btn'): break
    pg.click('#at-checks-next-btn'); pg.wait_for_timeout(3000)
    pg.click('button:has-text("Next: Replication mode")'); pg.wait_for_timeout(1500)
    pg.click('button:has-text("Next: Confirm")'); pg.wait_for_timeout(2500)
    pg.click('#at-add-btn')
    for i in range(30):
        pg.wait_for_timeout(2000)
        s = pg.inner_text('#at-status')
        if 'added' in s or '⚠' in s: break
    print('add status:', s.replace('\n', ' | ')[:500])
    print('errors:', errs)
    b.close()
