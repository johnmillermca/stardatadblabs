from common import *

# Setup wizard smoke path (does NOT publish): Oracle connection -> checks -> tables -> replication mode -> review.
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('.hd-tab[data-tab="setup"]'); pg.wait_for_timeout(2500)
    pg.click('#s1-db-type-og .opt:has-text("Oracle")'); pg.wait_for_timeout(1000)
    opts = pg.eval_on_selector_all('#s1-conn option', 'e=>e.map(x=>[x.value,x.textContent])')
    print('connections:', opts)
    val = [v for v, t in opts if t == 'oracle_cache_testing'][0]
    pg.select_option('#s1-conn', val); pg.wait_for_timeout(6000)
    print('checks:', pg.inner_text('#check-results').replace('\n', ' | ')[:300])
    pg.click('#s1-next-btn'); pg.wait_for_timeout(6000)
    print('s2 count:', pg.inner_text('#s2-coll-count'))
    pg.locator('#s2-scope-og .opt').nth(1).click(); pg.wait_for_timeout(1000)
    first = pg.locator('#s2-coll-list label, #s2-coll-list .opt, #s2-coll-list > div').first
    first.click(); pg.wait_for_timeout(3500)
    print('fields:', pg.inner_text('#s2-fields-title'), '|', pg.inner_text('#s2-fields-sub')[:100],
          '| rows', pg.locator('#s2-fields-tbody tr').count())
    pg.click('button:has-text("Next: Destination and replication mode")'); pg.wait_for_timeout(2000)
    print('s3 visible:', pg.is_visible('#s3'))
    print('s3 modes:', pg.eval_on_selector_all('#wz-mode-og .opt b', 'e=>e.map(x=>x.innerText)'), '| default:', pg.evaluate("readDest('wz')")['replication_mode'])
    pg.click('#wz-dest-cards >> text=History tracking'); pg.wait_for_timeout(300)
    pg.click('#s3 button.p'); pg.wait_for_timeout(5000)
    print('s4 visible:', pg.is_visible('#s4'))
    print('summary:', pg.inner_text('#s4-change-list').replace('\n', ' | ')[:300])
    print('preview:', pg.inner_text('#s4-preview-body').replace('\n', ' | ')[:300])
    print('errors:', errs)
    b.close()
