from common import *

# Reads the Task Managers panel of a source page as rendered by the real page.
import sys
src = sys.argv[1] if len(sys.argv) > 1 else 'oracle_cache_testing'
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=' + src); pg.wait_for_timeout(4000)
    t = pg.inner_text('body')
    i = t.find('Task Managers')
    print(t[i:i + 900].replace('\n', ' | '))
    print(errs)
    b.close()
