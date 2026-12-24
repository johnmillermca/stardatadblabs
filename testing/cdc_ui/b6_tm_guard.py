from common import *

# Clicking "－" on Task Managers with 9 capture jobs on 9 slots must be refused and explained.
with sync_playwright() as p:
    b, pg, errs = launch(p)
    pg.goto(BASE + '/cdc-replication.html'); pg.wait_for_timeout(2500)
    pg.click('text=oracle_cache_testing'); pg.wait_for_timeout(4000)
    print('TMs before click:', pg.inner_text('#tm-replicas'))
    pg.click('#tm-scale-down'); pg.wait_for_timeout(1500)
    print('toast:', pg.inner_text('#toast'))
    pg.wait_for_timeout(6000)
    print('TMs after click :', pg.inner_text('#tm-replicas'), '| button text:', pg.inner_text('#tm-scale-down'))
    print(errs)
    b.close()
