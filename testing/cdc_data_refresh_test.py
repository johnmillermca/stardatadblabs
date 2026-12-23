"""
End-to-end test: Data Refresh of ONE table must re-snapshot only that table and leave the other
tables' Flink jobs untouched; Doris must end with exactly the source row count.

Run inside the cdc-api pod:
  kubectl exec -i -n cdc <cdc-api-pod> -c cdc-api -- python3 - < testing/cdc_data_refresh_test.py
"""
import os, re, sys, time, httpx, oracledb, pymysql

API, SRC, TABLE, SCHEMA = (os.getenv("CDC_API", "http://localhost:8010/api/cdc"), int(os.getenv("SRC_ID", "3")),
                           os.getenv("TABLE", "PRODUCTS"), os.getenv("SCHEMA", "CACHE_TESTING"))
FLINK = os.getenv("FLINK", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
ok_all = True


def check(name, cond, detail=""):
    global ok_all
    ok_all &= bool(cond)
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}", flush=True)


ora = oracledb.connect(user=os.getenv("ORA_USER", "SYSTEM"), password=os.getenv("ORA_PASSWORD", "Priya1982"),
                       dsn=oracledb.makedsn(os.getenv("ORA_HOST", "192.168.1.62"), int(os.getenv("ORA_PORT", "30521")),
                                            service_name="XEPDB1"))
oc = ora.cursor()
doris = pymysql.connect(host="stardata-fe.prod.svc.cluster.local", port=9030, user="root", password="",
                        connect_timeout=5, autocommit=True)
dc = doris.cursor()


def jobs():
    j = httpx.get(f"{FLINK}/jobs/overview", timeout=20).json()["jobs"]
    pat = re.compile(rf"^cdc-capture-[a-z]+-{SRC}(-|$)")
    return {x["jid"]: x for x in j if x["state"] == "RUNNING" and pat.match(x["name"])}


def job_table(jid):
    return httpx.get(f"{FLINK}/jobs/{jid}", timeout=20).json()["vertices"][0]["name"].lower()


def src_out(jid):
    v = httpx.get(f"{FLINK}/jobs/{jid}", timeout=20).json()["vertices"][0]["id"]
    m = httpx.get(f"{FLINK}/jobs/{jid}/vertices/{v}/metrics", timeout=20).json()
    ids = [x["id"] for x in m if x["id"].startswith("0.Source__") and x["id"].endswith(".numRecordsOut")]
    r = httpx.get(f"{FLINK}/jobs/{jid}/vertices/{v}/metrics", params={"get": ids[0]}, timeout=20).json() if ids else []
    return int(r[0]["value"]) if r else None


def doris_count():
    dc.execute(f"select count(*) from ods_oracle_cache_testing.{TABLE.lower()}")
    return dc.fetchone()[0]


oc.execute(f"select count(*) from {SCHEMA}.{TABLE}")
total = oc.fetchone()[0]
before = {j: job_table(j) for j in jobs()}
print("before:", {k[:8]: v[:45] for k, v in before.items()}, "source rows:", total, flush=True)
r = httpx.post(f"{API}/process/{SRC}/tables/refresh",
               json={"collection_name": TABLE, "source_database": SCHEMA}, timeout=400)
print(r.status_code, r.text[:300])
check("refresh returned 200", r.status_code == 200)
end = time.time() + 300
while time.time() < end and doris_count() != total:
    time.sleep(10)
check("Doris row count equals source row count after refresh", doris_count() == total, f"doris={doris_count()} source={total}")
after = {j: job_table(j) for j in jobs()}
mine = lambda t: f"_{TABLE.lower()}[" in t   # vertex name: src_<..>_<table>[NNN]
others_before = {j for j, t in before.items() if not mine(t)}
check("other tables' jobs NOT restarted", others_before <= set(after), f"{len(others_before & set(after))}/{len(others_before)} kept")
tj = [j for j, t in after.items() if mine(t)]
check("exactly one job for refreshed table, and it is a new job", len(tj) == 1 and tj[0] not in before, str(tj))
if tj:
    n = src_out(tj[0])
    check("refreshed table really snapshotted", n is not None and n >= total, f"emitted={n}")
print("RESULT:", "ALL PASS" if ok_all else "FAILURES")
sys.exit(0 if ok_all else 1)
