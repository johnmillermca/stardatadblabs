"""
End-to-end test: stop a CDC table, change the source while it is stopped, start it again
via the same API calls the console uses, then verify Doris converged WITHOUT a re-snapshot.

Run inside the cdc-api pod (needs Flink REST, Doris and Oracle access):
  kubectl exec -i -n cdc <cdc-api-pod> -c cdc-api -- python3 - < testing/cdc_table_stop_start_test.py

Env: CDC_API (default http://localhost:8010/api/cdc), SRC_ID (3), TABLE (PRODUCTS),
     ORA_USER/ORA_PASSWORD (SYSTEM/Priya1982), ORA_HOST/ORA_PORT.
     MODE=table (default: tables/remove + tables/add) or MODE=pipeline (capture/stop + capture/start).
"""
import os, re, sys, time, httpx, oracledb, pymysql

API    = os.getenv("CDC_API", "http://localhost:8010/api/cdc")
SRC    = int(os.getenv("SRC_ID", "3"))
TABLE  = os.getenv("TABLE", "PRODUCTS")
SCHEMA = os.getenv("SCHEMA", "CACHE_TESTING")
FLINK  = os.getenv("FLINK", "http://cdc-flink-rest.cdc.svc.cluster.local:8081")
DORIS_T = f"ods_oracle_cache_testing.{TABLE.lower()}"
TAG = time.strftime("%H%M%S")
MODE = os.getenv("MODE", "table")
ok_all = True


def check(name, cond, detail=""):
    global ok_all
    ok_all &= bool(cond)
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}", flush=True)


ora = oracledb.connect(user=os.getenv("ORA_USER", "SYSTEM"), password=os.getenv("ORA_PASSWORD", "Priya1982"),
                       dsn=oracledb.makedsn(os.getenv("ORA_HOST", "192.168.1.62"),
                                            int(os.getenv("ORA_PORT", "30521")), service_name="XEPDB1"))
oc = ora.cursor()
doris = pymysql.connect(host="stardata-fe.prod.svc.cluster.local", port=9030, user="root", password="",
                        connect_timeout=5, autocommit=True)
dc = doris.cursor()


def doris_rows():
    dc.execute(f"select sku, price from {DORIS_T} where sku like %s", (f"STP-{TAG}-%",))
    return {r[0]: float(r[1]) for r in dc.fetchall()}


def wait(pred, timeout, step=10):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return pred()


def jobs():
    j = httpx.get(f"{FLINK}/jobs/overview", timeout=20).json()["jobs"]
    # job names: cdc-capture-<type>-<id>  or  cdc-capture-<type>-<id>-<table>
    pat = re.compile(rf"^cdc-capture-[a-z]+-{SRC}(-|$)")
    return {x["jid"]: x for x in j if x["state"] == "RUNNING" and pat.match(x["name"])}


def src_out(jid):
    """numRecordsOut of the CDC source operator = rows the source emitted since this job started."""
    v = httpx.get(f"{FLINK}/jobs/{jid}", timeout=20).json()["vertices"][0]["id"]
    m = httpx.get(f"{FLINK}/jobs/{jid}/vertices/{v}/metrics", timeout=20).json()
    ids = [x["id"] for x in m if x["id"].startswith("0.Source__") and x["id"].endswith(".numRecordsOut")]
    if not ids:
        return None
    r = httpx.get(f"{FLINK}/jobs/{jid}/vertices/{v}/metrics", params={"get": ids[0]}, timeout=20).json()
    return int(r[0]["value"]) if r else None


def job_table(jid):
    d = httpx.get(f"{FLINK}/jobs/{jid}", timeout=20).json()
    return d["vertices"][0]["name"].lower()


def ins(sku, price):
    oc.execute(f"INSERT INTO {SCHEMA}.{TABLE} (SKU,NAME,CATEGORY,PRICE,STOCK_QTY,WEIGHT_KG) VALUES (:1,:2,'Test',:3,1,0.1)",
               [sku, f"stop-start test {sku}", price])


A, B, C, D = (f"STP-{TAG}-{x}" for x in "ABCD")

print(f"== 0. baseline: running jobs before test", flush=True)
before = jobs()
for jid in before:
    print("   ", jid[:8], job_table(jid)[:60])

print("== 1. insert A,B,D in Oracle while table is running -> must reach Doris via CDC", flush=True)
ins(A, 10); ins(B, 20); ins(D, 40); ora.commit()
got = wait(lambda: len(doris_rows()) == 3 and doris_rows(), 300)
check("A,B,D replicated to Doris before stop", got and set(got) == {A, B, D}, str(got))

print("== 2. STOP table via POST /process/{id}/tables/remove", flush=True)
if MODE == "pipeline":
    r = httpx.post(f"{API}/process/{SRC}/capture/stop", timeout=300)
else:
    r = httpx.post(f"{API}/process/{SRC}/tables/remove", json={"collection_name": TABLE, "source_database": SCHEMA,
                                                               "stop_mode": "graceful"}, timeout=300)
print("   ", r.status_code, r.text[:300])
check("stop returned 200", r.status_code == 200)
time.sleep(5)

print("== 3. DML in Oracle while the table is STOPPED: delete A, update B, insert C", flush=True)
oc.execute(f"DELETE FROM {SCHEMA}.{TABLE} WHERE SKU=:1", [A])
oc.execute(f"UPDATE {SCHEMA}.{TABLE} SET PRICE=999.99 WHERE SKU=:1", [B])
ins(C, 30); ora.commit()
time.sleep(5)

print("== 4. START table via POST /process/{id}/tables/add (resume_only, start_mode=continue)", flush=True)
if MODE == "pipeline":
    r = httpx.post(f"{API}/process/{SRC}/capture/start", timeout=400)
else:
    r = httpx.post(f"{API}/process/{SRC}/tables/add", json={"collection_name": TABLE, "source_database": SCHEMA,
                                                            "resume_only": True, "start_mode": "continue"}, timeout=400)
print("   ", r.status_code, r.text[:400])
check("start returned 200", r.status_code == 200)

print("== 5. wait for Doris to converge (A deleted, B=999.99, C present, D kept)", flush=True)


def converged():
    rows = doris_rows()
    return A not in rows and rows.get(B) == 999.99 and C in rows and D in rows


wait(converged, 300)
rows = doris_rows()
print("    doris:", rows)
check("DELETE of A made while stopped is applied in Doris", A not in rows)
check("UPDATE of B made while stopped is applied in Doris", rows.get(B) == 999.99)
check("INSERT of C made while stopped is applied in Doris", C in rows)
check("D kept", D in rows)

print("== 6. no initial snapshot / other tables untouched", flush=True)
after = jobs()
for jid in after:
    print("   ", jid[:8], job_table(jid)[:60], "source_numRecordsOut=", src_out(jid))
kept = [j for j in before if j in after]
n_tables_before = len(before)
if MODE == "pipeline":
    check("every table has a running job again", len(after) == n_tables_before, f"{len(after)} vs {n_tables_before}")
    big = {job_table(j)[:50]: src_out(j) for j in after if (src_out(j) or 0) > 100}
    check("NO table re-snapshotted (every source emitted only the changes)", not big, str(big))
else:
    check("other tables' Flink jobs were NOT restarted", len(kept) >= n_tables_before - 1,
          f"(kept {len(kept)} of {n_tables_before} previous jobs)")
tj = [j for j in after if TABLE.lower() in job_table(j)]
check("exactly one running job for the table", len(tj) == 1, str(tj))
if tj:
    emitted = src_out(tj[0])
    oc.execute(f"select count(*) from {SCHEMA}.{TABLE}")
    total = oc.fetchone()[0]
    check("resumed table did not re-snapshot (source emitted far fewer rows than the table holds)",
          emitted is not None and emitted < total // 2, f"emitted={emitted} table_rows={total}")

print("\nRESULT:", "ALL PASS" if ok_all else "FAILURES")
# cleanup marker rows
oc.execute(f"DELETE FROM {SCHEMA}.{TABLE} WHERE SKU LIKE :1", [f"STP-{TAG}-%"]); ora.commit()
sys.exit(0 if ok_all else 1)
