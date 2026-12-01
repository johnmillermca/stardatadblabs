#!/usr/bin/env python3
"""
lhs_load_test.py
================
Insert 100,000 rows, update 2,000 rows, delete 5,000 rows into
cache_testing.customers, tracking precise DML timing, then poll until
stardata_iceberg.cache_testing_iceberg.customers reflects all operations.
"""
import pymysql
import pymysql.cursors
import random
import time
import datetime

STARDATA_HOST  = "stardata-fe.prod.svc.cluster.local"
STARDATA_PORT  = 9030
STARDATA_USER  = "root"
STARDATA_PASSWORD = ""

INSERT_COUNT = 100_000
UPDATE_COUNT = 2_000
DELETE_COUNT = 5_000
BATCH_SIZE   = 500
START_CID    = 200_001   # well above existing max (11723) — avoids collisions on re-run

NAMES     = ["Alice","Bob","Carol","Dave","Eve","Frank","Grace","Heidi","Ivan","Judy"]
EMAILS    = ["@gmail.com","@yahoo.com","@outlook.com","@test.com"]
COUNTRIES = ["US","GB","AU","CA","DE","FR","JP","IN","BR","SG"]

def connect():
    return pymysql.connect(
        host=STARDATA_HOST, port=STARDATA_PORT,
        user=STARDATA_USER, password=STARDATA_PASSWORD,
        database="cache_testing",
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=15,
        read_timeout=600,
        write_timeout=600,
    )

def ts():
    return datetime.datetime.now().strftime("%H:%M:%S")

def fmt(seconds):
    return f"{seconds:.3f}s"

def divider(label):
    print(f"\n{'─'*60}")
    print(f"  {label}")
    print(f"{'─'*60}")

conn = connect()
cur  = conn.cursor()

# ── Baseline counts ───────────────────────────────────────────────────────────
cur.execute("SELECT COUNT(*) AS cnt, MAX(customer_id) AS max_cid FROM customers")
baseline = cur.fetchone()
print(f"\n{'='*60}")
print(f"  LHS Load Test — {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"  Source baseline : {baseline['cnt']:,} rows  max_cid={baseline['max_cid']}")
print(f"  Operations      : INSERT {INSERT_COUNT:,} | UPDATE {UPDATE_COUNT:,} | DELETE {DELETE_COUNT:,}")
print(f"{'='*60}")

# ── PHASE 1: INSERT 100,000 rows ──────────────────────────────────────────────
divider(f"PHASE 1 — INSERT {INSERT_COUNT:,} rows  (batch={BATCH_SIZE})")
phase1_start = time.perf_counter()
batch_times  = []

for batch_start in range(0, INSERT_COUNT, BATCH_SIZE):
    rows = []
    for j in range(BATCH_SIZE):
        cid   = START_CID + batch_start + j
        name  = random.choice(NAMES) + f"_{cid}"
        email = f"cust{cid}{random.choice(EMAILS)}"
        ctry  = random.choice(COUNTRIES)
        rows.append(f"({cid}, '{name}', '{email}', '{ctry}')")
    sql = ("INSERT INTO customers (customer_id, name, email, country) VALUES "
           + ", ".join(rows))
    t_b = time.perf_counter()
    cur.execute(sql)
    batch_times.append(time.perf_counter() - t_b)

    done = batch_start + BATCH_SIZE
    if done % 10_000 == 0:
        avg_b = sum(batch_times[-20:]) / len(batch_times[-20:])
        rps   = BATCH_SIZE / avg_b
        print(f"  [{ts()}]  {done:>7,} / {INSERT_COUNT:,}  "
              f"elapsed={fmt(time.perf_counter()-phase1_start)}  "
              f"avg_batch={fmt(avg_b)}  ~{rps:,.0f} rows/s")

phase1_elapsed = time.perf_counter() - phase1_start
avg_batch_all  = sum(batch_times) / len(batch_times)
total_batches  = len(batch_times)
print(f"\n  ✔ INSERT complete")
print(f"    Total time    : {fmt(phase1_elapsed)}  ({phase1_elapsed/60:.2f} min)")
print(f"    Batches       : {total_batches}  × {BATCH_SIZE} rows")
print(f"    Avg batch time: {fmt(avg_batch_all)}")
print(f"    Min batch time: {fmt(min(batch_times))}")
print(f"    Max batch time: {fmt(max(batch_times))}")
print(f"    Throughput    : {INSERT_COUNT/phase1_elapsed:,.0f} rows/s")

# Collect snap_ids of new rows for update/delete targeting
cur.execute(f"SELECT snap_id FROM customers WHERE customer_id >= {START_CID} ORDER BY snap_id")
inserted_snap_ids = [r["snap_id"] for r in cur.fetchall()]
print(f"    Confirmed rows: {len(inserted_snap_ids):,} in source")

# ── PHASE 2: UPDATE 2,000 rows ────────────────────────────────────────────────
divider(f"PHASE 2 — UPDATE {UPDATE_COUNT:,} rows  (batch={BATCH_SIZE})")
update_snap_ids = random.sample(inserted_snap_ids, UPDATE_COUNT)
phase2_start = time.perf_counter()
upd_batch_times = []

for i in range(0, UPDATE_COUNT, BATCH_SIZE):
    chunk   = update_snap_ids[i:i+BATCH_SIZE]
    id_list = ",".join(str(s) for s in chunk)
    t_b = time.perf_counter()
    cur.execute(f"""
        UPDATE customers
        SET name = CONCAT('Updated_', customer_id),
            email = CONCAT('upd', customer_id, '@test.com'),
            updated_at = NOW()
        WHERE snap_id IN ({id_list})
    """)
    upd_batch_times.append(time.perf_counter() - t_b)

phase2_elapsed = time.perf_counter() - phase2_start
print(f"  ✔ UPDATE complete")
print(f"    Total time    : {fmt(phase2_elapsed)}")
print(f"    Avg batch time: {fmt(sum(upd_batch_times)/len(upd_batch_times))}")
print(f"    Throughput    : {UPDATE_COUNT/phase2_elapsed:,.0f} rows/s")

# ── PHASE 3: DELETE 5,000 rows ────────────────────────────────────────────────
divider(f"PHASE 3 — DELETE {DELETE_COUNT:,} rows  (batch={BATCH_SIZE})")
remaining       = [s for s in inserted_snap_ids if s not in set(update_snap_ids)]
delete_snap_ids = random.sample(remaining, DELETE_COUNT)
phase3_start    = time.perf_counter()
del_batch_times = []

for i in range(0, DELETE_COUNT, BATCH_SIZE):
    chunk   = delete_snap_ids[i:i+BATCH_SIZE]
    id_list = ",".join(str(s) for s in chunk)
    t_b = time.perf_counter()
    cur.execute(f"DELETE FROM customers WHERE snap_id IN ({id_list})")
    del_batch_times.append(time.perf_counter() - t_b)

phase3_elapsed = time.perf_counter() - phase3_start
print(f"  ✔ DELETE complete")
print(f"    Total time    : {fmt(phase3_elapsed)}")
print(f"    Avg batch time: {fmt(sum(del_batch_times)/len(del_batch_times))}")
print(f"    Throughput    : {DELETE_COUNT/phase3_elapsed:,.0f} rows/s")

# ── DML Summary ───────────────────────────────────────────────────────────────
total_dml = phase1_elapsed + phase2_elapsed + phase3_elapsed
cur.execute("SELECT COUNT(*) AS cnt FROM customers")
src_count = cur.fetchone()["cnt"]

divider("DML TIMING SUMMARY")
print(f"  INSERT {INSERT_COUNT:,} rows : {fmt(phase1_elapsed):>12}  ({INSERT_COUNT/phase1_elapsed:>8,.0f} rows/s)")
print(f"  UPDATE {UPDATE_COUNT:,}  rows : {fmt(phase2_elapsed):>12}  ({UPDATE_COUNT/phase2_elapsed:>8,.0f} rows/s)")
print(f"  DELETE {DELETE_COUNT:,}  rows : {fmt(phase3_elapsed):>12}  ({DELETE_COUNT/phase3_elapsed:>8,.0f} rows/s)")
print(f"  {'─'*48}")
print(f"  TOTAL  DML time  : {fmt(total_dml):>12}")
print(f"  Source row count : {src_count:,}  (expected {baseline['cnt']+INSERT_COUNT-DELETE_COUNT:,})")
dml_end_ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
print(f"  DML finished at  : {dml_end_ts}")

# ── PHASE 4: Poll Iceberg until fully synced ──────────────────────────────────
divider("PHASE 4 — Polling Iceberg (max 10 min)")
print(f"  {'TIME':<10} {'ICEBERG':>10} {'SOURCE':>10} {'DELTA':>8}  {'SAMPLE_UPD':<25} {'DEL_GONE'}")
print(f"  {'─'*80}")

sample_upd = update_snap_ids[0]
sample_del = delete_snap_ids[0]
poll_start = time.time()
synced     = False

while True:
    elapsed = time.time() - poll_start
    if elapsed > 600:
        print(f"\n  ⚠️  Timeout after 10 min — sync incomplete")
        break

    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.customers")
    ice_count = cur.fetchone()["cnt"]
    delta     = ice_count - src_count

    cur.execute(f"SELECT name FROM stardata_iceberg.cache_testing_iceberg.customers WHERE snap_id={sample_upd}")
    upd_row = cur.fetchone()
    upd_name = upd_row["name"] if upd_row else "—not yet—"

    cur.execute(f"SELECT COUNT(*) AS c FROM stardata_iceberg.cache_testing_iceberg.customers WHERE snap_id={sample_del}")
    del_gone = cur.fetchone()["c"] == 0

    print(f"  {ts():<10} {ice_count:>10,} {src_count:>10,} {delta:>+8,}  {upd_name:<25} {del_gone}")

    if ice_count == src_count and upd_name.startswith("Updated_") and del_gone:
        sync_elapsed = time.time() - poll_start
        print(f"\n  ✅ SYNC COMPLETE")
        print(f"     Iceberg count   : {ice_count:,} ✔")
        print(f"     Sample update   : '{upd_name}' ✔")
        print(f"     Sample delete   : gone={del_gone} ✔")
        print(f"     Sync lag        : {sync_elapsed:.1f}s after DML finished")
        synced = True
        break

    time.sleep(10)

if not synced:
    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.customers")
    final_ice = cur.fetchone()["cnt"]
    print(f"\n  Final Iceberg count : {final_ice:,}  Source: {src_count:,}  Delta: {final_ice-src_count:+,}")

cur.close()
conn.close()
print(f"\n{'='*60}")
print(f"  Test finished at {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"{'='*60}\n")
