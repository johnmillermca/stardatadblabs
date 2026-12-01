#!/usr/bin/env python3
"""
lhs_orders_load_test.py
=======================
Transaction-based load test against cache_testing.orders:
  TX 1 — INSERT  1,000,000 rows  as ONE single INSERT statement + COMMIT
  TX 2 — UPDATE     10,000 rows  as ONE single UPDATE statement + COMMIT
  TX 3 — DELETE      1,000 rows  as ONE single DELETE statement + COMMIT

Each transaction is a single SQL statement timed from execution start → COMMIT.
Then polls stardata_iceberg.cache_testing_iceberg.orders every 5s.
"""
import pymysql
import pymysql.cursors
import random
import time
import datetime

STARDATA_HOST     = "stardata-fe.prod.svc.cluster.local"
STARDATA_PORT     = 9030
STARDATA_USER     = "root"
STARDATA_PASSWORD = ""

INSERT_COUNT =   100_000
UPDATE_COUNT =    10_000
DELETE_COUNT =     1_000
START_OID    = 3_000_001   # well above existing max
CHUNK_SIZE   =     5_000   # rows per INSERT statement inside the single transaction

STATUSES = ["pending", "processing", "completed", "shipped", "cancelled"]

def connect(autocommit=True):
    return pymysql.connect(
        host=STARDATA_HOST, port=STARDATA_PORT,
        user=STARDATA_USER, password=STARDATA_PASSWORD,
        database="cache_testing",
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=autocommit,
        connect_timeout=15,
        read_timeout=1800,
        write_timeout=1800,
    )

def ts():
    return datetime.datetime.now().strftime("%H:%M:%S")

def fmt(s):
    return f"{s:.3f}s"

def divider(label):
    print(f"\n{'═'*65}")
    print(f"  {label}")
    print(f"{'═'*65}")

# ── Baseline ──────────────────────────────────────────────────────────────────
conn = connect(autocommit=True)
cur  = conn.cursor()
cur.execute("SELECT COUNT(*) AS cnt, MAX(order_id) AS max_oid FROM orders")
baseline = cur.fetchone()
cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.orders")
ice_baseline = cur.fetchone()["cnt"]

print(f"\n{'═'*65}")
print(f"  LHS Orders Load Test — {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"  Source baseline : {baseline['cnt']:,} rows  max_order_id={baseline['max_oid']}")
print(f"  Iceberg baseline: {ice_baseline:,} rows")
print(f"  Operations      : INSERT {INSERT_COUNT:,} | UPDATE {UPDATE_COUNT:,} | DELETE {DELETE_COUNT:,}")
print(f"{'═'*65}")
conn.close()

# ─────────────────────────────────────────────────────────────────────────────
# TX 1 — single INSERT of 1,000,000 rows + COMMIT
# ─────────────────────────────────────────────────────────────────────────────
divider(f"TX 1 — INSERT {INSERT_COUNT:,} rows as single transaction "
        f"({CHUNK_SIZE:,} rows/statement, one COMMIT at end)")

conn_tx1 = connect(autocommit=False)
cur_tx1  = conn_tx1.cursor()
tx1_start = time.perf_counter()
print(f"  [{ts()}] BEGIN TX 1  (sending {INSERT_COUNT//CHUNK_SIZE} INSERT statements before COMMIT)")

for chunk_start in range(0, INSERT_COUNT, CHUNK_SIZE):
    rows = []
    for j in range(CHUNK_SIZE):
        oid    = START_OID + chunk_start + j
        cid    = random.randint(200_001, 300_000)
        status = random.choice(STATUSES)
        total  = round(random.uniform(5.0, 9999.99), 2)
        rows.append(f"({oid},{cid},'{status}',{total})")
    cur_tx1.execute(
        "INSERT INTO orders (order_id,customer_id,status,total) VALUES "
        + ",".join(rows)
    )
    done = chunk_start + CHUNK_SIZE
    if done % 20_000 == 0:
        print(f"  [{ts()}]  {done:>7,} / {INSERT_COUNT:,} rows staged in TX  "
              f"elapsed={fmt(time.perf_counter()-tx1_start)}")

exec_elapsed = time.perf_counter() - tx1_start
print(f"  [{ts()}] COMMITTING TX 1  (all {INSERT_COUNT:,} rows in one COMMIT) ...")
commit_start = time.perf_counter()
conn_tx1.commit()
commit_elapsed = time.perf_counter() - commit_start
tx1_elapsed = time.perf_counter() - tx1_start
conn_tx1.close()
tx1_wall = datetime.datetime.now().strftime("%H:%M:%S")

conn = connect(autocommit=True)
cur  = conn.cursor()
cur.execute(f"SELECT snap_id FROM orders WHERE order_id >= {START_OID} ORDER BY snap_id")
inserted_snap_ids = [r["snap_id"] for r in cur.fetchall()]

print(f"\n  ✔ TX 1 COMMITTED at {tx1_wall}")
print(f"    SQL execute time  : {fmt(exec_elapsed)}")
print(f"    COMMIT time       : {fmt(commit_elapsed)}")
print(f"    Total TX 1 time   : {fmt(tx1_elapsed)}  ({tx1_elapsed/60:.2f} min)")
print(f"    Throughput        : {INSERT_COUNT/tx1_elapsed:,.0f} rows/s")
print(f"    Rows in source    : {len(inserted_snap_ids):,}")

# ─────────────────────────────────────────────────────────────────────────────
# TX 2 — single UPDATE of 10,000 rows + COMMIT
# ─────────────────────────────────────────────────────────────────────────────
divider(f"TX 2 — UPDATE {UPDATE_COUNT:,} rows as single transaction "
        f"({CHUNK_SIZE:,} rows/statement, one COMMIT at end)")
update_snap_ids = random.sample(inserted_snap_ids, UPDATE_COUNT)

conn_tx2 = connect(autocommit=False)
cur_tx2  = conn_tx2.cursor()
tx2_start = time.perf_counter()
print(f"  [{ts()}] BEGIN TX 2  (sending {UPDATE_COUNT//CHUNK_SIZE} UPDATE statements before COMMIT)")

for i in range(0, UPDATE_COUNT, CHUNK_SIZE):
    chunk   = update_snap_ids[i:i+CHUNK_SIZE]
    id_list = ",".join(str(s) for s in chunk)
    cur_tx2.execute(f"""
        UPDATE orders
        SET status = 'completed', total = total * 1.1, updated_at = NOW()
        WHERE snap_id IN ({id_list})
    """)

exec_elapsed = time.perf_counter() - tx2_start
print(f"  [{ts()}] COMMITTING TX 2  (all {UPDATE_COUNT:,} updates in one COMMIT) ...")
commit_start = time.perf_counter()
conn_tx2.commit()
commit_elapsed = time.perf_counter() - commit_start
tx2_elapsed = time.perf_counter() - tx2_start
conn_tx2.close()
tx2_wall = datetime.datetime.now().strftime("%H:%M:%S")

print(f"\n  ✔ TX 2 COMMITTED at {tx2_wall}")
print(f"    SQL execute time  : {fmt(exec_elapsed)}")
print(f"    COMMIT time       : {fmt(commit_elapsed)}")
print(f"    Total TX 2 time   : {fmt(tx2_elapsed)}")
print(f"    Throughput        : {UPDATE_COUNT/tx2_elapsed:,.0f} rows/s")

# ─────────────────────────────────────────────────────────────────────────────
# TX 3 — single DELETE of 1,000 rows + COMMIT
# ─────────────────────────────────────────────────────────────────────────────
divider(f"TX 3 — DELETE {DELETE_COUNT:,} rows as single transaction "
        f"({CHUNK_SIZE:,} rows/statement, one COMMIT at end)")
remaining       = [s for s in inserted_snap_ids if s not in set(update_snap_ids)]
delete_snap_ids = random.sample(remaining, DELETE_COUNT)

conn_tx3 = connect(autocommit=False)
cur_tx3  = conn_tx3.cursor()
tx3_start = time.perf_counter()
print(f"  [{ts()}] BEGIN TX 3  (sending {max(1,DELETE_COUNT//CHUNK_SIZE)} DELETE statement(s) before COMMIT)")

for i in range(0, DELETE_COUNT, CHUNK_SIZE):
    chunk   = delete_snap_ids[i:i+CHUNK_SIZE]
    id_list = ",".join(str(s) for s in chunk)
    cur_tx3.execute(f"DELETE FROM orders WHERE snap_id IN ({id_list})")

exec_elapsed = time.perf_counter() - tx3_start
print(f"  [{ts()}] COMMITTING TX 3  (all {DELETE_COUNT:,} deletes in one COMMIT) ...")
commit_start = time.perf_counter()
conn_tx3.commit()
commit_elapsed = time.perf_counter() - commit_start
tx3_elapsed = time.perf_counter() - tx3_start
conn_tx3.close()
tx3_wall = datetime.datetime.now().strftime("%H:%M:%S")

print(f"\n  ✔ TX 3 COMMITTED at {tx3_wall}")
print(f"    SQL execute time  : {fmt(exec_elapsed)}")
print(f"    COMMIT time       : {fmt(commit_elapsed)}")
print(f"    Total TX 3 time   : {fmt(tx3_elapsed)}")
print(f"    Throughput        : {DELETE_COUNT/tx3_elapsed:,.0f} rows/s")

# ── DML Summary ───────────────────────────────────────────────────────────────
cur.execute("SELECT COUNT(*) AS cnt FROM orders")
src_count = cur.fetchone()["cnt"]
divider("DML TIMING SUMMARY")
print(f"  TX1 INSERT {INSERT_COUNT:,} rows : {fmt(tx1_elapsed):>12}  ({INSERT_COUNT/tx1_elapsed:>9,.0f} rows/s)  @ {tx1_wall}")
print(f"  TX2 UPDATE {UPDATE_COUNT:,}  rows : {fmt(tx2_elapsed):>12}  ({UPDATE_COUNT/tx2_elapsed:>9,.0f} rows/s)  @ {tx2_wall}")
print(f"  TX3 DELETE {DELETE_COUNT:,}   rows : {fmt(tx3_elapsed):>12}  ({DELETE_COUNT/tx3_elapsed:>9,.0f} rows/s)  @ {tx3_wall}")
print(f"  {'─'*55}")
print(f"  TOTAL DML          : {fmt(tx1_elapsed+tx2_elapsed+tx3_elapsed)}")
print(f"  Source row count   : {src_count:,}  (expected {baseline['cnt']+INSERT_COUNT-DELETE_COUNT:,})")

# ── Poll Iceberg ──────────────────────────────────────────────────────────────
sample_upd = update_snap_ids[0]
sample_del = delete_snap_ids[0]
divider("ICEBERG SYNC POLL (every 5s, max 15 min)")
print(f"  {'TIME':<10} {'ICEBERG':>12} {'SOURCE':>12} {'DELTA':>10}  {'UPD_STATUS':<15} {'DEL_GONE':<10} ELAPSED")
print(f"  {'─'*75}")

poll_start = time.time()
synced = False

while True:
    elapsed = time.time() - poll_start
    if elapsed > 900:
        print(f"\n  ⚠️  Timeout after 15 min")
        break

    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.orders")
    ice_count = cur.fetchone()["cnt"]
    delta = ice_count - src_count

    cur.execute(f"SELECT status FROM stardata_iceberg.cache_testing_iceberg.orders WHERE snap_id={sample_upd}")
    upd_row    = cur.fetchone()
    upd_status = upd_row["status"] if upd_row else "—not yet—"

    cur.execute(f"SELECT COUNT(*) AS c FROM stardata_iceberg.cache_testing_iceberg.orders WHERE snap_id={sample_del}")
    del_gone = cur.fetchone()["c"] == 0

    print(f"  {ts():<10} {ice_count:>12,} {src_count:>12,} {delta:>+10,}  {upd_status:<15} {str(del_gone):<10} +{elapsed:.0f}s")

    if ice_count == src_count and upd_status == "completed" and del_gone:
        sync_lag = time.time() - poll_start
        print(f"\n  ✅ FULLY SYNCED")
        print(f"     Iceberg rows  : {ice_count:,} ✔")
        print(f"     Sample update : status='{upd_status}' ✔")
        print(f"     Sample delete : gone={del_gone} ✔")
        print(f"     Sync lag      : {sync_lag:.1f}s after last DML commit")
        synced = True
        break

    time.sleep(5)

if not synced:
    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.orders")
    final = cur.fetchone()["cnt"]
    print(f"\n  Final: Iceberg={final:,}  Source={src_count:,}  Delta={final-src_count:+,}")

cur.close()
conn.close()
print(f"\n{'═'*65}")
print(f"  Test finished at {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"{'═'*65}\n")
