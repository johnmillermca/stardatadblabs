#!/usr/bin/env python3
"""
orders_insert_10k.py
====================
Insert 10,000 rows into cache_testing.orders (single INSERT statement,
autocommit=True) and poll stardata_iceberg.cache_testing_iceberg.orders
every 5 s until the row count matches — measuring the end-to-end sync lag.

Run from any node with access to stardata-fe.prod.svc.cluster.local:9030:
    python3 orders_insert_10k.py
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

INSERT_COUNT = 10_000
# Start order_id well above existing data to avoid PK collisions on re-runs.
# The lhs_orders_load_test uses START_OID=3_000_001; we start below that range.
START_OID    = 2_000_001

STATUSES = ["pending", "processing", "completed", "shipped", "cancelled"]


def connect(autocommit=True):
    return pymysql.connect(
        host=STARDATA_HOST,
        port=STARDATA_PORT,
        user=STARDATA_USER,
        password=STARDATA_PASSWORD,
        database="cache_testing",
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=autocommit,
        connect_timeout=15,
        read_timeout=600,
        write_timeout=600,
    )


def ts():
    return datetime.datetime.now().strftime("%H:%M:%S")


conn = connect()
cur  = conn.cursor()

# ── Baseline ──────────────────────────────────────────────────────────────────
cur.execute("SELECT COUNT(*) AS cnt, MAX(order_id) AS max_oid FROM orders")
src_baseline = cur.fetchone()
cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.orders")
ice_baseline = cur.fetchone()["cnt"]

print(f"\n{'═'*62}")
print(f"  Orders Insert 10k — {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"  Source  baseline : {src_baseline['cnt']:>10,} rows  (max order_id={src_baseline['max_oid']})")
print(f"  Iceberg baseline : {ice_baseline:>10,} rows")
print(f"  Inserting        : {INSERT_COUNT:>10,} rows  (order_id {START_OID:,} → {START_OID+INSERT_COUNT-1:,})")
print(f"{'═'*62}")

# ── Build 10,000-row VALUES list ───────────────────────────────────────────────
rows = []
for j in range(INSERT_COUNT):
    oid    = START_OID + j
    cid    = random.randint(200_001, 300_000)
    status = random.choice(STATUSES)
    total  = round(random.uniform(5.0, 9_999.99), 2)
    rows.append(f"({oid},{cid},'{status}',{total})")

sql = (
    "INSERT INTO orders (order_id, customer_id, status, total) VALUES "
    + ",".join(rows)
)

# ── Execute INSERT ─────────────────────────────────────────────────────────────
print(f"\n  [{ts()}] Executing INSERT of {INSERT_COUNT:,} rows ...")
t_insert = time.perf_counter()
cur.execute(sql)
insert_elapsed = time.perf_counter() - t_insert
insert_wall    = datetime.datetime.now().strftime("%H:%M:%S")

cur.execute("SELECT COUNT(*) AS cnt FROM orders")
src_after = cur.fetchone()["cnt"]

print(f"  [{ts()}] INSERT complete")
print(f"    Time      : {insert_elapsed:.3f}s")
print(f"    Throughput: {INSERT_COUNT/insert_elapsed:,.0f} rows/s")
print(f"    Source now: {src_after:,} rows (+{src_after - src_baseline['cnt']:,})")
print(f"    Committed : {insert_wall}")

# ── Poll Iceberg until synced ─────────────────────────────────────────────────
target     = src_after
poll_start = time.time()
print(f"\n  {'TIME':<10} {'ICEBERG':>12} {'SOURCE':>12} {'DELTA':>8}  ELAPSED")
print(f"  {'─'*55}")

while True:
    elapsed = time.time() - poll_start
    if elapsed > 600:
        print(f"\n  ⚠️  Timeout after 10 min — sync incomplete")
        break

    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.orders")
    ice_count = cur.fetchone()["cnt"]
    delta     = ice_count - target

    print(f"  {ts():<10} {ice_count:>12,} {target:>12,} {delta:>+8,}  +{elapsed:.0f}s")

    if ice_count == target:
        sync_lag = time.time() - poll_start
        print(f"\n  ✅ FULLY SYNCED")
        print(f"     Iceberg rows  : {ice_count:,} ✔  (matches source)")
        print(f"     INSERT time   : {insert_elapsed:.3f}s  ({INSERT_COUNT/insert_elapsed:,.0f} rows/s)")
        print(f"     Sync lag      : {sync_lag:.1f}s after INSERT")
        print(f"     Total e2e     : {insert_elapsed + sync_lag:.1f}s")
        break

    time.sleep(5)
else:
    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.orders")
    final = cur.fetchone()["cnt"]
    print(f"\n  Final: Iceberg={final:,}  Source={target:,}  Delta={final-target:+,}")

cur.close()
conn.close()
print(f"\n{'═'*62}")
print(f"  Test finished at {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"{'═'*62}\n")
