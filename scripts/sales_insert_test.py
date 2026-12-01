#!/usr/bin/env python3
"""
sales_insert_test.py — Insert 5000 rows into cache_testing.sales
and measure how fast lhs-sync propagates them to Iceberg.
"""
import pymysql, pymysql.cursors, random, time, datetime

STARDATA_HOST = "stardata-fe.prod.svc.cluster.local"
STARDATA_PORT = 9030
STARDATA_USER = "root"
STARDATA_PASSWORD = ""

REGIONS   = ["APAC","EMEA","AMER","LATAM","ANZ"]
STATUSES  = ["completed","pending","refunded","processing"]
START_SID = 10_001   # well above existing max (1000)
INSERT_COUNT = 5_000

def connect(autocommit=True):
    return pymysql.connect(
        host=STARDATA_HOST, port=STARDATA_PORT,
        user=STARDATA_USER, password=STARDATA_PASSWORD,
        database="cache_testing",
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=autocommit,
        connect_timeout=15, read_timeout=300, write_timeout=300,
    )

def ts(): return datetime.datetime.now().strftime("%H:%M:%S")

conn = connect()
cur  = conn.cursor()

# ── Baseline ──────────────────────────────────────────────────────────────────
cur.execute("SELECT COUNT(*) AS cnt FROM sales")
src_before = cur.fetchone()["cnt"]
cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.sales")
ice_before = cur.fetchone()["cnt"]
print(f"\n{'═'*60}")
print(f"  Sales Sync Speed Test — {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"  Source baseline : {src_before:,} rows")
print(f"  Iceberg baseline: {ice_before:,} rows")
print(f"{'═'*60}")

# ── Build 5000-row VALUES list ────────────────────────────────────────────────
rows = []
for j in range(INSERT_COUNT):
    sid   = START_SID + j
    oid   = random.randint(1_000_001, 1_100_000)
    cid   = random.randint(200_001,   300_000)
    pid   = random.randint(1,         500)
    qty   = random.randint(1, 20)
    price = round(random.uniform(5.0, 999.99), 2)
    total = round(qty * price, 2)
    region = random.choice(REGIONS)
    status = random.choice(STATUSES)
    rows.append(f"({sid},{oid},{cid},{pid},{qty},{price},{total},'{region}','{status}')")

sql = ("INSERT INTO sales "
       "(sale_id,order_id,customer_id,product_id,quantity,unit_price,total_amount,region,status) "
       "VALUES " + ",".join(rows))

# ── Execute INSERT ─────────────────────────────────────────────────────────────
print(f"\n  [{ts()}] Executing INSERT of {INSERT_COUNT:,} rows ...")
t_insert = time.perf_counter()
cur.execute(sql)
insert_elapsed = time.perf_counter() - t_insert
insert_wall = datetime.datetime.now().strftime("%H:%M:%S")

cur.execute("SELECT COUNT(*) AS cnt FROM sales")
src_after = cur.fetchone()["cnt"]

print(f"  [{ts()}] INSERT complete")
print(f"    Time      : {insert_elapsed:.3f}s")
print(f"    Throughput: {INSERT_COUNT/insert_elapsed:,.0f} rows/s")
print(f"    Source now: {src_after:,} rows (+{src_after-src_before:,})")
print(f"    Committed : {insert_wall}")

# ── Poll Iceberg until synced ─────────────────────────────────────────────────
target = src_after
print(f"\n  {'TIME':<10} {'ICEBERG':>10} {'SOURCE':>10} {'DELTA':>8}  ELAPSED")
print(f"  {'─'*52}")

poll_start = time.time()
while True:
    elapsed = time.time() - poll_start
    if elapsed > 300:
        print(f"\n  ⚠️  Timeout after 5 min")
        break
    cur.execute("SELECT COUNT(*) AS cnt FROM stardata_iceberg.cache_testing_iceberg.sales")
    ice = cur.fetchone()["cnt"]
    delta = ice - target
    print(f"  {ts():<10} {ice:>10,} {target:>10,} {delta:>+8,}  +{elapsed:.0f}s")
    if ice == target:
        sync_lag = time.time() - poll_start
        print(f"\n  ✅ SYNCED in {sync_lag:.1f}s after INSERT committed")
        print(f"     DML time   : {insert_elapsed:.3f}s  ({INSERT_COUNT/insert_elapsed:,.0f} rows/s)")
        print(f"     Sync lag   : {sync_lag:.1f}s")
        print(f"     Total e2e  : {insert_elapsed+sync_lag:.1f}s")
        break
    time.sleep(5)

cur.close()
conn.close()
print(f"\n{'═'*60}\n")
