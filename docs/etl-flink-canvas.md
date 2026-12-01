# Flink ETL Canvas — User Guide

> **URL:** `https://stardata.stardatadb.com/etl-flink.html#canvas`

---

## Contents

1. [Canvas Basics](#canvas-basics)
2. [Use Cases](#use-cases)
   - [UC-1 Mirror a CDC table into Doris (simplest possible pipeline)](#uc-1-mirror-a-cdc-table-into-doris)
   - [UC-2 Clean and validate orders before landing](#uc-2-clean-and-validate-orders-before-landing)
   - [UC-3 Enrich orders with customer name and email](#uc-3-enrich-orders-with-customer-name-and-email)
   - [UC-4 Per-minute revenue dashboard](#uc-4-per-minute-revenue-dashboard)
   - [UC-5 Top-5 customers by spend (live leaderboard)](#uc-5-top-5-customers-by-spend-live-leaderboard)
   - [UC-6 Order + payment reconciliation](#uc-6-order--payment-reconciliation)
   - [UC-7 7-day moving average order value per customer](#uc-7-7-day-moving-average-order-value-per-customer)
   - [UC-8 Multi-source union audit log](#uc-8-multi-source-union-audit-log)
   - [UC-9 PII masking with a UDF](#uc-9-pii-masking-with-a-udf)
   - [UC-10 Landing files from S3 into Doris](#uc-10-landing-files-from-s3-into-doris)
3. [How a Job is Submitted](#how-a-job-is-submitted)
4. [Opening and Editing an Existing Job](#opening-and-editing-an-existing-job)
5. [Lifecycle Reference](#lifecycle-reference)
6. [Block Type Quick Reference](#block-type-quick-reference)

---

## Canvas Basics

### Adding blocks
- Click any category in the left palette (**Sources**, **Transforms**, **Joins**, **Windows**, **Quality**, **Targets**, **More**) to open a flyout, then:
  - **Click** a block to place it at a random position, or
  - **Drag** a block from the flyout and drop it at the exact position you want.

### Connecting blocks
1. Hover a block — the **`→`** arrow button appears on its right edge.
2. **Drag** from the `→` button to the **`●`** input port on the left edge of another block, then release.
   - Or **click** the `→` once — the cursor turns to a crosshair and a wire follows your mouse — then click the `●` port on the destination block.
3. A bezier wire is drawn. Wires from CDC / Catalog sources are **dashed blue** and labelled **"updating"** — this means the stream carries both inserts and updates. All other wires are solid grey (insert-only).

> **Source nodes** (`CDC Source`, `Catalog Source`, `File Source`, `Test Data`) have no input port — they can only be connected *from*.  
> **Target nodes** (`Doris Upsert`, `Doris Append`, `Rejects`) have no output port.

### Keyboard / toolbar
| Action | How |
|--------|-----|
| Undo | **↩ Undo** button (top-left) or `Ctrl+Z` |
| Delete block | Select it → **Delete** in the right panel |
| Rename block | Select it → edit the **Name** field in the right panel |
| Generated SQL | Bottom tab → **Flink SQL** |
| Column schema | Select a block → bottom tab → **Columns** |
| Live preview | Bottom tab → **Preview** → pick block → **Run preview** |

### Auto-save
The canvas saves to **`localStorage`** on every change. Reloading the page restores the last session automatically.

---

## Use Cases

Each use case is based on the real source tables available on this platform:  
**Oracle `CACHE_TESTING`** — `ORDERS`, `CUSTOMERS`, `PRODUCTS`, `PAYMENTS`

---

### UC-1 Mirror a CDC table into Doris

**Goal:** Keep a Doris table as a live 1:1 mirror of an Oracle source table. Every insert, update and delete in Oracle appears in Doris within seconds.

**When to use:** ODS (Operational Data Store) layer, raw landing zone, feeding downstream pipelines.

**Canvas:**
```
[CDC Source: ORDERS] ──────────────────────► [Doris Upsert: ODS_CACHING.orders]
```

**Configuration:**

| Block | Field | Value |
|-------|-------|-------|
| CDC Source | Database type | Oracle |
| CDC Source | Connection | `oracle_cache_testing` |
| CDC Source | Table | `CACHE_TESTING.ORDERS` |
| CDC Source | Primary key | `ORDER_ID` (auto-filled) |
| CDC Source | Event time | `ORDER_DATE`, watermark `2 s` |
| Doris Upsert | Table | `ODS_CACHING.orders` |
| Doris Upsert | Key | `ORDER_ID` |
| Doris Upsert | Exactly-once | ✅ |

**Generated SQL (key parts):**
```sql
CREATE TABLE `src_1` (
  `ORDER_ID`     BIGINT,
  `CUSTOMER_ID`  INT,
  `STATUS`       VARCHAR,
  `TOTAL_AMOUNT` DECIMAL(18,2),
  `ORDER_DATE`   TIMESTAMP(3),
  ...
  PRIMARY KEY (`ORDER_ID`) NOT ENFORCED,
  WATERMARK FOR `ORDER_DATE` AS `ORDER_DATE` - INTERVAL '2' SECOND
) WITH (
  'connector'     = 'oracle-cdc',
  'hostname'      = 'oracle-xe.prod.svc.cluster.local',
  'database-name' = 'XE',
  'schema-name'   = 'CACHE_TESTING',
  'table-name'    = 'ORDERS',
  'password'      = '${ORACLE_PASS}',
  ...
);

INSERT INTO `ODS_CACHING.orders`
SELECT * FROM `src_1`;
```

**Rules to remember:**
- The CDC wire is **updating** — it carries inserts, updates *and* deletes. The target **must** be **Doris Upsert**, never Append. Validate will catch this.
- Do not chain a **Running Calc** or **Pattern** directly after CDC — those require insert-only input. Use a **Deduplicate** block first.

---

### UC-2 Clean and validate orders before landing

**Goal:** Filter out bad rows, enforce data quality rules, and route failures to a dedicated rejects table — all before writing to Doris.

**When to use:** Any pipeline where source data may be dirty (cancelled orders, zero-amount records, missing countries).

**Canvas:**
```
[CDC Source: ORDERS]
  └──► [Filter: active orders only]
         └──► [Quality Rules: amount & country checks]
                ├──► [Doris Upsert: ODS_CACHING.orders]
                └──► [Rejects: ODS_CACHING.orders_rejects]
```

**Configuration:**

**Filter block** — Keep rows where:
```sql
TOTAL_AMOUNT > 0 AND STATUS != 'CANCELLED'
```
Enable **Send other rows to a rejects table**, reason: `failed_filter`

**Quality Rules block** — Rules:
```
amount_positive:  TOTAL_AMOUNT > 0
valid_country:    SHIPPING_COUNTRY IS NOT NULL
valid_payment:    PAYMENT_METHOD IN ('CREDIT_CARD','DEBIT_CARD','PAYPAL','BANK_TRANSFER')
not_future_order: ORDER_DATE <= NOW()
```
Rejects table: `ODS_CACHING.orders_rejects` — enable **Create if missing**

**What lands where:**
| Row | Destination |
|-----|-------------|
| Passes filter + all quality rules | `ODS_CACHING.orders` |
| Fails filter condition | Rejects with reason `failed_filter` |
| Passes filter, fails a quality rule | Rejects with the rule name as reason |

**Tip:** Click the **Preview** bottom tab on the Rejects block after the pipeline is running. You'll see exactly which rows failed and which rule name triggered the rejection.

---

### UC-3 Enrich orders with customer name and email

**Goal:** Add `FIRST_NAME`, `LAST_NAME` and `EMAIL` from the customers dimension table to every order row, so downstream dashboards don't need a join.

**When to use:** Denormalization for analytics, feeding a search index, building notification pipelines.

**Canvas:**
```
[CDC Source: ORDERS]
  └──► [Lookup: ODS_CACHING.customers]
         └──► [Columns: full_name computed]
                └──► [Doris Upsert: ODS_CACHING.orders_enriched]
```

**Configuration:**

**Lookup block:**
| Field | Value |
|-------|-------|
| Lookup table | `ODS_CACHING.customers` |
| Match | `CUSTOMER_ID = CUSTOMER_ID` |
| Add columns | `FIRST_NAME`, `LAST_NAME`, `EMAIL` |
| No match | Keep the row (LEFT JOIN) |
| Cache | Partial · 10 min |
| Async | ✅ (parallel lookups) |

**Columns block** — Expressions:
```sql
CONCAT(FIRST_NAME, ' ', LAST_NAME) AS full_name
UPPER(SHIPPING_CITY) AS city_upper
```

**Why Lookup and not Stream Join?**  
The customers table is a slowly-changing dimension — it doesn't stream events. Lookup uses an async cache to fetch the latest customer record from Doris for each order row without needing to hold two streams in state. Stream Join is for two active event streams (e.g. orders + payments arriving simultaneously).

**Why async cache?**  
Without async, each order waits for the customer lookup to return before the next row is processed. With async + partial cache (10 min TTL), multiple lookups run in parallel and the most-fetched customers are served from memory.

---

### UC-4 Per-minute revenue dashboard

**Goal:** Compute total revenue, order count, min/max order value and average discount for every 1-minute time window, by country. Feed a live Grafana dashboard.

**When to use:** Real-time KPI dashboards, alerting on revenue drops, feeding BI tools.

**Canvas:**
```
[CDC Source: ORDERS]
  └──► [Filter: STATUS != 'CANCELLED']
         └──► [Window Aggregate: tumble 1 min by country]
                └──► [Doris Append: ODS_CACHING.orders_1m]
```

**Configuration:**

**Window Aggregate block:**
| Field | Value |
|-------|-------|
| Window type | Tumble |
| Size | `1 minute` |
| Group by | `SHIPPING_COUNTRY` |
| Outputs | see below |

```
COUNT(*) AS order_count
SUM(TOTAL_AMOUNT) AS revenue
MIN(TOTAL_AMOUNT) AS min_order
MAX(TOTAL_AMOUNT) AS max_order
AVG(DISCOUNT_AMOUNT) AS avg_discount
```

**Target:** Doris **Append** (window results are always new rows — not updates)

**Generated SQL (key part):**
```sql
CREATE VIEW `agg_1` AS
SELECT
  SHIPPING_COUNTRY,
  COUNT(*)             AS order_count,
  SUM(TOTAL_AMOUNT)    AS revenue,
  MIN(TOTAL_AMOUNT)    AS min_order,
  MAX(TOTAL_AMOUNT)    AS max_order,
  AVG(DISCOUNT_AMOUNT) AS avg_discount,
  window_start,
  window_end
FROM TABLE(
  TUMBLE(TABLE `flt_1`, DESCRIPTOR(ORDER_DATE), INTERVAL '1' MINUTE)
)
GROUP BY SHIPPING_COUNTRY, window_start, window_end;
```

**Window type guide:**

| Type | Description | Use when |
|------|-------------|----------|
| **Tumble** | Fixed non-overlapping windows (e.g. every 1 min) | Minute/hour/day totals |
| **Hop** | Sliding windows (size + slide, can overlap) | "Last 5 min updated every 1 min" |
| **Cumulate** | Grows from start of period, resets on period boundary | "Running total this hour, updated every minute" |
| **Session** | Closes after a gap in events | User session analysis |

---

### UC-5 Top-5 customers by spend (live leaderboard)

**Goal:** Maintain a continuously-updated leaderboard of the top 5 customers by total spend. Each time the ranking changes, Doris is updated.

**When to use:** Leaderboards, fraud top-N alerts, most-active sellers/buyers.

**Canvas:**
```
[CDC Source: ORDERS]
  └──► [Filter: STATUS = 'COMPLETED']
         └──► [Group Aggregate: total spend per customer]
                └──► [Top-N: top 5 by revenue]
                       └──► [Doris Upsert: ODS_CACHING.top_customers]
```

**Configuration:**

**Group Aggregate block:**
| Field | Value |
|-------|-------|
| Group by | `CUSTOMER_ID` |
| Outputs | `SUM(TOTAL_AMOUNT) AS total_spend` |

This block outputs an **updating** stream — every new order re-emits the updated total for that customer.

**Top-N block:**
| Field | Value |
|-------|-------|
| Partition by | *(leave empty — global ranking)* |
| Order by | `total_spend DESC` |
| N | `5` |

**Target:** Doris **Upsert** (rankings change — rows are updated, not appended)

**Important:** Top-N over an updating input (Group Aggregate) produces an updating output. The Validate step will error if you connect this to a Doris Append target.

**Generated SQL (key part):**
```sql
-- Running totals
CREATE VIEW `gagg_1` AS
SELECT CUSTOMER_ID, SUM(TOTAL_AMOUNT) AS total_spend
FROM `flt_1`
GROUP BY CUSTOMER_ID;

-- Top-5
CREATE VIEW `topn_1` AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (ORDER BY total_spend DESC) AS rn
  FROM `gagg_1`
) WHERE rn <= 5;
```

---

### UC-6 Order + payment reconciliation

**Goal:** Join each order with its corresponding payment to detect orders that were paid, partially paid, or not paid within 10 minutes.

**When to use:** Finance reconciliation, detecting stuck transactions, payment gateway monitoring.

**Canvas:**
```
[CDC Source: ORDERS]   ─┐
                          └──► [Interval Join: ORDER_ID match, ±10 min]
[CDC Source: PAYMENTS] ─┘        └──► [Columns: payment_status derived]
                                         └──► [Doris Upsert: ODS_CACHING.order_payments]
```

**Configuration:**

**Interval Join block:**
| Field | Value |
|-------|-------|
| Condition | `left.ORDER_ID = right.ORDER_ID` |
| Time range | `left.ORDER_DATE BETWEEN right.PAID_AT - INTERVAL '10' MINUTE AND right.PAID_AT + INTERVAL '10' MINUTE` |

**Columns block** — derive payment status:
```sql
CASE
  WHEN right.AMOUNT >= left.TOTAL_AMOUNT THEN 'FULLY_PAID'
  WHEN right.AMOUNT > 0 THEN 'PARTIALLY_PAID'
  ELSE 'UNPAID'
END AS payment_status
```

**Why Interval Join and not Stream Join?**

| | Stream Join | Interval Join |
|---|---|---|
| State | Grows indefinitely (needs TTL) | Bounded by the time range |
| Match condition | Any join condition | Must include a time-bound predicate |
| Input type | Insert-only or updating | Insert-only only |
| Use when | No natural time bound | Events naturally correlate within a time window |

> **Note:** Both inputs to an Interval Join must be insert-only. If you use a CDC source, add a **Deduplicate** block first (key: `ORDER_ID` / `PAYMENT_ID`, keep: Last row) to convert the updating CDC stream to insert-only.

---

### UC-7 7-day moving average order value per customer

**Goal:** For each order, compute the customer's average order value over their last 7 orders using a running OVER window.

**When to use:** Personalisation signals, anomaly detection ("this order is 3× higher than their average"), dynamic pricing.

**Canvas:**
```
[CDC Source: ORDERS]
  └──► [Deduplicate: ORDER_ID, last row]
         └──► [Running Calc: 7-row moving avg]
                └──► [Doris Append: ODS_CACHING.orders_with_avg]
```

**Why Deduplicate first?**  
Running Calc (`OVER` expressions) requires insert-only input. CDC sources emit updates — Deduplicate converts the stream to insert-only by keeping the latest version of each `ORDER_ID`.

**Running Calc block** — OVER expressions:
```sql
AVG(TOTAL_AMOUNT) OVER (
  PARTITION BY CUSTOMER_ID
  ORDER BY ORDER_DATE
  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
) AS avg_7_orders

MIN(TOTAL_AMOUNT) OVER (
  PARTITION BY CUSTOMER_ID
  ORDER BY ORDER_DATE
  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
) AS min_7_orders

MAX(TOTAL_AMOUNT) OVER (
  PARTITION BY CUSTOMER_ID
  ORDER BY ORDER_DATE
  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
) AS max_7_orders
```

**Target:** Doris **Append** (each order row gets a new row with its computed averages — no updates)

---

### UC-8 Multi-source union audit log

**Goal:** Collect every change across ORDERS, CUSTOMERS and PRODUCTS into a single audit log table with a `source_table` column.

**When to use:** Compliance audit trails, change data capture across multiple entities, event sourcing.

**Canvas:**
```
[CDC Source: ORDERS]    ─┐
[CDC Source: CUSTOMERS] ─┤──► [Custom SQL: add source_table col] ──► [Union ALL]
[CDC Source: PRODUCTS]  ─┘                                                └──► [Doris Append: ODS_CACHING.audit_log]
```

Build three separate `[CDC Source] → [Custom SQL]` chains, then connect all three to a Union block.

**Custom SQL for each source:**

For ORDERS:
```sql
SELECT
  CAST(ORDER_ID AS VARCHAR) AS record_id,
  'ORDERS' AS source_table,
  CAST(ORDER_DATE AS VARCHAR) AS event_time,
  CONCAT('status=', STATUS, ' amount=', CAST(TOTAL_AMOUNT AS VARCHAR)) AS summary
FROM {input}
```

For CUSTOMERS:
```sql
SELECT
  CAST(CUSTOMER_ID AS VARCHAR) AS record_id,
  'CUSTOMERS' AS source_table,
  CAST(CREATED_AT AS VARCHAR) AS event_time,
  CONCAT(FIRST_NAME, ' ', LAST_NAME, ' <', EMAIL, '>') AS summary
FROM {input}
```

**Union block:** Mode `UNION ALL` — connect all three Custom SQL blocks to its input port.

**Target:** Doris **Append** — audit logs are never updated, only appended.

> **Tip:** The `{input}` placeholder in Custom SQL is automatically replaced with the upstream block's view name when SQL is generated. Use it whenever you need to reference the previous block's output.

---

### UC-9 PII masking with a UDF

**Goal:** Mask customer email addresses before they land in Doris, using a registered Java UDF.

**When to use:** GDPR / data privacy requirements, sharing data with less-trusted consumers, analytics environments that shouldn't see real PII.

**Canvas:**
```
[CDC Source: CUSTOMERS]
  └──► [Function: mask_pii on EMAIL]
         └──► [Doris Upsert: ODS_CACHING.customers_masked]
```

**Function block:**
| Field | Value |
|-------|-------|
| Function | `mask_pii (java)` |
| Input column | `EMAIL` |

The UDF transforms `john.doe@example.com` → `j***@e***.com` (or similar masking logic defined in the registered function).

**When you need multiple columns masked** — chain two Function blocks:
```
[CDC Source: CUSTOMERS]
  └──► [Function: mask_pii on EMAIL]
         └──► [Function: mask_pii on PHONE]
                └──► [Doris Upsert]
```

**Alternative using Columns block** (if no UDF is registered):
```sql
REGEXP_REPLACE(EMAIL, '(.)(.*)(@)', '$1***$3') AS EMAIL
CONCAT(SUBSTRING(PHONE, 1, 3), '****', SUBSTRING(PHONE, -2)) AS PHONE
```

---

### UC-10 Landing files from S3 into Doris

**Goal:** Continuously watch an S3 path for new CSV files and load them into Doris as they arrive — no manual triggers.

**When to use:** Ingesting data from upstream systems that drop files (exports, third-party data feeds, batch uploads).

**Canvas:**
```
[File Source: s3://xdatatoiceberg1/landing/]
  └──► [Filter: skip empty rows]
         └──► [Quality Rules: schema checks]
                ├──► [Doris Append: ODS_CACHING.file_landing]
                └──► [Rejects: ODS_CACHING.file_landing_rejects]
```

**File Source block:**
| Field | Value |
|-------|-------|
| Path | `s3://xdatatoiceberg1/landing/` |
| Format | `CSV` |
| Watch for new files | ✅ |

Flink monitors the path using the `filesystem` connector with continuous discovery. Any new `.csv` file dropped at that path is processed automatically.

**Quality Rules block** — schema validation:
```
has_id:     id IS NOT NULL
has_amount: value IS NOT NULL AND value > 0
```

**Target:** Doris **Append** — file landing is insert-only. Use Upsert only if the files contain updates to existing records with a stable key.

---

## How a Job is Submitted

### The full flow

```
Draft → Validate → Submit for review → PR created → In review → Approved → Start → Running
```

### Step by step

**1. Build the canvas** (Design tab)

Add blocks, connect them, configure each in the right panel. The canvas auto-saves to `localStorage` on every action — you will not lose work on reload.

**2. Validate** (left nav → Validate)

Click **Validate** to run all pre-flight checks:
- SQL compiles without errors
- Flink `EXPLAIN` passes
- Event time is configured on sources used by window blocks
- Updating streams connect only to Upsert targets
- Exactly-once is enabled
- State retention is set on joins

Fix any ❌ errors; ⚠ warnings are advisory. Click a result row to jump to the failing block.

**3. Preview** (left nav → Preview or bottom tab)

Pick any block and click **Run preview**. Rows stream live without writing to Doris. Verify filter conditions, window sizes and join keys here before submitting.

**4. Submit for review** (left nav → Submit for review)

Fill in the **Reviewer** and a **Note** (becomes the PR description). Three files are committed to git automatically:

| File | Contents |
|------|----------|
| `pipelines/<job-name>.json` | Full canvas state (nodes, edges, all config) |
| `flink/sql/<job-name>.sql` | Generated Flink SQL |
| `deploy/<job-name>.yaml` | FlinkDeployment Kubernetes manifest |

Click **Submit** → GitHub PR is opened → canvas resets to blank → job appears in History as `In review`.

**5. Approval** (GitHub)

Reviewer merges the PR → job state becomes **Approved**.

**6. Start** (Run & Monitor → Start)

Choose where CDC sources begin reading:

| Option | Use when |
|--------|----------|
| **Full snapshot, then changes** | First run — loads all existing rows, then streams changes |
| **Changes only, from now** | Only new events going forward |
| **Changes from a point in time** | Replay from a specific timestamp |
| **Changes from a log position** | You have a binlog / SCN / GTID coordinate |

Click **Start** → Flink Operator picks up the FlinkDeployment YAML → job transitions to **Running**.

---

## Opening and Editing an Existing Job

### Current session (same browser)

The canvas **auto-restores** from `localStorage` on page load. It will be exactly as you left it.

### After submission

After clicking **Submit**, the canvas resets. Navigate to **History** (left nav) — your submitted pipelines are listed with their state, reviewer and timestamp.

A **Load** button (coming soon) will re-import the canvas JSON back into the editor. Until then:

1. Open `pipelines/<job-name>.json` from the git repository
2. Paste into the browser console:
   ```js
   var s = /* paste JSON object here */;
   nodes = s.nodes; edges = s.edges; nodeSeq = s.nodeSeq;
   document.getElementById('job-name').value = s.jobName;
   renderCanvas();
   ```
3. Make changes on the canvas
4. Submit for review again — a new PR is created with version `n+1`

### Deploying a changed job

When a new version is approved and the original job is still running (left nav → **Deploy version N**):

| Option | Use when |
|--------|----------|
| **Keep other state, start this block empty** | Partial change — Flink restores savepoint and drops only incompatible state |
| **Start fresh from latest data** | Breaking change — all windows start empty |
| **Reprocess from a point in time** | Breaking change where history matters |

---

## Lifecycle Reference

```
Draft
  └─ Validate ─────────────────────────────► fix errors / warnings
  └─ Submit for review ────────────────────► PR opened in GitHub
       └─ In review
            └─ Approved ─────────────────────► ready to start
                 └─ Start (first time) ───────► Running
                       ├─ Stop (pause) ─────────► Paused
                       │    └─ Resume ──────────► Running
                       ├─ Deploy version N ─────► Running (new version)
                       ├─ Stop (drain) ─────────► Paused (clean)
                       └─ Stop and delete job ──► PR to remove deployment
```

---

## Block Type Quick Reference

| Category | Block | Key config | Output stream type |
|----------|-------|-----------|-------------------|
| Source | CDC Source | DB type, connection, table, PK, event time | Updating |
| Source | Catalog Source | Catalog, schema, table | Updating |
| Source | File Source | Path, format, watch | Insert-only |
| Source | Test Data | Rows/s, column schema | Insert-only |
| Transform | Filter | WHERE condition, optional rejects | Same as input |
| Transform | Columns | SQL expressions (aliases) | Same as input |
| Transform | Deduplicate | Key, first/last, order by | Insert-only |
| Transform | Top-N | Partition, order, N | Updating if input updating |
| Transform | Running Calc | OVER expressions | Insert-only (input must be) |
| Transform | Unnest | Array column, output name | Insert-only |
| Transform | Pattern | MATCH_RECOGNIZE SQL | Insert-only (input must be) |
| Transform | Union | UNION ALL / UNION | Same as inputs |
| Transform | Custom SQL | Free SQL, `{input}` placeholder | Same as input |
| Join | Lookup | Lookup table, match cols, cache | Same as input |
| Join | Stream Join | Join type, condition, state TTL | Insert-only |
| Join | Interval Join | Condition, time range | Insert-only |
| Join | Temporal Join | Dimension table, join key, event time | Insert-only |
| Join | Window Join | Window size, condition | Insert-only |
| Window | Window Aggregate | Tumble/Hop/Cumulate/Session, group by, outputs | Insert-only |
| Window | Group Aggregate | Group by, running outputs | Updating |
| Window | Window Top-N | Window, partition, order, N | Insert-only |
| Window | Window Dedup | Window, key, first/last | Insert-only |
| Quality | Quality Rules | Named SQL conditions, rejects table | Same as input |
| Quality | Rejects | Target Doris table | — (sink) |
| Target | Doris Upsert | Table, key columns, exactly-once | — (sink) |
| Target | Doris Append | Table, exactly-once | — (sink) |
| More | Function | UDF name, input column | Same as input |
| More | Model | Embedding model | Same as input |
| More | Vectorize | Text column, model, output column | Same as input |
| More | Subflow | Saved reusable group | Same as input |
| More | Note | Annotation text | — |
