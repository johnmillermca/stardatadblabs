# Flink ETL Canvas — User Guide

> **URL:** `https://stardata.stardatadb.com/etl-flink.html#canvas`

---

## Contents

1. [Canvas Basics](#canvas-basics)
2. [Use Cases](#use-cases) — all 30 ETL blocks covered across 14 scenarios
   - [UC-1  Mirror a CDC table into Doris](#uc-1-mirror-a-cdc-table-into-doris)
   - [UC-2  Clean and validate orders before landing](#uc-2-clean-and-validate-orders-before-landing)
   - [UC-3  Enrich orders with customer name and email](#uc-3-enrich-orders-with-customer-name-and-email)
   - [UC-4  Per-minute revenue dashboard](#uc-4-per-minute-revenue-dashboard)
   - [UC-5  Top-5 customers by spend (live leaderboard)](#uc-5-top-5-customers-by-spend-live-leaderboard)
   - [UC-6  Order + payment reconciliation](#uc-6-order--payment-reconciliation)
   - [UC-7  7-day moving average order value per customer](#uc-7-7-day-moving-average-order-value-per-customer)
   - [UC-8  Multi-source union audit log](#uc-8-multi-source-union-audit-log)
   - [UC-9  PII masking with a UDF](#uc-9-pii-masking-with-a-udf)
   - [UC-10 Landing files from S3 into Doris](#uc-10-landing-files-from-s3-into-doris)
   - [UC-11 Load testing + windowed top-N + windowed dedup](#uc-11-load-testing--windowed-top-n--windowed-dedup)
   - [UC-12 Flatten product tags + fraud pattern detection](#uc-12-flatten-product-tags--fraud-pattern-detection)
   - [UC-13 Exchange-rate enrichment and cross-stream joins](#uc-13-exchange-rate-enrichment-and-cross-stream-joins)
   - [UC-14 Product embeddings for semantic search (AI pipeline)](#uc-14-product-embeddings-for-semantic-search-ai-pipeline)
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

### UC-11 PostgreSQL CDC — customer churn early warning

**Goal:** Stream customer updates from PostgreSQL, detect customers who have not placed an order in 30 days using a Stream Join with TTL, and write flagged customers to a Doris churn-watch table.

**When to use:** Churn prediction feeds, CRM alerting, marketing suppression lists.

**Blocks introduced:** `PostgreSQL CDC Source`, `Stream Join`, `Catalog Source`, `Window Dedup`

**Canvas:**
```
[CDC Source: PG CUSTOMERS]  ─┐
                               └──► [Stream Join: left join orders, 30-day TTL]
[CDC Source: PG ORDERS]     ─┘        └──► [Filter: last_order IS NULL]
                                              └──► [Window Dedup: 1h, key=CUSTOMER_ID, keep last]
                                                     └──► [Doris Upsert: ODS_CACHING.churn_watch]
```

**Configuration:**

**CDC Source — Customers (PostgreSQL):**
| Field | Value |
|-------|-------|
| Database type | `PostgreSQL` |
| Connection | `pg_cache_testing` |
| Table | `CACHE_TESTING.CUSTOMERS` |
| Primary key | `CUSTOMER_ID` |
| Event time | `CREATED_AT`, watermark `5 s` |

**CDC Source — Orders (PostgreSQL):**
| Field | Value |
|-------|-------|
| Database type | `PostgreSQL` |
| Connection | `pg_cache_testing` |
| Table | `CACHE_TESTING.ORDERS` |
| Primary key | `ORDER_ID` |
| Event time | `ORDER_DATE`, watermark `5 s` |

**Stream Join block:**
| Field | Value |
|-------|-------|
| Join type | `LEFT` |
| Condition | `left.CUSTOMER_ID = right.CUSTOMER_ID` |
| State retention | `30 days` |

A LEFT join keeps all customers even when there is no matching order. `right.ORDER_ID` will be `NULL` for customers with no orders in the state window.

**Filter block** — Keep rows where:
```sql
right.ORDER_ID IS NULL
```
This keeps only customers with no order activity in the last 30 days.

**Window Dedup block** — deduplicate within a 1-hour window so the same customer is not written repeatedly:
| Field | Value |
|-------|-------|
| Window size | `1 hour` |
| Key | `CUSTOMER_ID` |
| Keep | `Last row` |

**Target:** Doris **Upsert** — keyed on `CUSTOMER_ID` so each customer has exactly one row in the churn-watch table.

> **PostgreSQL vs Oracle CDC:** PostgreSQL uses logical replication (`pgoutput` or `decoderbufs`) instead of Oracle LogMiner. The connector is `postgres-cdc`. Watermark and event-time configuration are identical in the canvas — only the connection dropdown changes.

---

### UC-12 MongoDB CDC — product catalog sync + tag expansion

**Goal:** Stream product changes from MongoDB, flatten the `tags` array field into individual rows using Unnest, then write expanded rows to Doris for tag-based search indexing.

**When to use:** Any document store with array/nested fields that need to be normalised into a relational table.

**Blocks introduced:** `MongoDB CDC Source`, `Unnest`, `Pattern`

**Canvas:**
```
[CDC Source: MongoDB PRODUCTS]
  └──► [Filter: STATUS = 'ACTIVE']
         └──► [Unnest: tags array → tag]
                └──► [Doris Append: ODS_CACHING.product_tags]
```

**Configuration:**

**CDC Source — Products (MongoDB):**
| Field | Value |
|-------|-------|
| Database type | `MongoDB` |
| Connection | `mongo_cache_testing` |
| Table | `cache_testing.products` |
| Primary key | `PRODUCT_ID` |
| Event time | `UPDATED_AT`, watermark `5 s` |

> MongoDB CDC uses the `mongodb-cdc` connector which reads from the MongoDB oplog/change stream. The canvas handles this automatically when you select MongoDB as the database type.

**Unnest block:**
| Field | Value |
|-------|-------|
| Array column | `tags` |
| Output column name | `tag` |

Unnest applies `CROSS JOIN UNNEST(tags)` — each product row is multiplied by the number of tags. A product with 3 tags produces 3 rows, each with one `tag` value.

**Generated SQL (key part):**
```sql
CREATE VIEW `unn_1` AS
SELECT p.PRODUCT_ID, p.NAME, p.CATEGORY, p.PRICE, tag
FROM `flt_1` AS p
CROSS JOIN UNNEST(p.tags) AS t(tag);
```

**Result in Doris:**
| PRODUCT_ID | NAME | CATEGORY | tag |
|------------|------|----------|-----|
| 101 | Laptop Pro | Electronics | wireless |
| 101 | Laptop Pro | Electronics | ultrabook |
| 101 | Laptop Pro | Electronics | 4k-display |

---

**Bonus: add Pattern detection for rapid price changes**

Extend the same pipeline to detect products whose price drops more than 20% twice within 10 minutes — a signal for a pricing mistake:

```
[CDC Source: MongoDB PRODUCTS]
  └──► [Pattern: detect double price-drop within 10 min]
         └──► [Doris Append: ODS_CACHING.price_anomalies]
```

**Pattern block** — MATCH_RECOGNIZE SQL:
```sql
MATCH_RECOGNIZE (
  PARTITION BY PRODUCT_ID
  ORDER BY UPDATED_AT
  MEASURES
    FIRST(A.PRICE) AS original_price,
    LAST(B.PRICE)  AS final_price,
    A.UPDATED_AT   AS first_drop_at,
    B.UPDATED_AT   AS second_drop_at
  ONE ROW PER MATCH
  AFTER MATCH SKIP TO NEXT ROW
  PATTERN (A B+)
  WITHIN INTERVAL '10' MINUTES
  DEFINE
    A AS PRICE < PREV(PRICE) * 0.8,
    B AS PRICE < PREV(PRICE) * 0.8
)
```

> **Pattern requires insert-only input.** MongoDB CDC is an updating stream — add a **Deduplicate** block (key: `PRODUCT_ID`, keep: Last row) before the Pattern block.

---

### UC-13 Exchange-rate enrichment and cross-stream joins

**Goal:** Convert all order amounts to USD using a live exchange-rate dimension table (Temporal Join), then join orders and payments from different databases (PostgreSQL orders + Oracle payments) using a Window Join to match within the same 5-minute processing window.

**When to use:** Multi-database pipelines, currency normalisation, cross-system event correlation.

**Blocks introduced:** `Temporal Join`, `Window Join`, `Catalog Source`, `Test Data`

#### Part A — Currency conversion with Temporal Join

```
[CDC Source: Oracle ORDERS]
  └──► [Temporal Join: ODS_CACHING.fx_rates at ORDER_DATE]
         └──► [Custom SQL: compute usd_amount]
                └──► [Doris Upsert: ODS_CACHING.orders_usd]
```

**Temporal Join block:**
| Field | Value |
|-------|-------|
| Dimension table | `ODS_CACHING.fx_rates` |
| Join key | `PAYMENT_METHOD = currency` |
| Left event-time | `ORDER_DATE` |

The Temporal Join looks up the exchange rate that was **valid at the exact moment the order was placed** — not the current rate. If the USD/EUR rate was 1.08 at 14:00 when the order was placed but changed to 1.10 by the time Flink processes it at 14:03, the order gets 1.08 (correct).

**Custom SQL block:**
```sql
SELECT *,
  TOTAL_AMOUNT / rate AS usd_amount,
  'USD' AS amount_currency
FROM {input}
```

---

#### Part B — Cross-database Window Join (PostgreSQL orders + Oracle payments)

```
[CDC Source: PG ORDERS]      ─┐
                                └──► [Window Join: 5 min, CUSTOMER_ID match]
[CDC Source: Oracle PAYMENTS] ─┘        └──► [Doris Append: ODS_CACHING.orders_payments_windowed]
```

**Window Join block:**
| Field | Value |
|-------|-------|
| Window size | `5 minutes` |
| Condition | `left.CUSTOMER_ID = right.ORDER_ID` |

Window Join groups both streams into the same 5-minute tumble window and joins rows that fall in the same window. Unlike Stream Join (which holds state indefinitely) or Interval Join (which uses a time-range predicate), Window Join is fully bounded — when the window closes, the join is complete and state is released.

| Join type | State bound | Use when |
|-----------|-------------|----------|
| Stream Join | TTL (manual) | Arbitrary join condition, no natural time boundary |
| Interval Join | Time range | Events correlate within a known delay |
| Window Join | Window boundary | Both streams naturally align to the same time window |

---

#### Part C — Catalog Source as a lookup baseline

```
[Catalog Source: polaris_iceberg / cache_testing / products]
  └──► [Filter: STOCK_QTY < 10]
         └──► [Doris Upsert: ODS_CACHING.low_stock_alerts]
```

**Catalog Source block:**
| Field | Value |
|-------|-------|
| Catalog | `polaris_iceberg` |
| Schema | `cache_testing` |
| Table | `products` |

Use the Catalog Source when the data is already in an Iceberg/Paimon table (not a live transactional database). This is ideal for reading processed/curated data from the data lake rather than raw CDC from a source system. The connector DDL must be completed manually in the generated SQL — the canvas marks this section with a `-- Configure catalog connector manually` comment.

---

### UC-14 Load test + AI product embeddings (all remaining blocks)

**Goal:** Generate synthetic product data at high throughput for load testing, then enrich real products with AI vector embeddings for semantic search. Covers the last four uncovered blocks: `Test Data`, `Window Top-N`, `Model`, `Vectorize`, `Subflow`.

**Blocks introduced:** `Test Data`, `Window Top-N`, `Model`, `Vectorize`, `Subflow`

#### Part A — Load test with Test Data + Window Top-N

```
[Test Data: 1000 rows/s]
  └──► [Window Aggregate: tumble 1 min, group by category]
         └──► [Window Top-N: top 3 categories by revenue per hour]
                └──► [Doris Append: ODS_CACHING.top_categories_1h]
```

**Test Data block:**
| Field | Value |
|-------|-------|
| Rows per second | `1000` |
| Columns | see below |

```
product_id   INT
category     VARCHAR
amount       DECIMAL(10,2)
event_time   TIMESTAMP(3)
```

Use Test Data for load testing before connecting a live CDC source, or during development when the source database is unavailable.

**Window Top-N block** — top 3 categories by revenue in a 1-hour window:
| Field | Value |
|-------|-------|
| Window size | `1 hour` |
| Partition by | *(empty — global ranking)* |
| Order by | `revenue DESC` |
| N | `3` |

> **Window Top-N vs Top-N:** Regular Top-N (UC-5) maintains a continuously-updating ranking over all history. Window Top-N computes the top-N **within each window** and emits a final insert-only result when the window closes — no state beyond the current window is kept.

---

#### Part B — AI embeddings with Vectorize + Model

```
[CDC Source: Oracle PRODUCTS]
  └──► [Columns: build text for embedding]
         └──► [Vectorize: embed product_text → embedding vector]
                └──► [Doris Upsert: ODS_CACHING.products_with_embeddings]
```

**Columns block** — build a rich text string to embed:
```sql
CONCAT(NAME, ' ', CATEGORY, ' price:', CAST(PRICE AS VARCHAR)) AS product_text
```

**Vectorize block:**
| Field | Value |
|-------|-------|
| Text column | `product_text` |
| Model | `text-embedding-3-small` |
| Output column | `product_embedding` |

This calls the embedding model API for every row. Each product update re-generates the embedding. Use this to power semantic search ("find products similar to running shoes") in the Star Catalog.

> ⚠ Every row is one model API call. At high throughput this can be expensive and slow. Only run this on a filtered, deduplicated stream — not on a raw CDC source with every minor update.

The **Model block** (without Vectorize) is used when you need to pass the full row to an LLM for classification, summarisation or enrichment rather than generating a fixed-dimension vector. Requires Flink 2.1+.

---

#### Part C — Subflow reuse

```
[CDC Source: Oracle CUSTOMERS]
  └──► [Subflow: validate_customer_v1]
         └──► [Doris Upsert: ODS_CACHING.validated_customers]
```

**Subflow block:**
| Field | Value |
|-------|-------|
| Subflow | `validate_customer_v1` |

A Subflow is a **saved and named group of blocks** — for example, the Filter + Quality Rules + Rejects pattern from UC-2 saved as `validate_customer_v1`. Once saved, you drop a single Subflow block instead of rebuilding those 3 blocks every time. Any pipeline that processes customer data can reuse the same validation logic without duplicating it.

---

## Block Coverage Summary

All **30 ETL blocks** are covered across the 14 use cases:

| Block | Covered in |
|-------|-----------|
| CDC Source (Oracle) | UC-1, 2, 3, 4, 5, 6, 7, 8, 9, 13, 14 |
| CDC Source (PostgreSQL) | UC-11, 13 |
| CDC Source (MongoDB) | UC-12 |
| Catalog Source | UC-13 |
| File Source | UC-10 |
| Test Data | UC-14 |
| Filter | UC-2, 4, 5, 10, 11, 12 |
| Columns | UC-3, 6, 13, 14 |
| Deduplicate | UC-7 |
| Top-N | UC-5 |
| Running Calc (OVER) | UC-7 |
| Unnest | UC-12 |
| Pattern (MATCH_RECOGNIZE) | UC-12 |
| Union | UC-8 |
| Custom SQL | UC-8, 13 |
| Lookup | UC-3 |
| Stream Join | UC-11 |
| Interval Join | UC-6 |
| Temporal Join | UC-13 |
| Window Join | UC-13 |
| Window Aggregate | UC-4, 14 |
| Group Aggregate | UC-5 |
| Window Top-N | UC-14 |
| Window Dedup | UC-11 |
| Quality Rules | UC-2, 10 |
| Rejects | UC-2, 10 |
| Doris Upsert | UC-1, 2, 3, 5, 6, 9, 11, 13, 14 |
| Doris Append | UC-4, 7, 8, 10, 12, 13, 14 |
| Function (UDF) | UC-9 |
| Model | UC-14 |
| Vectorize | UC-14 |
| Subflow | UC-14 |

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

Each submitted pipeline has a **Load** button. Click it to restore that pipeline's full canvas (all blocks, connections and configuration) back into the editor as a new Draft. From there:

1. Make any changes on the canvas
2. Submit for review again — a new PR is created with version `n+1`

> **Note:** Only pipelines submitted from this session onwards have canvas data stored locally. Older entries that were saved before this feature was added will not show a Load button. To restore those, open `pipelines/<job-name>.json` from the git repository and paste the following into the browser console:
> ```js
> var s = /* paste JSON object here */;
> nodes = s.nodes; edges = s.edges; nodeSeq = s.nodeSeq;
> document.getElementById('job-name').value = s.jobName;
> renderCanvas();
> ```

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
