# Flink ETL Canvas — User Guide

> **URL:** `https://stardata.stardatadb.com/etl-flink.html#canvas`

This guide covers three things:
1. [End-to-end test for every block type](#end-to-end-testing-by-block-type)
2. [How a job gets submitted](#how-a-job-is-submitted)
3. [How to open and edit an existing job](#opening-and-editing-an-existing-job)

---

## Canvas Basics

### Adding blocks
- Click any category in the left palette (**Sources**, **Transforms**, **Joins**, **Windows**, **Quality**, **Targets**, **More**) to open a flyout, then:
  - **Click** a block to add it at a random position, or
  - **Drag** a block from the flyout and drop it onto the canvas at the exact position you want.

### Connecting blocks
1. Hover a block — the **`→`** arrow button appears on its right edge.
2. **Drag** from the `→` button to the **`●`** input port (left edge) of the target block, then release.
   - Or **click** the `→` button once; the cursor turns to a crosshair and the wire follows your mouse — then click the `●` input port of the destination.
3. A bezier wire is drawn. CDC/Catalog sources draw a dashed blue **"updating"** wire; all others draw a solid grey wire.

> **Source nodes** (`CDC Source`, `Catalog Source`, `File Source`, `Test Data`) have **no input port** — they can only be connected *from*, never *to*.  
> **Target nodes** (`Doris Upsert`, `Doris Append`, `Rejects`) have **no output port**.

### Keyboard / toolbar
| Action | How |
|--------|-----|
| Undo | **↩ Undo** button (top-left of canvas) or `Ctrl+Z` |
| Delete block | Select it → **Delete** button in the right panel |
| Rename block | Select it → edit the **Name** field in the right panel |
| View generated SQL | Bottom tab **Flink SQL** |
| View column schema | Select a block → bottom tab **Columns** |
| Live row preview | Bottom tab **Preview** → select block → **Run preview** |

### Persistence
The canvas auto-saves to **`localStorage`** (`etl_flink_canvas`) on every change. Reloading the page restores the last session automatically.

---

## End-to-End Testing by Block Type

Each test below follows the same pattern:
1. Add the blocks listed
2. Connect them in order
3. Configure the form fields in the right panel
4. Click the **Flink SQL** bottom tab and verify the generated SQL
5. Click **Validate** (left nav) to run all pre-flight checks
6. Use the **Preview** bottom tab to stream live rows from each block

---

### 🟢 Sources

#### CDC Source (Oracle / PostgreSQL / MongoDB)
**Purpose:** Streams real-time inserts, updates and deletes from a source database table.

**Test setup:**
```
[CDC Source] → [Doris Upsert]
```

1. Add **Database CDC table** from Sources → type: `cdc-oracle`
2. Right panel → set:
   - **Database type:** `Oracle`
   - **Connection:** `oracle_cache_testing`
   - **Table:** `CACHE_TESTING.ORDERS`
   - Columns and Primary key auto-fill (`ORDER_ID`)
   - **Event time:** `ORDER_DATE`, watermark `2 s`
3. Add **Doris target (Upsert)** → table `ODS_CACHING.orders`, mode `Upsert`, key `ORDER_ID`
4. Connect CDC → Doris
5. **Flink SQL** tab → verify `CREATE TABLE` with `connector = 'oracle-cdc'` and `INSERT INTO` statement
6. **Validate** → all checks should pass (CDC → Upsert is valid)
7. **Preview** tab → select `src_1` → **Run preview** → rows should appear within a few seconds

**What to check:** The wire from a CDC source is dashed blue and labelled **"updating"** — this means the stream carries both inserts and updates. Only connect to a **Doris Upsert** target, never Append.

---

#### Catalog Source
**Purpose:** Reads from an Iceberg / Paimon / JDBC table registered in Polaris.

**Test setup:**
```
[Catalog Source] → [Filter] → [Doris Append]
```

1. Add **Catalog table** → catalog `polaris_iceberg`, schema `cache_testing`, table name
2. Connect to a Filter, then to Doris Append
3. **Flink SQL** tab → note the `-- Configure catalog connector manually` comment (catalog DDL must be completed by hand)

---

#### File Source
**Test setup:**
```
[File Source] → [Columns] → [Doris Append]
```

1. Add **Files** → path `s3://xdatatoiceberg1/landing/`, format `CSV`, watch enabled
2. Connect to Columns transform, then to Doris Append
3. **Flink SQL** tab → verify `filesystem` connector DDL

---

#### Test Data
**Purpose:** Generates random rows at a configurable rate — useful for load testing without a real source.

**Test setup:**
```
[Test Data] → [Filter] → [Doris Append]
```

1. Add **Test data** → rows/s = `100`, columns:
   ```
   id INT
   name VARCHAR
   value DECIMAL(10,2)
   ```
2. Connect → Filter → Doris Append
3. **Preview** → rows should appear immediately

---

### 🔵 Transforms

#### Filter
**Purpose:** Keeps rows matching a SQL condition; optionally routes failing rows to a rejects table.

**Test setup:**
```
[CDC Source: ORDERS] → [Filter] → [Doris Upsert]
```

1. Configure Filter → **Keep rows where:** `TOTAL_AMOUNT > 0 AND STATUS != 'CANCELLED'`
2. Enable **Send other rows to a rejects table**, reason: `failed filter`
3. **Columns** tab → verify output columns match ORDERS
4. **Flink SQL** → verify `CREATE VIEW flt_1 AS SELECT * FROM src_1 WHERE ...`
5. **Preview** on `flt_1` → only rows with `TOTAL_AMOUNT > 0` should appear

---

#### Columns (Computed columns)
**Purpose:** Adds or transforms columns with SQL expressions.

**Test setup:**
```
[CDC Source: ORDERS] → [Columns] → [Doris Upsert]
```

1. Configure → Expressions:
   ```
   UPPER(SHIPPING_CITY) AS city_upper
   CAST(TOTAL_AMOUNT AS BIGINT) AS amount_int
   CONCAT(SHIPPING_CITY, ',', SHIPPING_COUNTRY) AS ship_loc
   ```
2. **Flink SQL** → verify `SELECT *, UPPER(SHIPPING_CITY) AS city_upper, ... FROM src_1`

---

#### Deduplicate
**Purpose:** Keeps only the first (or last) row per key — eliminates duplicate events.

**Test setup:**
```
[CDC Source: ORDERS] → [Deduplicate] → [Doris Upsert]
```

1. Configure → Key: `ORDER_ID`, Keep: `First row`, Order by: `ORDER_DATE`
2. **Validate** → check no warnings about updating streams

---

#### Top-N
**Purpose:** Keeps the top N rows per partition using `ROW_NUMBER() OVER (...)`.

**Test setup:**
```
[CDC Source: ORDERS] → [Top-N] → [Doris Upsert]
```

1. Configure → Partition by: `CUSTOMER_ID`, Order by: `TOTAL_AMOUNT DESC`, N: `5`
2. **Flink SQL** → verify `ROW_NUMBER()` OVER clause and `WHERE rn <= 5`
3. **Important:** Top-N over a CDC source produces an **updating** stream — the target must be **Doris Upsert**, never Append. Validate will warn if you connect to Append.

---

#### Running Calculation (OVER)
**Purpose:** Moving averages and running totals with `OVER` windows.

**Test setup:**
```
[File Source / Test Data] → [Running Calc] → [Doris Append]
```

> **⚠ Requires insert-only input.** Do not connect a CDC source directly — use a Deduplicate or Filter first.

1. Configure → OVER expressions:
   ```
   AVG(TOTAL_AMOUNT) OVER (PARTITION BY CUSTOMER_ID ORDER BY ORDER_DATE ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS avg_7
   ```
2. **Validate** → checks that upstream is not an updating stream

---

#### Union
**Purpose:** Combines two or more streams with `UNION ALL` or `UNION`.

**Test setup:**
```
[CDC Source: ORDERS]    ─┐
                          → [Union] → [Doris Append]
[CDC Source: CUSTOMERS] ─┘
```

1. Add Union → Mode: `UNION ALL`
2. Connect **two** source blocks to the Union input port
3. **Flink SQL** → verify `SELECT * FROM src_1 UNION ALL SELECT * FROM src_2`

---

#### Custom SQL
**Purpose:** Free-form SQL that references the upstream block as `{input}`.

**Test setup:**
```
[CDC Source: ORDERS] → [Custom SQL] → [Doris Upsert]
```

1. Configure → SQL:
   ```sql
   SELECT order_id, customer_id,
     TOTAL_AMOUNT * 1.1 AS total_with_tax
   FROM {input}
   ```
2. **Flink SQL** → `{input}` is replaced with the upstream view name

---

### 🟣 Joins

#### Lookup (Dimension enrichment)
**Purpose:** Enriches each stream row with columns from a static Doris table using an async cache lookup.

**Test setup:**
```
[CDC Source: ORDERS] → [Lookup] → [Doris Upsert]
```

1. Configure → Lookup table: `ODS_CACHING.customers`, Match: `CUSTOMER_ID = CUSTOMER_ID`
2. Add columns: `FIRST_NAME`, `EMAIL`
3. No match: `Keep the row (LEFT JOIN)`
4. Advanced: Cache `Partial · 10 min`, Async enabled
5. **Flink SQL** → verify `FOR SYSTEM_TIME AS OF ...` temporal lookup join

---

#### Stream Join
**Purpose:** Stateful join of two streaming inputs within a time-bounded state window.

**Test setup:**
```
[CDC Source: ORDERS]   ─┐
                         → [Join] → [Doris Upsert]
[CDC Source: PAYMENTS] ─┘
```

1. Configure → Type: `LEFT`, Condition: `left.ORDER_ID = right.ORDER_ID`, State retention: `1 day`
2. **Validate** → checks that state retention is set (unbounded joins are blocked)

---

#### Interval Join
**Purpose:** Matches events from two streams that fall within a time interval of each other.

**Test setup:**
```
[File Source A] ─┐
                  → [Interval Join] → [Doris Append]
[File Source B] ─┘
```

1. Configure → Condition, Time range:
   ```
   left.ORDER_DATE BETWEEN right.ts - INTERVAL '5' MINUTE AND right.ts + INTERVAL '5' MINUTE
   ```
2. **Important:** Both inputs must be insert-only. **Validate** will error if either is a CDC stream.

---

#### Temporal Join
**Purpose:** Looks up the value of a slowly-changing dimension table at the exact event time of each stream row.

**Test setup:**
```
[CDC Source: ORDERS] → [Temporal Join] → [Doris Upsert]
```

1. Configure → Dimension table: `ODS_CACHING.fx_rates`, Join key: `PAYMENT_METHOD = currency`
2. Left event-time: `ORDER_DATE`
3. **Flink SQL** → verify `FOR SYSTEM_TIME AS OF left.ORDER_DATE`

---

### 🔵 Windows

#### Window Aggregate
**Purpose:** Groups events into time windows and computes aggregates.

**Test setup:**
```
[CDC Source: ORDERS] → [Window Aggregate] → [Doris Append]
```

1. Configure → Window type: `Tumble`, Size: `1 minute`
2. Group by: `CUSTOMER_ID`
3. Outputs:
   ```
   COUNT(*) AS order_count
   SUM(TOTAL_AMOUNT) AS revenue
   MIN(TOTAL_AMOUNT) AS min_order
   MAX(TOTAL_AMOUNT) AS max_order
   ```
4. **Flink SQL** → verify `TUMBLE(TABLE ..., DESCRIPTOR(ORDER_DATE), INTERVAL '1' MINUTE)`
5. Test all four window types: **Tumble** (fixed), **Hop** (sliding), **Cumulate** (growing), **Session** (gap-based)

---

#### Group Aggregate (running totals)
**Purpose:** Continuously maintained totals per key — no windowing, state grows indefinitely.

**Test setup:**
```
[CDC Source: ORDERS] → [Group Aggregate] → [Doris Upsert]
```

1. Configure → Group by: `CUSTOMER_ID`, Outputs:
   ```
   COUNT(*) AS order_count
   SUM(TOTAL_AMOUNT) AS revenue
   ```
2. Output is an **updating** stream → target must be **Doris Upsert**. Validate will warn otherwise.

---

### 🟡 Quality

#### Quality Rules
**Purpose:** Evaluates named SQL conditions on each row. Rows that fail any rule are routed to a rejects table.

**Test setup:**
```
[CDC Source: ORDERS] → [Quality Rules] → [Doris Upsert]
                                       ↘ [Rejects] (auto)
```

1. Configure → Rules:
   ```
   amount_positive: TOTAL_AMOUNT > 0
   not_cancelled: STATUS != 'CANCELLED'
   valid_country: SHIPPING_COUNTRY IS NOT NULL
   ```
2. Rejects table: `ODS_CACHING.orders_rejects`
3. Enable **Create table if missing**
4. **Flink SQL** → verify conditional routing SQL
5. **Preview** → rows failing rules should appear in the rejects block

---

### 🔵 Targets

#### Doris Upsert
**Purpose:** Writes to Doris using insert-or-update by primary key. Accepts updating streams.

1. Configure → table, key column, **Exactly-once** (two-phase commit) enabled
2. Test: connect any CDC or Group Aggregate block → Doris Upsert → Validate → no errors

#### Doris Append
**Purpose:** Insert-only writes. Never connects to updating streams.

1. Test: connect a File Source or Window Aggregate → Doris Append → Validate → passes
2. Test: try connecting a CDC Source directly → Validate → **error: updating stream to Append target**

---

## How a Job is Submitted

### The full submission flow

```
Draft → [Validate] → [Submit for review] → PR created → In review → Approved → Start → Running
```

### Step-by-step

**1. Build the canvas** (Design tab)

Add blocks, connect them, configure each block in the right panel. The canvas auto-saves to `localStorage` on every action — you will not lose work on reload.

**2. Validate** (left nav → Validate)

Click **Validate** to run all pre-flight checks:
- SQL compiles without errors
- Flink `EXPLAIN` passes
- Event time columns are set on sources used by window blocks
- Updating streams connect only to Upsert targets
- Exactly-once is enabled
- State retention is set on joins

Fix any ❌ errors; ⚠ warnings are advisory. Click a result row to jump to the failing block.

**3. Preview** (left nav → Preview or bottom tab)

Select any block from the dropdown and click **Run preview**. Rows stream live without writing to Doris. Use this to verify your filter conditions, window sizes and join keys before submitting.

**4. Submit for review** (left nav → Submit for review)

Fill in:
- **Reviewer** — the GitHub team or person who will approve the PR
- **Note** — becomes the pull request description

Three files are committed to git automatically:
| File | Contents |
|------|----------|
| `pipelines/<job-name>.json` | Full canvas state (nodes, edges, all config) |
| `flink/sql/<job-name>.sql` | Generated Flink SQL |
| `deploy/<job-name>.yaml` | FlinkDeployment Kubernetes manifest |

Click **Submit** → a GitHub pull request is opened → the page resets to a blank canvas and state is recorded in `localStorage` under the submitted jobs list.

> The job state chip changes: **Draft → In review**

**5. Approval** (outside the canvas — in GitHub)

The reviewer reviews the PR and merges it. The job state changes to **Approved**.

**6. Start** (left nav → Run & Monitor → Start)

Once approved, click **Start** in the Monitor page. Choose where CDC sources begin reading:

| Option | Use when |
|--------|----------|
| **Full snapshot, then changes** | First time — loads all existing rows, then streams changes |
| **Changes only, from now** | You only need new events going forward |
| **Changes from a point in time** | You need to replay a specific window of history |
| **Changes from a log position** | You have a binlog/SCN/GTID coordinate |

Click **Start** → Flink Operator picks up the FlinkDeployment YAML → job transitions to **Running**.

---

## Opening and Editing an Existing Job

### Current session (same browser)

The canvas **auto-restores** from `localStorage` on every page load. If you built a pipeline and left the page, it will be exactly as you left it when you return to `etl-flink.html#canvas`.

### After submission (new pipeline or update)

After clicking **Submit**, the canvas resets to blank (the submitted pipeline's JSON is in git). To edit it:

1. Navigate to **History** (left nav) — your submitted pipelines are listed there with their state, reviewer and timestamp.
2. *(Coming soon)* A **Load** button on each history row will re-import the canvas JSON back into the editor.

Until that button is live, the manual path is:
1. Open the submitted `pipelines/<job-name>.json` from the git repository
2. Paste its contents into the browser console:
   ```js
   var s = /* paste JSON here */;
   nodes = s.nodes; edges = s.edges; nodeSeq = s.nodeSeq;
   document.getElementById('job-name').value = s.jobName;
   renderCanvas();
   ```
3. Make your changes on the canvas
4. Submit for review again — a new PR is created with version `n+1`

### Deploying an updated job

When a changed version is approved and the original job is still running:

1. Left nav → **Run & Monitor** → click **Deploy version N**
2. The canvas shows a **change warning** if any stateful block (aggregation key, join key, window size) was modified
3. Choose the deployment mode:
   | Option | Use when |
   |--------|----------|
   | **Keep other state, start this block empty** | Only a subset of blocks changed — Flink restores from savepoint and drops only incompatible state |
   | **Start fresh from the latest data** | Breaking changes — all windows start empty |
   | **Reprocess from a point in time** | Breaking changes where history matters — replays from a chosen timestamp |

---

## Lifecycle Reference

```
Draft
  └─ Validate ──────────────────────────────► fix errors / warnings
  └─ Submit for review ─────────────────────► PR opened in GitHub
       └─ In review
            └─ Approved ──────────────────────► ready to start
                 └─ Start (first time) ────────► Running
                       ├─ Stop (pause) ──────────► Paused
                       │    └─ Resume ───────────► Running
                       ├─ Deploy version N ──────► Running (new version)
                       ├─ Stop (drain) ──────────► Paused (clean)
                       └─ Stop and delete job ───► PR to remove deployment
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
| Transform | Top-N | Partition, order, N | Updating if input is updating |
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
