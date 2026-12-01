# Flink ETL Canvas — Manual Testing Guide

> **Purpose:** Step-by-step test cases for every function visible in the Flink ETL canvas (`etl-flink.html`).  
> **How to use:** Work through each section in order. Each test has a **precondition**, **steps**, and **expected result** you can tick off.

---

## Contents

1. [Canvas — Add & connect blocks](#1-canvas--add--connect-blocks)
2. [Canvas — Select, edit & delete blocks](#2-canvas--select-edit--delete-blocks)
3. [Canvas — Undo](#3-canvas--undo)
4. [Canvas — Auto-save & restore](#4-canvas--auto-save--restore)
5. [Bottom tabs — Problems, Columns, Flink SQL, Preview](#5-bottom-tabs--problems-columns-flink-sql-preview)
6. [Validate (page 9)](#6-validate-page-9)
7. [Preview (page 10)](#7-preview-page-10)
8. [Submit for review (page 11)](#8-submit-for-review-page-11)
9. [History — Load button (page 18)](#9-history--load-button-page-18)
10. [Run & Monitor (page 16)](#10-run--monitor-page-16)
11. [Start / Stop / Resume / Deploy (pages 12-15)](#11-start--stop--resume--deploy-pages-12-15)
12. [Settings modal & page (page 17)](#12-settings-modal--page-page-17)
13. [Navigation — all 18 pages](#13-navigation--all-18-pages)

---

## 1. Canvas — Add & connect blocks

### T-01 Add a block by clicking the palette

| | |
|---|---|
| **Precondition** | Canvas is open (page 1). |
| **Steps** | 1. Click **Sources** in the left palette. A flyout opens. 2. Click **Database CDC table**. |
| **Expected** | A node labelled `src_1` appears on the canvas. A toast "Added CDC Source — src_1" appears briefly. |

### T-02 Add a block by dragging

| | |
|---|---|
| **Precondition** | Canvas is open. |
| **Steps** | 1. Click **Transform** in the palette to open flyout. 2. Drag **Filter** and drop it to the right of `src_1`. |
| **Expected** | A `flt_1` node is placed at the dropped position. No toast for drag (or same toast). |

### T-03 Connect two blocks — drag method

| | |
|---|---|
| **Precondition** | `src_1` and `flt_1` are on the canvas (from T-01, T-02). |
| **Steps** | 1. Hover over `src_1` — a **`→`** button appears on its right edge. 2. Drag from the `→` button to the `●` input port on `flt_1`. |
| **Expected** | A bezier wire appears connecting the two blocks. The wire from the CDC source is dashed blue. |

### T-04 Connect two blocks — click method

| | |
|---|---|
| **Precondition** | A second transform node exists (e.g. add a **Doris Upsert** target from the Doris category). |
| **Steps** | 1. Hover `flt_1`, click the `→` button (cursor turns crosshair). 2. Click the `●` port on the Doris target. |
| **Expected** | Wire is drawn. Canvas exits crosshair mode. |

### T-05 Prevent duplicate connections

| | |
|---|---|
| **Precondition** | `src_1 → flt_1` wire exists. |
| **Steps** | Try to connect `src_1` to `flt_1` a second time. |
| **Expected** | No duplicate wire is created. Toast "Already connected" (or connection silently rejected). |

---

## 2. Canvas — Select, edit & delete blocks

### T-06 Select a block

| | |
|---|---|
| **Steps** | Click on `src_1`. |
| **Expected** | Blue border appears on the node. Right panel shows the block's config form (Name, Database type, Connection, Table, etc.). |

### T-07 Edit block name

| | |
|---|---|
| **Precondition** | `src_1` is selected. |
| **Steps** | In the right panel **Name** field, change `src_1` to `src_orders`. Press Tab. |
| **Expected** | The node label on the canvas updates to `src_orders`. `saveState()` is triggered (no visible change but no error). |

### T-08 Deselect by clicking empty canvas

| | |
|---|---|
| **Steps** | Click on an empty area of the canvas grid. |
| **Expected** | Blue border disappears. Right panel shows "Select a block to edit it." |

### T-09 Delete a block

| | |
|---|---|
| **Precondition** | `flt_1` is selected. |
| **Steps** | Click the **Delete block** button in the right panel. |
| **Expected** | `flt_1` is removed from the canvas. Any wires connected to it are also removed. |

### T-10 Move a block by dragging

| | |
|---|---|
| **Steps** | Click and drag `src_orders` to a new position on the canvas grid. |
| **Expected** | The node moves smoothly. Its wires follow and stay connected. Position is saved. |

---

## 3. Canvas — Undo

### T-11 Undo last action (toolbar button)

| | |
|---|---|
| **Precondition** | At least one node has been added. |
| **Steps** | Click **↩ Undo** in the palette sidebar. |
| **Expected** | The last added/deleted/moved node is reverted. |

### T-12 Undo with Ctrl+Z

| | |
|---|---|
| **Steps** | Press `Ctrl+Z`. |
| **Expected** | Same as T-11. |

### T-13 Undo is bounded (no crash on empty stack)

| | |
|---|---|
| **Steps** | Undo repeatedly until canvas is empty, then press Ctrl+Z one more time. |
| **Expected** | No error. Canvas remains empty. |

---

## 4. Canvas — Auto-save & restore

### T-14 Auto-save on change

| | |
|---|---|
| **Steps** | 1. Add a block. 2. Open browser DevTools → Application → Local Storage → find key `etl_flink_canvas`. |
| **Expected** | The key exists and its value is a JSON object containing `nodes`, `edges`, `jobName`. |

### T-15 Restore from localStorage on reload

| | |
|---|---|
| **Precondition** | Several blocks and connections are on the canvas. |
| **Steps** | Reload the page (F5 or Cmd+R). |
| **Expected** | Canvas shows exactly the same blocks, positions, and wires as before reload. |

### T-16 Job name persists on reload

| | |
|---|---|
| **Steps** | 1. Change the job name in the top bar to `test_pipeline`. 2. Reload the page. |
| **Expected** | Job name field still shows `test_pipeline` after reload. |

### T-17 Save button triggers toast

| | |
|---|---|
| **Steps** | Click the **Save** button in the top bar. |
| **Expected** | Toast "Draft saved" appears. |

---

## 5. Bottom tabs — Problems, Columns, Flink SQL, Preview

### T-18 Problems tab — detects unconnected block

| | |
|---|---|
| **Precondition** | Add a **Filter** block with no upstream connection. |
| **Steps** | Look at the Problems badge at the bottom. Click the **Problems** tab if not already active. |
| **Expected** | Badge shows a count ≥ 1. The problems list shows "flt_N: no upstream connection" with a red ✗ icon. |

### T-19 Problems tab — clears when issue is fixed

| | |
|---|---|
| **Steps** | Connect a source to the Filter block. |
| **Expected** | Problem entry disappears. Badge shows 0 (or "No problems found"). |

### T-20 Columns tab shows output schema

| | |
|---|---|
| **Precondition** | A CDC Source node connected to `CACHE_TESTING.ORDERS` exists and is selected. |
| **Steps** | Click the **Columns** bottom tab. |
| **Expected** | Table shows ORDER_ID, CUSTOMER_ID, STATUS, TOTAL_AMOUNT, etc. with their types. |

### T-21 Flink SQL tab generates SQL

| | |
|---|---|
| **Precondition** | At least one CDC Source and one Doris target are on the canvas and connected. |
| **Steps** | Click the **Flink SQL** bottom tab. |
| **Expected** | SQL block is populated with `CREATE TABLE`, `CREATE VIEW`, and `INSERT INTO` statements matching your canvas layout. No placeholder text remains. |

### T-22 Preview tab streams rows

| | |
|---|---|
| **Steps** | 1. Click the **Preview** bottom tab. 2. Select a block from the dropdown. 3. Click **Run preview**. |
| **Expected** | Rows begin streaming into the table at ~1 row/second. Columns match the selected block's schema. **Stop** button becomes visible. |

### T-23 Preview tab stop button

| | |
|---|---|
| **Precondition** | Preview is running (T-22). |
| **Steps** | Click **Stop**. |
| **Expected** | Row streaming stops. Toast "Preview stopped". Stop button hides. |

---

## 6. Validate (page 9)

### T-24 Navigate to Validate

| | |
|---|---|
| **Steps** | Click **Validate** in the left nav (item 9) or top bar. |
| **Expected** | Validate page shown. Job name and state chip match the canvas. Result area shows "Click Validate to run checks." |

### T-25 Run Validate — passes

| | |
|---|---|
| **Precondition** | Canvas has a valid pipeline: CDC Source → Filter → Doris Upsert, all connected. |
| **Steps** | Click the **Validate** button. |
| **Expected** | After ~1.6 s, results show 5 rows. All ✓ or at most ⚠ warnings. Toast "Validation complete — ✓ all checks passed". Submit button in top bar becomes enabled. |

### T-26 Run Validate — catches error

| | |
|---|---|
| **Precondition** | Add a Doris Append target fed directly by a CDC source (CDC → Doris Append, no dedup). |
| **Steps** | Click Validate. |
| **Expected** | "Updating streams only go to Upsert targets" check shows ✗. Toast "Validation: 1 error(s)". |

### T-27 Click result row jumps to block

| | |
|---|---|
| **Precondition** | Validate has been run. |
| **Steps** | Click any result row. |
| **Expected** | Navigation goes to Canvas. The referenced block is selected (blue border). |

---

## 7. Preview (page 10)

### T-28 Navigate to Preview page

| | |
|---|---|
| **Steps** | Click **Preview** (item 10) in left nav. |
| **Expected** | Full Preview page shown with block selector and read window dropdowns. |

### T-29 Run preview on full page

| | |
|---|---|
| **Steps** | Select a block, choose "Latest 30 s", click **Run preview**. |
| **Expected** | Rows stream into the table. Stop button appears. Note box is visible at the bottom. |

### T-30 Stop preview on full page

| | |
|---|---|
| **Steps** | Click **Stop**. |
| **Expected** | Streaming stops. Stop button hides. |

---

## 8. Submit for review (page 11)

### T-31 Navigate to Submit page

| | |
|---|---|
| **Steps** | Click **Submit for review** (item 11) in left nav or top bar button. |
| **Expected** | Submit page shown. Files list shows `pipelines/<job-name>.json`, `flink/sql/<job-name>.sql`, `deploy/<job-name>.yaml` with the correct job name. |

### T-32 Reviewer dropdown

| | |
|---|---|
| **Steps** | Open the Reviewer dropdown. |
| **Expected** | Options include platform-etl-admins, data-engineering, john.miller, alice.chen. |

### T-33 Submit — canvas resets and job appears in History

| | |
|---|---|
| **Precondition** | Canvas has at least 2 nodes connected. Job name is `test_submit_pipeline`. |
| **Steps** | 1. Select a reviewer. 2. Add a note. 3. Click **Submit**. |
| **Expected** | - Toast "Submitted for review (offline mode — no PR created)" (or PR URL if API is live). - Canvas resets to blank with job name `new_pipeline`. - Page navigates back to Canvas. |

### T-34 Submitted job appears in History

| | |
|---|---|
| **Steps** | Navigate to **History** (item 18). |
| **Expected** | `test_submit_pipeline` appears at the top of the "Submitted pipelines" list with state "In review", reviewer name, block count, and a **Load** button. |

---

## 9. History — Load button (page 18)

### T-35 Load button is visible for new submissions

| | |
|---|---|
| **Precondition** | T-33 and T-34 completed — a job was just submitted. |
| **Steps** | Navigate to History (item 18). |
| **Expected** | The row for `test_submit_pipeline` shows an active **Load** button (not greyed out). |

### T-36 Load button is disabled for pre-feature entries

| | |
|---|---|
| **Precondition** | There is an older entry in localStorage that has no `.nodes` data (submitted before the Load feature). |
| **Steps** | Inspect the history row for that older entry. |
| **Expected** | A greyed-out, disabled **Load** button with tooltip "Canvas data not available — submitted before Load was supported. Use git repo JSON to restore." |

### T-37 Load button restores canvas

| | |
|---|---|
| **Precondition** | `test_submit_pipeline` is in History with canvas data (T-33). The current canvas is blank. |
| **Steps** | Click **Load** next to `test_submit_pipeline`. |
| **Expected** | - Page navigates to Canvas (Design view). - Job name field shows `test_submit_pipeline`. - All blocks and connections from before the submit are restored. - Toast "Loaded 'test_submit_pipeline' onto canvas — N blocks restored". - `localStorage` key `etl_flink_canvas` is updated with the restored state. |

### T-38 Loaded canvas persists on reload

| | |
|---|---|
| **Precondition** | T-37 completed. |
| **Steps** | Reload the page. |
| **Expected** | Canvas still shows the loaded pipeline. Job name is still `test_submit_pipeline`. |

### T-39 Load then re-submit creates a new entry

| | |
|---|---|
| **Precondition** | T-37 completed. Canvas has the loaded pipeline. |
| **Steps** | Make a small change (e.g. add a Note block). Click Submit for review → Submit. Navigate to History. |
| **Expected** | History now shows two entries for `test_submit_pipeline` — the original and the newly submitted one (at the top). |

---

## 10. Run & Monitor (page 16)

### T-40 Monitor shows actual canvas nodes

| | |
|---|---|
| **Precondition** | Canvas has nodes: `src_orders` (CDC), `flt_valid` (Filter), `tgt_orders` (Doris Upsert). |
| **Steps** | Navigate to **Run & monitor** (item 16 in left nav, or the "Run & monitor" tab in the canvas top bar). |
| **Expected** | The SVG shows exactly `src_orders`, `flt_valid`, `tgt_orders` — not any hardcoded names. Wires match the edges on the canvas. |

### T-41 Monitor reflects a custom pipeline

| | |
|---|---|
| **Precondition** | Build a 4-node pipeline: `src_1 → flt_1 → agg_1 → tgt_1`. |
| **Steps** | Navigate to Run & monitor. |
| **Expected** | All 4 nodes appear arranged left-to-right in topological order. Edges connect them correctly. |

### T-42 Monitor empty state

| | |
|---|---|
| **Precondition** | Canvas is blank (no nodes). |
| **Steps** | Navigate to Run & monitor. |
| **Expected** | SVG shows "No pipeline on canvas — build one in Design view first." Start/Stop/Restart buttons are all disabled. |

### T-43 Node colour reflects load level

| | |
|---|---|
| **Steps** | Observe node colours in the monitor SVG. |
| **Expected** | - Green background (`#ebfbee`) = busy < 30%. - Yellow background (`#fff9db`) = busy 30–59%. - Red background (`#fff0f0`) = busy ≥ 60% with ⚠ icon. |

### T-44 Click a node shows detail panel

| | |
|---|---|
| **Steps** | Click any node in the monitor SVG. |
| **Expected** | Detail panel appears below the SVG showing node name, Busy %, Backpressure %, Records in/s, Records out/s. |

### T-45 KPI tiles animate when Running

| | |
|---|---|
| **Precondition** | `jobState` is `Running` (use Start flow from T-46). |
| **Steps** | Watch KPI tiles for ~5 seconds. |
| **Expected** | "Records in" and "Event delay" values update every 3 seconds. |

### T-46 Monitor stable busy% across re-renders

| | |
|---|---|
| **Steps** | 1. Note the busy% for `src_1` on first visit. 2. Navigate away to Canvas and back to Run & monitor. |
| **Expected** | The busy% for `src_1` is **the same** both times (not re-randomised). |

---

## 11. Start / Stop / Resume / Deploy (pages 12–15)

### T-47 Start page — navigate and submit

| | |
|---|---|
| **Steps** | Click **Start (first time)** (item 12). Select "Full snapshot, then changes". Click **Start**. |
| **Expected** | Toast "Starting… state: Running". Job state chip changes to green **Running**. Page navigates to Run & monitor. |

### T-48 Stop page — pause

| | |
|---|---|
| **Precondition** | Job is Running. |
| **Steps** | Click **Stop** (item 13). Select "Pause (savepoint)". Click **Stop**. |
| **Expected** | Toast "Stopping… state: Paused". State chip shows **Paused**. |

### T-49 Resume from last savepoint

| | |
|---|---|
| **Precondition** | Job is Paused. |
| **Steps** | Click **Resume or restart** (item 14). Select "Resume from last pause". Click **Start**. |
| **Expected** | State becomes **Running**. Toast "Resuming… state: Running". |

### T-50 Deploy changed job

| | |
|---|---|
| **Steps** | Click **Deploy a changed job** (item 15). Select any upgrade option. Click **Deploy**. |
| **Expected** | Toast "Deploying version 8…". State chip shows Running. |

### T-51 Monitor Restart button

| | |
|---|---|
| **Precondition** | Job is Running. |
| **Steps** | From Run & monitor page, click **Restart**. |
| **Expected** | Toast "Restarting (pause → resume in one step)…". After ~2 s, another toast "Restarted — Running". Monitor SVG re-renders. |

---

## 12. Settings modal & page (page 17)

### T-52 Settings modal opens from canvas ⚙ button

| | |
|---|---|
| **Steps** | Click the **⚙** button in the canvas top bar. |
| **Expected** | Modal overlay opens showing Parallelism, Checkpoint every, State retention, Automatic savepoint. |

### T-53 Settings modal closes on Cancel

| | |
|---|---|
| **Steps** | Click **Cancel** in the modal. |
| **Expected** | Modal closes. No change. |

### T-54 Settings modal closes on clicking backdrop

| | |
|---|---|
| **Steps** | Click the dark overlay outside the modal. |
| **Expected** | Modal closes. |

### T-55 Settings modal Done saves

| | |
|---|---|
| **Steps** | Change parallelism to 4. Click **Done**. |
| **Expected** | Toast "Settings saved". Modal closes. |

### T-56 Settings page (item 17)

| | |
|---|---|
| **Steps** | Navigate to **Settings** (item 17). Change Checkpoint every to "1 min". Click **Done**. |
| **Expected** | Toast "Settings saved to draft". Page navigates back to canvas. |

---

## 13. Navigation — all 18 pages

### T-57 All left nav items navigate correctly

| | |
|---|---|
| **Steps** | Click each item 1–18 in the left nav in sequence. |
| **Expected** | Each item highlights in the nav. The correct page/view is shown. URL hash updates to `#<page>`. |

| Item | Hash | Expected view |
|------|------|---------------|
| 1 Canvas overview | `#canvas` | Canvas design view |
| 2 Sources | `#canvas` | Canvas + Sources flyout opens |
| 3–8 (others) | `#canvas` | Canvas + respective flyout |
| 9 Validate | `#validate` | Validate page |
| 10 Preview | `#preview` | Preview page |
| 11 Submit for review | `#submit` | Submit page |
| 12 Start | `#start` | Start page |
| 13 Stop | `#stop` | Stop page |
| 14 Resume or restart | `#restart` | Resume page |
| 15 Deploy a changed job | `#upgrade` | Deploy page |
| 16 Run & monitor | `#monitor` | Monitor page |
| 17 Settings | `#settings` | Settings page |
| 18 History | `#history` | History page |

### T-58 Direct URL with hash restores correct page

| | |
|---|---|
| **Steps** | Reload with `etl-flink.html#history` in the URL. |
| **Expected** | History page is shown immediately without flashing to canvas first. |

### T-59 Back to ETL Studio link

| | |
|---|---|
| **Steps** | Click **← Back to ETL Studio** at the bottom of the left nav. |
| **Expected** | Navigates to `index.html`. |

### T-60 Canvas tabs (Design / Run & monitor / History)

| | |
|---|---|
| **Steps** | From the canvas (item 1), click the **Run & monitor** tab at the top. Then click **History**. Then click **Design**. |
| **Expected** | Each click shows the correct view. Active tab is underlined in blue. |

---

## Appendix — Quick smoke test sequence

Run this in under 5 minutes to verify all core functions in one pass:

1. Open `etl-flink.html` — canvas loads blank (or restores saved state).
2. **Add nodes:** Sources → CDC table → placed as `src_1`.  Transform → Filter → placed as `flt_1`. Doris → Doris Upsert → placed as `tgt_1`.
3. **Connect:** `src_1 → flt_1 → tgt_1` using drag-connect.
4. **Bottom tab → Problems** — should show 0 problems.
5. **Bottom tab → Flink SQL** — SQL is generated.
6. **Validate** — all checks green.
7. **Submit** — canvas resets, navigate to **History** — entry appears with active **Load** button.
8. Click **Load** — canvas is restored with 3 blocks.
9. **Run & monitor** — SVG shows the 3 actual nodes with correct wires.
10. **Start** → Running → **Stop** → Paused → **Resume** → Running.
11. Reload the page — job name and canvas blocks still present.
