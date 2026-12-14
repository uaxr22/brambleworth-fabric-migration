# 03 · Hands-on guide: migrating Synapse to Microsoft Fabric with PySpark

This tutorial walks through the full migration for **Brambleworth Brands Ltd**, a made-up company. You start from a legacy Synapse dedicated SQL pool. You finish with a tested, CI/CD-deployed medallion lakehouse in Microsoft Fabric. Each lab says what to do, why you're doing it, and how to check that it worked.

| Lab | You will… | Time |
|---|---|---|
| [0](#lab-0--prerequisites) | Set up tools and access | 30 min |
| [1](#lab-1--run-the-project-locally) | Clone the repo and run the PySpark tests locally | 20 min |
| [2](#lab-2--inventory-the-legacy-estate) | Inventory the Synapse estate and plan waves | 30 min |
| [3](#lab-3--create-the-dev-workspace-and-deploy-the-items) | Create the DEV workspace and deploy the items | 30 min |
| [4](#lab-4--initial-load-day-1) | Run the initial load (day 1) and explore the medallion | 30 min |
| [5](#lab-5--how-the-t-sql-was-converted) | Read the T-SQL → PySpark conversions side by side | 45 min |
| [6](#lab-6--incremental-load-day-2-scd2-merge-quarantine) | Run an incremental load: SCD2, MERGE, deletes, quarantine | 30 min |
| [7](#lab-7--copy-real-history-from-synapse) | Copy real history from Synapse (`pl_01`) | 30 min |
| [8](#lab-8--convert-a-legacy-object-yourself) | Convert a legacy view yourself, test it and raise a PR | 60 min |
| [9](#lab-9--set-up-cicd-dev--test--prod) | Set up CI/CD with GitHub Actions and fabric-cicd | 60 min |
| [10](#lab-10--serve-direct-lake-and-repoint-reports) | Serve the data through Direct Lake and repoint reports | 30 min |
| [11](#lab-11--operate-schedule-monitor-maintain) | Schedule, monitor and maintain | 20 min |

---

## Lab 0 · Prerequisites

| Need | Notes |
|---|---|
| A Microsoft Fabric capacity (F2 or larger) or a Fabric trial | Tenant admin must allow *Users can create Fabric items* |
| GitHub account and a fork or clone of this repo | |
| Python **3.11** and Java **17** (Temurin) | Same versions as Fabric Runtime 1.3. On Windows, WSL2 is easiest. |
| Azure CLI (`az`) | Used by `deploy/deploy.py` for local deployment |
| *(Lab 7 only)* Access to a Synapse dedicated SQL pool | Without one, `nb_00` simulates the legacy extract |
| *(Lab 9 only)* Rights to create an Entra app registration, or an admin who can | |

---

## Lab 1 · Run the project locally

**Why:** every transformation is plain PySpark in `src/bwb_fabric`, so you can prove logic on your laptop in seconds before spending Fabric capacity.

```bash
git clone https://github.com/<you>/brambleworth-fabric-migration.git
cd brambleworth-fabric-migration
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

ruff check .                                   # lint
python scripts/validate_fabric_items.py        # static checks on Fabric item definitions
pytest -q                                      # parquet mode (fast, no extra jars)
BWB_TABLE_FORMAT=delta pytest -q               # real Delta Lake MERGE (downloads delta jars once)
```

**Expected:** `16 passed`. The key test is `tests/test_end_to_end.py`. It runs the whole nightly chain twice (day 1, then day 2) against local folders and checks that the Fabric output matches an independent Python implementation of the legacy rules.

**Repo tour:**

```
legacy/synapse/      the T-SQL being migrated (tables, procs, views, orchestration)
src/bwb_fabric/      the PySpark library: one module per concern, all unit-tested
workspace/           Fabric items in Git format (lakehouses, notebooks, pipelines, parameter.yml)
tests/               pytest suite (transforms, end-to-end parity, item validation)
deploy/              fabric-cicd deployment + pipeline smoke-test scripts
.github/workflows/   CI (PR checks) and CD (DEV → TEST → PROD)
migration/           object inventory, wave plan, Synapse copy config
docs/                this guide, architecture, playbook, runbooks, ADRs
```

---

## Lab 2 · Inventory the legacy estate

**Why:** you can't migrate what you haven't catalogued. The inventory drives wave planning, effort estimates and sign-off.

1. Connect to the Synapse pool in SSMS or Azure Data Studio and run [`migration/inventory/inventory_queries.sql`](../migration/inventory/inventory_queries.sql):
   * **Query 1:** table sizes and distributions (are there big facts that need sliced copies?)
   * **Query 2:** procs and views with *loops* and *dynamic SQL* flags (complexity signals)
   * **Query 3:** dependencies (what must move together)
   * **Query 4:** who queries the pool (reports and users you'll need to repoint)
2. Record the results in [`migration/inventory/object_inventory.csv`](../migration/inventory/object_inventory.csv). Each row is an object with its wave, Fabric target, notebook, test and status.
3. Plan the **waves** by dependency, lowest risk first:

| Wave | Content | Why this order |
|---|---|---|
| 0 | Ingestion: staging to Bronze | Everything depends on it |
| 1 | Dimensions | Facts need surrogate keys |
| 2 | Facts and control tables | The core numbers, reconciled every night |
| 3 | Aggregates, views, orchestration | Downstream of facts |
| 4 | Reports, then decommission | Only after two clean month-ends |

> 💡 Read the legacy code now: [`legacy/synapse/procs/dw.usp_Load_FactSales.sql`](../legacy/synapse/procs/dw.usp_Load_FactSales.sql). It is the most complex proc and the one Lab 5 converts.

---

## Lab 3 · Create the DEV workspace and deploy the items

Use either option. **Option A** is how developers work day to day. **Option B** is exactly what CI/CD does.

### Option A: Fabric Git integration (developer workflow)

1. In Fabric, go to **Workspaces → New workspace** and create `BWB-DE-DEV-<yourname>`. Assign your capacity or trial.
2. Open **Workspace settings → Git integration**, choose **GitHub** and add a connection with a fine-grained PAT (*Contents: read/write* on the repo).
3. Select the repo, a **feature branch** (for example `feature/<yourname>-lab`), and set **Git folder** to `workspace`.
4. Click **Connect and sync**. Fabric creates the 3 lakehouses, 9 notebooks and 2 pipelines from Git.
5. The notebooks are committed **without a default lakehouse**: the code finds `LH_Bronze`, `LH_Silver` and `LH_Gold` in the current workspace at run time, so nothing needs re-binding after a sync. To browse tables or run `%%sql` cells interactively, add a lakehouse from the notebook's Explorer pane; just don't commit that change.

### Option B: deploy with fabric-cicd from your laptop

```bash
pip install -r requirements-deploy.txt
az login --allow-no-subscriptions          # your user needs Contributor+ on the workspace
python deploy/deploy.py --environment DEV --workspace-id <workspace-guid>
```

The workspace GUID is the value after `/groups/` in the workspace URL. `fabric-cicd` publishes the items, resolves every same-workspace reference (each item's `logicalId`) to the real IDs in the target workspace, and applies [`workspace/parameter.yml`](../workspace/parameter.yml) for the rest (workspace marker and connection IDs).

**Check:** the workspace shows `LH_Bronze`, `LH_Silver`, `LH_Gold`, `nb_00` … `nb_99`, `nb_lib_bwb`, `pl_01…` and `pl_10…`.

> ⚠️ `nb_lib_bwb` is **generated** from `src/bwb_fabric`. Never edit it in Fabric; your change would be overwritten. Edit the Python package and run `python scripts/build_lib_notebook.py` instead ([ADR-003](adr/ADR-003-shared-code-via-generated-library-notebook.md)).

---

## Lab 4 · Initial load (day 1)

**Why:** this is the first full load, the equivalent of the go-live history load.

1. **Generate the sample extracts.** Open `nb_00_setup_sample_data`, leave `batch = "day1"` and choose **Run all**.
   * This writes the ERP CSVs to `LH_Bronze/Files/landing/erp/<entity>/batch=day1/`.
   * It also writes `LH_Bronze/Tables/legacy_dw_factsales`, a stand-in for the Synapse `dw.FactSales` extract, used for reconciliation.
2. **Run the pipeline.** Open `pl_10_nightly_medallion` and choose **Run**. Set the parameters to:
   * `load_date` = `2025-11-30`
   * `full_reload` = `false`
   * `run_reconciliation` = `true`
3. Watch the run in **Output** or the **Monitor hub**. Every activity should succeed, including *Reconcile with Synapse*.

**Explore the results.** Open `LH_Gold`, switch to the **SQL analytics endpoint** and run:

```sql
-- star schema row counts
SELECT 'dim_customer' t, COUNT(*) n FROM dim_customer UNION ALL
SELECT 'dim_product', COUNT(*) FROM dim_product UNION ALL
SELECT 'fact_sales', COUNT(*) FROM fact_sales UNION ALL
SELECT 'agg_sales_weekly', COUNT(*) FROM agg_sales_weekly;

-- the Unknown member exists
SELECT * FROM dim_customer WHERE customer_key = -1;

-- top categories by channel, last full week
SELECT TOP 20 week_start_date, channel, category, net_sales_gbp, rolling_4wk_avg_net_sales_gbp,
       wow_change_pct, category_rank_in_channel
FROM agg_sales_weekly ORDER BY week_start_date DESC, channel, category_rank_in_channel;
```

Then, in the `LH_Bronze` SQL endpoint:

```sql
SELECT * FROM ops_run_log ORDER BY logged_at;          -- one row per step
SELECT * FROM ops_reconciliation ORDER BY year_month;  -- 11 months, all MATCH
SELECT * FROM ops_dq_results;                          -- 0 failures on day 1
```

Also look at `Files/landing/erp`: it's now empty, because the files were moved to `Files/archive/erp/<entity>/<run_id>/`. If you re-run `nb_10`, it ingests nothing. That is the idempotency requirement FR-01.

---

## Lab 5 · How the T-SQL was converted

Open each legacy file next to its PySpark version. The full pattern catalogue is in the [conversion playbook](04-tsql-to-pyspark-conversion-playbook.md). The key conversions are below.

### 5.1 Dedupe with `ROW_NUMBER()` → `Window`

```sql
-- legacy (usp_Load_FactSales)
ROW_NUMBER() OVER (PARTITION BY UPPER(LTRIM(RTRIM(OrderId))), LineNo ORDER BY LastModified DESC) AS rn
... WHERE rn = 1
```
```python
# bwb_fabric/silver.py
w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
```
**Gotcha:** the Synapse collation was case-insensitive (`CI_AS`), but Spark compares strings case-sensitively. Normalising keys with `upper(trim())` *before* the window keeps the legacy behaviour.

### 5.2 Silent `WHERE` filters → named data-quality rules and a quarantine table

The legacy proc dropped bad rows with eight `AND` conditions, so nobody knew how many rows were lost. Now each condition is a `Rule` in `quality.SALES_LINE_RULES`. `apply_rules` splits the data into valid and quarantined rows (with the reasons), and `summarise_rules` writes counts to `ops_dq_results`. The *valid* set is identical to the legacy filter, so parity holds, and the losses are now visible.

### 5.3 SCD2: `UPDATE` + `INSERT` in a transaction → a pure function and an atomic overwrite

`dimensions.scd2_dimension(current, incoming, …)` returns the **complete** new dimension:

```
history rows (closed)     → unchanged
current rows, unchanged   → unchanged
current rows, changed     → closed: effective_to = load_date - 1, is_current = false
new versions              → opened: effective_from = load_date, new surrogate key
brand-new members         → opened: effective_from = 1900-01-01  (so old facts still resolve)
```

The job overwrites `dim_customer` in one Delta commit, which replaces `BEGIN TRAN … COMMIT`. Because the function is pure, `test_scd2_change_expires_old_and_opens_new_version` covers expiry, new members, untouched members, key uniqueness and **idempotency** (a second run with the same data changes nothing).

### 5.4 `IDENTITY(1,1)` → max key + `row_number()`

See [ADR-002](adr/ADR-002-surrogate-keys.md). Keys stay integers, so they line up with legacy keys during the parallel run and Power BI relationships stay cheap. This is safe because each dimension has exactly one writer.

### 5.5 CTAS to `#temp` + `DELETE`/`INSERT` → Delta `MERGE`

```python
# bwb_fabric/storage.merge_upsert (called by run_gold_fact_sales)
target.alias("t").merge(df.alias("s"), "t.order_id = s.order_id AND t.line_no = s.line_no")
      .whenMatchedDelete(condition="s.order_status = 'CANCELLED'")      # cancellations
      .whenMatchedUpdateAll()                                           # amendments
      .whenNotMatchedInsertAll(condition="NOT (s.order_status = 'CANCELLED')")
      .execute()
```

### 5.6 Rounding parity

T-SQL `ROUND` and Spark `round` both round **half away from zero** (HALF_UP). Spark's `bround` uses banker's rounding and would create penny differences, so don't use it. `test_fact_point_in_time_keys_unknown_member_and_rounding` pins this down: `1 × 0.1250` must give `0.13`.

### 5.7 `@@DATEFIRST`-dependent weeks → explicit ISO weeks

The legacy weekly summary needed `SET DATEFIRST 1`. Forgetting it caused incident INC-2291. In Spark, `date_trunc('week', d)` always returns the Monday, so there is no session setting to forget.

**Exercise:** in a scratch notebook in DEV, run:

```python
%run nb_lib_bwb
```
```python
layout = fabric_layout()
cur = read_table(spark, layout, "gold", "dim_customer")
inc = read_table(spark, layout, "silver", "silver_customer").withColumn(
    "region", F.when(F.col("customer_code") == "C0002", F.lit("Wales")).otherwise(F.col("region")))
preview = scd2_dimension(cur, inc, "customer_code", CUSTOMER_TRACKED, "customer_key", "2025-12-15",
                         unknown_values={"customer_name": "Unknown", "channel": "Unknown", "region": "Unknown",
                                         "account_manager": "Unknown", "credit_tier": "U"})
display(preview.where("customer_code = 'C0002'"))   # two rows: closed + new; nothing is written
```

---

## Lab 6 · Incremental load (day 2): SCD2, MERGE, quarantine

1. Run `nb_00_setup_sample_data` with **`batch = "day2"`**. The day 2 extract contains:
   * 3 customer changes (channel, region, account manager) and 1 new customer
   * 1 product rename and 1 new product
   * 5 quantity amendments, 3 cancellations and 40 new orders
   * 2 exact duplicate rows, 2 invalid rows (a blank customer and a negative quantity)
   * 1 order for a customer that doesn't exist (`C9999`)
2. Run `pl_10_nightly_medallion` with `load_date = 2025-12-01`.
3. Check each behaviour with SQL:

```sql
-- SCD2: C0001 changed channel -> 2 versions, only one current
SELECT customer_key, customer_code, channel, effective_from, effective_to, is_current
FROM LH_Gold.dbo.dim_customer WHERE customer_code = 'C0001' ORDER BY effective_from;

-- SCD1: product renamed in place, same key
SELECT product_key, product_sku, product_name FROM LH_Gold.dbo.dim_product WHERE product_name LIKE '%(New Look)%';

-- Cancelled lines were deleted from the fact by MERGE
SELECT COUNT(*) AS cancelled_in_fact FROM LH_Gold.dbo.fact_sales WHERE order_status = 'CANCELLED';   -- 0

-- Unknown customer -> key -1 (not dropped)
SELECT order_id, customer_key FROM LH_Gold.dbo.fact_sales WHERE order_id = 'SO900003';

-- Quarantine with reasons
SELECT order_id, customer_code, quantity_cases, _dq_errors FROM LH_Silver.dbo.silver_sales_order_line_quarantine;

-- Reconciliation: 12 months, all MATCH
SELECT * FROM LH_Bronze.dbo.ops_reconciliation WHERE run_id = (SELECT MAX(run_id) FROM LH_Bronze.dbo.ops_reconciliation);
```

4. **Time travel.** Delta keeps the version from before the MERGE. In a notebook:

```python
display(spark.sql(f"DESCRIBE HISTORY delta.`{fabric_layout().table('gold', 'fact_sales')}`"))
```

**Try a failure:** in `LH_Bronze` (SQL endpoint is read-only, so use a notebook), change one row of `legacy_dw_factsales` and re-run `nb_90_reconciliation`. It raises an error and `ops_reconciliation` shows `MISMATCH` for that month. That is the gate that stops a bad migration reaching sign-off.

---

## Lab 7 · Copy real history from Synapse

Skip this lab if you don't have a Synapse pool.

1. In Fabric, go to **Settings → Manage connections and gateways → New connection**. Choose **Azure Synapse Analytics (SQL DW)**, enter the server `bwb-syn-prod.sql.azuresynapse.net` and database `BWB_DW`, and authenticate as a service principal or with OAuth. Share the connection with the deployment service principal.
2. Open `pl_01_migrate_history_from_synapse`, select the **Copy Synapse table to Bronze** activity inside the ForEach, and on the **Source** tab choose the connection you just created. Save, then commit from **Source control** (this writes the DEV connection ID to Git). For CI/CD, uncomment the Synapse entry in [`workspace/parameter.yml`](../workspace/parameter.yml) and add the TEST and PROD connection IDs. The pipeline is committed without a connection on purpose: an unknown connection ID blocks Git sync.
3. Run `pl_01_migrate_history_from_synapse`. The `tables` parameter defaults to the `dw` tables; [`migration/config/tables_to_migrate.json`](../migration/config/tables_to_migrate.json) shows the format. For very large facts, add a `filter` such as `WHERE OrderDateKey BETWEEN 20240101 AND 20241231` and run one slice at a time.
4. The pipeline writes `LH_Bronze.legacy_dw_*` tables. From now on, `nb_90` reconciles the **real** Synapse numbers against Fabric every night of the parallel run.

> Throughput tip: a Copy activity reading from a dedicated pool is limited by the pool's DWU and concurrency slots. Scale the pool up for the copy window, keep the ForEach `batchCount` at 4 or below, and copy facts in yearly slices.

---

## Lab 8 · Convert a legacy object yourself

**Task:** convert [`dw.vw_RetailerSalesPerformance`](../legacy/synapse/views/dw.vw_RetailerSalesPerformance.sql). It's a view that uses `CROSS APPLY (SELECT TOP 1 … ORDER BY …)` to find each customer's last order date.

1. **Branch:** `git checkout -b feature/wave3-retailer-performance`
2. **Write the transformation** in a new module `src/bwb_fabric/retailer.py`:

```python
"""Conversion of dw.vw_RetailerSalesPerformance."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def retailer_sales_performance(fact: DataFrame, dim_date: DataFrame, dim_customer: DataFrame,
                               as_of_date: str) -> DataFrame:
    # Customer attributes from the *current* version; facts from all versions of that customer
    cur = dim_customer.where("is_current").select("customer_code", "customer_name", "channel", "region")
    keys = dim_customer.select("customer_key", "customer_code")
    f = (fact.where("order_status <> 'CANCELLED'")
             .join(dim_date.select("date_key", "date", "fiscal_year"), F.col("order_date_key") == F.col("date_key"))
             .join(keys, "customer_key"))
    # CROSS APPLY (SELECT TOP 1 ... ORDER BY date DESC) -> max() per customer over ALL dates
    last_order = f.groupBy("customer_code").agg(F.max("date").alias("last_order_date"))
    current_fy = dim_date.where(F.col("date") == F.to_date(F.lit(as_of_date))).select("fiscal_year")
    ytd = (f.join(current_fy, "fiscal_year")
            .groupBy("customer_code")
            .agg(F.sum("net_sales_gbp").alias("net_sales_ytd_gbp"),
                 F.sum("gross_margin_gbp").alias("gross_margin_ytd_gbp")))
    return (ytd.join(last_order, "customer_code").join(cur, "customer_code")
               .withColumn("days_since_last_order",
                           F.datediff(F.to_date(F.lit(as_of_date)), "last_order_date")))
```

   > Note the argument order: `DATEDIFF(DAY, start, end)` in T-SQL is `datediff(end, start)` in Spark.

3. **Add it to the library build:** append `"retailer"` to `MODULE_ORDER` in `scripts/build_lib_notebook.py` (before `"jobs"`) and add a `run_gold_retailer_performance` job in `jobs.py`.
4. **Write a unit test** in `tests/test_transforms.py`, covering at least: cancelled lines excluded, last order date taken across all fiscal years, and an SCD2 customer with two keys rolled up to one row.
5. **Regenerate and check:**
   ```bash
   python scripts/build_lib_notebook.py && ruff check . && pytest -q
   ```
6. **Add a thin notebook** `workspace/nb_55_gold_retailer_performance.Notebook/`. Copy `nb_50`'s folder, change `.platform` `displayName`, generate a new `logicalId` (`python -c "import uuid; print(uuid.uuid4())"`) and call your job. Add an activity after *Gold weekly summary* in `pl_10…/pipeline-content.json`.
7. **Update** `object_inventory.csv` (set status to `Done`), then push and open a PR. CI lints, validates the items and runs the tests on Parquet and on Delta.

---

## Lab 9 · Set up CI/CD (DEV → TEST → PROD)

```mermaid
flowchart LR
  PR[Pull request] --> CI[CI: ruff · lib-sync check · item validation · pytest parquet+delta]
  CI -->|merge to main| CD
  subgraph CD[CD workflow]
    T[Deploy TEST<br/>+ smoke: nb_00 day1, pl_10, reconciliation] --> P[Deploy PROD<br/>approval required]
  end
```

> ⚡ **Shortcut:** `scripts/setup_cicd.sh` does steps 1–4 in one run on your own machine (needs `az login`, `gh auth login` and `jq`):
> ```bash
> FABRIC_CAPACITY_ID=<capacity-guid> ./scripts/setup_cicd.sh      # creates the workspaces
> # or reuse existing ones: DEV_WORKSPACE_ID=.. TEST_WORKSPACE_ID=.. PROD_WORKSPACE_ID=.. ./scripts/setup_cicd.sh
> ```
> A Fabric admin still has to enable *Service principals can use Fabric APIs* in the tenant settings.

1. **Create three workspaces:** `BWB-DE-DEV`, `BWB-DE-TEST`, `BWB-DE-PROD`.
2. **Create the deployment identity** in Entra ID: **App registrations → New**, named `sp-bwb-fabric-deploy`.
   * Under **Certificates & secrets → Federated credentials**, add *GitHub Actions deploying Azure resources* three times, with **Entity type: Environment** set to `dev`, `test` and `prod` for your repo. Fill in the **Organization ID** and **Repository ID** too (from `gh api repos/<owner>/<repo> --jq '.owner.id, .id'`): GitHub now sends subjects in the form `repo:<owner>@<owner_id>/<repo>@<repo_id>:environment:<env>`, and the older `repo:<owner>/<repo>:environment:<env>` form fails with `AADSTS700213: No matching federated identity record`.
   * Add the app to a security group that the Fabric admin allows under *Tenant settings → Developer settings → Service principals can use Fabric APIs*.
   * In each workspace, go to **Manage access** and add the app as **Admin** (or Member).
3. **Create the GitHub Environments.** In the repo, go to **Settings → Environments** and create `dev`, `test` and `prod`. In each, add these **variables** (they are identifiers, not secrets):
   * `FABRIC_WORKSPACE_ID`: that environment's workspace GUID
   * `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`

   Add protection rules: `test` needs 1 required reviewer; `prod` needs 2 reviewers and *Deployment branches: main only*.
4. **Protect `main`.** Go to **Settings → Branches → Add rule**, then require a PR and require the status checks *Lint + validate Fabric items*, *PySpark tests (parquet)* and *PySpark tests (delta)*.
5. **Merge a PR.** The `CD` workflow runs CI again, waits for approval, deploys to TEST and smoke-tests it (loads day-1 sample data with `nb_00`, then runs `pl_10`, which must pass reconciliation), then waits for approval and deploys to PROD (excluding `nb_00`). DEV is not a CD target: it is Git-connected to `main` and picks up changes through **Source control → Update all**.

Details, branching model and rollback are in [05 · CI/CD and Git workflow](05-cicd-and-git-workflow.md).

---

## Lab 10 · Serve Direct Lake and repoint reports

1. In `LH_Gold`, choose **New semantic model**, name it `SM_BWB_Sales` and select `fact_sales`, `dim_customer`, `dim_product`, `dim_date` and `agg_sales_weekly`.
2. Create these relationships, each many-to-one with single direction:
   * `fact_sales[customer_key] → dim_customer[customer_key]`
   * `fact_sales[product_key] → dim_product[product_key]`
   * `fact_sales[order_date_key] → dim_date[date_key]`
3. Mark `dim_date` as a date table, then add measures:
   ```DAX
   Net Sales = SUM ( fact_sales[net_sales_gbp] )
   Gross Margin % = DIVIDE ( SUM ( fact_sales[gross_margin_gbp] ), [Net Sales] )
   Net Sales FYTD = TOTALYTD ( [Net Sales], dim_date[date], "3/31" )
   ```
4. Repoint each legacy report: open it in Power BI Desktop and **rebind** it to `SM_BWB_Sales` (live connection), or recreate its visuals on the new model. Ask the business owner to compare totals against the legacy report for the same month before they sign it off.
5. Gold tables are written with **V-Order** (`spark.sql.parquet.vorder.default=true` in `nb_30`, `nb_40` and `nb_50`), which is the layout Direct Lake reads fastest.

---

## Lab 11 · Operate: schedule, monitor, maintain

* **Schedule:** in `pl_10_nightly_medallion`, open **Schedule** and set it to daily at 02:00 Europe/London. Create a second schedule that runs `nb_99_table_maintenance` weekly on Sunday at 04:00.
* **Alerting:** the pipeline's `Fail - <stage>` activities make failures visible in the Monitor hub. To be notified, add an *Office 365 Outlook* or *Teams* activity after each Fail path, or set up a Data Activator (Reflex) alert on `ops_run_log`.
* **Daily health queries** (`LH_Bronze` SQL endpoint):

```sql
-- failed or skipped steps in the last 7 days
SELECT * FROM ops_run_log WHERE status <> 'SUCCEEDED' AND logged_at > DATEADD(day, -7, GETDATE());

-- DQ trend: failed rows per rule per day
SELECT CAST(checked_at AS date) d, rule_name, SUM(failed_rows) failed
FROM ops_dq_results GROUP BY CAST(checked_at AS date), rule_name ORDER BY d DESC;
```

* **Full rebuild of the fact** (after a logic fix): run `pl_10` with `full_reload = true`. Silver keeps the current state, so this rebuilds Gold without re-reading the extracts.

---

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `%run nb_lib_bwb` fails with *notebook not found* | `nb_lib_bwb` wasn't deployed, or it has a different name. Re-sync or redeploy. |
| Git sync fails with *Missing Dependencies … Lakehouse* | A notebook or pipeline references a lakehouse ID that isn't a `logicalId` from a `.platform` file in the repo. Run `python scripts/validate_fabric_items.py`; it reports the offending reference. |
| `getWithProperties` raises *Artifact not found* | The lakehouse isn't in the **same** workspace as the notebook, or it was renamed. Names must be `LH_Bronze`, `LH_Silver` and `LH_Gold`. |
| Bronze run fails with `FAILFAST` / malformed record | The extract doesn't match `schemas.LANDING_SCHEMAS`. Fix it at the source, or version the schema. Don't relax to `PERMISSIVE`. |
| Reconciliation `MISMATCH` | Compare `diff_*` columns in `ops_reconciliation`, then drill in: `legacy_dw_factsales` against `fact_sales` for that month. Common causes are a different filter, rounding (`bround`), or a missing case-normalisation. |
| CI: *nb_lib_bwb is out of date* | Run `python scripts/build_lib_notebook.py` and commit the result. |
| CD: Azure login fails with `AADSTS700213` | The federated credential subject doesn't match. The error shows the subject GitHub sent; copy it exactly into the credential (see Lab 9). |
| CD: `401/403` from Fabric API | The service principal isn't a workspace Admin or Member, or the tenant setting doesn't include its group, or the federated credential's environment name doesn't match. |
| Delta tests fail locally with *module not found io.delta* | Maven Central is unreachable from your network. Run in parquet mode locally; CI runs Delta. |
