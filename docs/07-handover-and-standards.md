# 07 · Engineering standards and handover

## 1. Naming

| Object | Convention | Example |
|---|---|---|
| Workspace | `BWB-DE-<ENV>` | `BWB-DE-PROD` |
| Lakehouse | `LH_<Layer>` | `LH_Gold` |
| Notebook | `nb_<NN>_<layer>_<purpose>`; NN gives execution order | `nb_40_gold_fact_sales` |
| Pipeline | `pl_<NN>_<purpose>` | `pl_10_nightly_medallion` |
| Bronze table | `bronze_<source>_<entity>` | `bronze_erp_sales_order_lines` |
| Silver table | `silver_<entity>` (singular) | `silver_customer` |
| Gold | `dim_*`, `fact_*`, `agg_*` | `agg_sales_weekly` |
| Ops tables | `ops_*` in `LH_Bronze` | `ops_run_log` |
| Columns | `snake_case`, with units in the name (`_gbp`, `_cases`); technical columns start with `_` | `net_sales_gbp`, `_ingested_at` |
| Surrogate keys | `<entity>_key` (long); `-1` = Unknown | `customer_key` |

## 2. Code standards

* **Thin notebooks:** parameters cell, `%run nb_lib_bwb`, one `run_*` call, then `notebookutils.notebook.exit(json)`. Business logic does not belong in notebooks.
* **Pure transformations:** functions in `src/bwb_fabric` take and return DataFrames and do no I/O; I/O lives in `jobs.py` and `storage.py`.
* **No hard-coded IDs or paths:** use `fabric_layout()`. Put metadata IDs in `parameter.yml`.
* **Idempotent jobs:** re-running a step with the same input must not change the result. Tests check this for SCD2, and the end-to-end test checks it for Bronze.
* **Explicit schemas** at Bronze, and explicit `cast`s for every Gold measure.
* **No Python UDFs or `collect()`** on large data, and no row loops.
* **Every change has a test.** Every legacy conversion has a reconciliation.
* Lint and format with `ruff` (line length 120). CI enforces this.

## 3. Definition of done (per converted object)

- [ ] Logic in `src/bwb_fabric`, with unit tests for edge cases
- [ ] `nb_lib_bwb` regenerated; notebook and pipeline updated
- [ ] Reconciled against legacy, with evidence attached to the PR
- [ ] Playbook updated for any new pattern or gotcha
- [ ] `object_inventory.csv` status updated
- [ ] Deployed to TEST through CD and smoke run green

## 4. Handover plan

| Week | Activity | Owner |
|---|---|---|
| 18 | Walk through this repo, the architecture and the ADRs; each internal engineer runs Labs 1–6 alone | Lead DE plus team |
| 18 | Internal engineer converts `vw_RetailerSalesPerformance` (Lab 8) with pairing support | Internal DE |
| 19 | Internal team runs a full release: PR → CD → PROD approval | Internal DE (lead DE observing) |
| 19 | Failure drills: break the reconciliation in TEST, roll back with time travel, run a full reload | Internal DE |
| 20 | Transfer ownership: GitHub repo admin, Environment reviewers, workspace Admin, on-call rota, Fabric capacity alerts | Head of Data |

## 5. Operational runbook (quick reference)

| Task | How |
|---|---|
| Rerun a failed night | Fix the cause, then in the Monitor hub choose **Rerun** on `pl_10` (watermarks make it safe), or run it manually with the same `load_date` |
| Backfill a late extract | Drop the files into `Files/landing/erp/<entity>/`, then run `pl_10` |
| Investigate DQ rejections | Query `LH_Silver.silver_sales_order_line_quarantine` by `_run_id`; fix at the source and resend |
| Add a DQ rule | Add a `Rule` to `quality.SALES_LINE_RULES` with a test, then open a PR |
| Add a new source entity | Add its schema to `LANDING_SCHEMAS` and `LANDING_ENTITIES`, add a silver `conform_*` function, then tests and a PR |
| Capacity throttling | Check the Fabric Capacity Metrics app; move `nb_99` and backfills outside 01:00–06:00 |
