# 01 · Business context and requirements

> **Brambleworth Brands Ltd is a made-up company.** All names, retailers, products and figures are invented for this tutorial.

## 1. Business context

Brambleworth Brands Ltd is a UK consumer goods manufacturer (household cleaning, personal care, snacks and soft drinks; brands *Glimmerwell*, *Seabreeze*, *Moorcroft Bakes*, *Hedgerow Drinks*). It sells through grocery, convenience, wholesale, discounter and online retail accounts across the UK.

Since 2021 the analytics platform has been an **Azure Synapse Analytics dedicated SQL pool** (`BWB_DW`, DW1000c). The ERP exports CSV files to ADLS Gen2 every night. ADF then runs `dw.usp_Run_Nightly_Load`, which:

1. `COPY INTO` the extracts into `stg.*` tables
2. runs T-SQL procedures that build a star schema in `dw.*` (SCD2 customer, SCD1 product, sales fact, weekly summary)
3. serves Power BI reports in DirectQuery mode

### Why migrate now

| Pain point today | Impact |
|---|---|
| The dedicated pool is billed 24×7 but only busy about 3 hours a night | High fixed cost; pausing breaks DirectQuery reports |
| Single-row `WHILE` loops and scalar UDFs (`fn_ProperCase`) | The nightly load takes about 2h 40m and often overruns into the 07:00 sales meeting |
| Bad rows are silently dropped by `WHERE` filters | Finance cannot reconcile ERP to BI; two audit findings |
| No source control or tests; changes made directly in SSMS | Regressions such as INC-2291 (`@@DATEFIRST` week shift) |
| DirectQuery reports are slow (8–20 seconds per visual) | Low adoption among the commercial team |

## 2. Scope

**In scope (this contract, 4–6 months):**

* Migrate every `stg` and `dw` table, procedure and view listed in [`migration/inventory/object_inventory.csv`](../migration/inventory/object_inventory.csv) to Microsoft Fabric.
* Convert the T-SQL logic to PySpark notebooks on a medallion lakehouse (Bronze, Silver, Gold).
* Rebuild the orchestration as Fabric Data Pipelines.
* Copy history from Synapse and prove parity with automated reconciliation.
* Set up Git, CI/CD (DEV, TEST, PROD), standards and a handover to the internal data team.

**Out of scope:** changes to the ERP extract, Power BI report redesign (they are repointed only), and real-time ingestion.

## 3. Functional requirements

| ID | Requirement | Acceptance criteria | Implemented by |
|---|---|---|---|
| FR-01 | Ingest the nightly ERP extracts (customers, products, sales order lines) without data loss | Every landed file is appended to a Bronze table with `_source_file`, `_ingested_at` and `_run_id`. Processed files are archived. Re-running does not duplicate data. | `nb_10_bronze_ingest`, `bronze.py` |
| FR-02 | Enforce the source schema | A malformed file fails the run (`FAILFAST`) instead of loading nulls | `schemas.py` |
| FR-03 | Standardise business keys | Codes are trimmed and upper-cased. The keys `c0004` and `C0004 ` are the same customer. | `silver.py` |
| FR-04 | Keep the latest version of each record | Duplicates and older versions in an extract are removed by `last_modified_ts` | `silver.latest_per_key` |
| FR-05 | Make data quality visible | Each sales-line rule is named. Failing rows go to `silver_sales_order_line_quarantine` with the reasons. Rule counts are written to `ops_dq_results` on every run. | `quality.py` |
| FR-06 | Customer history (SCD type 2) | A change to name, channel, region, account manager or credit tier closes the current row (`effective_to = load date - 1`) and opens a new row. A member's first version is open from 1900-01-01. | `dimensions.scd2_dimension` |
| FR-07 | Product attributes (SCD type 1) | Attributes are overwritten in place, surrogate keys stay stable, and products missing from the extract are kept | `dimensions.scd1_dimension` |
| FR-08 | Unknown members | Every dimension has key `-1`. Facts with an unmatched customer or product load with `-1` and are not dropped. | `dimensions.add_unknown_member`, `facts.py` |
| FR-09 | Point-in-time sales attribution | A sales line joins to the customer version that was valid on its order date | `facts.build_fact_sales` |
| FR-10 | Incremental fact load | Only silver rows added since the watermark are processed. Changed lines are updated, new lines inserted and cancelled lines deleted. | `nb_40`, `storage.merge_upsert` |
| FR-11 | Same measures as legacy | Gross, discount, net, cost and margin match the legacy rounding (HALF_UP, 2 dp) | `facts.py`, `test_transforms.py` |
| FR-12 | UK fiscal calendar | The fiscal year starts on 1 April and is labelled `FY26` for April 2025 to March 2026. ISO weeks start on Monday regardless of session settings. | `dimensions.build_dim_date` |
| FR-13 | Weekly commercial summary | Weekly net sales, margin, cases and order count by channel and category, with a rolling 4-week average, week-on-week % and category rank in channel | `aggregates.py`, `nb_50` |
| FR-14 | Reconciliation with legacy | During the parallel run, monthly row count, cases and net sales must match Synapse within £0.01, or the pipeline fails | `nb_90_reconciliation`, `reconciliation.py` |
| FR-15 | Historical migration | All `dw` tables can be copied from Synapse to `LH_Bronze.legacy_*` in parallel, table by table, and re-run per wave | `pl_01_migrate_history_from_synapse` |
| FR-16 | Orchestration and alerting | One nightly pipeline runs the steps with dependencies, retries and a named failure (`BWB-ETL-001`) | `pl_10_nightly_medallion` |
| FR-17 | Operational logging | Every step writes to `ops_run_log` (run id, step, status, rows) | `storage.log_run` |

## 4. Non-functional requirements

| ID | Requirement | Target |
|---|---|---|
| NFR-01 | Nightly batch duration | Under 45 minutes end to end on an F64 capacity (legacy: 2h 40m) |
| NFR-02 | Data freshness | Gold available by 06:00 every day |
| NFR-03 | Report performance | Direct Lake visuals render in under 2 seconds at P95 |
| NFR-04 | Environment promotion | DEV → TEST → PROD only through CI/CD. There are no manual edits in TEST or PROD. |
| NFR-05 | Testability | Every converted transformation has a unit test. CI runs them on Parquet and on Delta. |
| NFR-06 | Security | Deployment uses a service principal with OIDC (no stored secrets). Workspace roles follow least privilege. Notebooks contain no GUIDs or credentials. |
| NFR-07 | Recoverability | Delta time travel for at least 7 days (`VACUUM` retention 168h). Bronze is append-only and can be replayed. |
| NFR-08 | Maintainability | Notebooks are thin; logic lives in a tested library. Code follows ruff lint and format rules. ADRs record the key design decisions. |
| NFR-09 | Handover | The internal team can run, deploy and extend the platform using these docs alone (see [07](07-handover-and-standards.md)) |

## 5. Stakeholders

| Role | Interest |
|---|---|
| Head of Data (sponsor) | Cost, timeline, risk |
| Commercial Finance | Correct numbers, reconciliation evidence, month-end sign-off |
| Category & Sales teams | Report speed, weekly summary |
| Internal data engineering team (3 FTE) | Takes ownership after handover |
| IT security | Service principals, workspace access, data residency (UK South) |
