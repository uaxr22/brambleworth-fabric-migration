# Brambleworth Brands: Synapse Dedicated SQL Pool → Microsoft Fabric migration

[![CI](../../actions/workflows/ci.yml/badge.svg)](../../actions/workflows/ci.yml) [![CD](../../actions/workflows/cd.yml/badge.svg)](../../actions/workflows/cd.yml)

This is a complete reference implementation and **hands-on tutorial** for migrating a legacy **Azure Synapse Analytics dedicated SQL pool** to **Microsoft Fabric**. It converts T-SQL stored procedures and views into tested **PySpark** notebooks on a medallion **OneLake lakehouse**. Orchestration uses **Fabric Data Pipelines**, and deployment runs through **GitHub Actions + fabric-cicd** (DEV → TEST → PROD).

> Brambleworth Brands Ltd is a **fictitious** UK consumer goods company. All data is generated.

```mermaid
flowchart LR
  ERP[(ERP CSV extracts)] --> B[LH_Bronze<br/>append-only + audit]
  SYN[(Legacy Synapse<br/>dw.*)] -->|pl_01 Copy| B
  B -->|nb_20 cleanse · dedupe · DQ · MERGE| S[LH_Silver]
  S -->|nb_30 SCD1/SCD2 dims<br/>nb_40 fact MERGE<br/>nb_50 aggregates| G[LH_Gold<br/>star schema]
  G --> DL[Direct Lake semantic model → Power BI]
  G -. nb_90 reconcile .- B
```

## What's inside

| Path | Contents |
|---|---|
| [`legacy/synapse/`](legacy/synapse) | The legacy estate: DDL, SCD1/SCD2/fact/summary procs, a `CROSS APPLY` view, orchestration proc |
| [`src/bwb_fabric/`](src/bwb_fabric) | PySpark library: bronze, silver, quality, dimensions (SCD1/SCD2/date), facts, aggregates, reconciliation, jobs |
| [`workspace/`](workspace) | Fabric items in Git format: 3 Lakehouses, 9 notebooks, 2 pipelines, `parameter.yml` |
| [`tests/`](tests) | Unit tests, a day 1 → day 2 **end-to-end parity test** against an independent legacy oracle, and item validation |
| [`.github/workflows/`](.github/workflows) | CI (lint, item validation, pytest on Parquet **and** Delta) and CD (OIDC, approvals, smoke run) |
| [`deploy/`](deploy) | `deploy.py` (fabric-cicd) and `run_pipeline.py` (Fabric REST job API smoke test) |
| [`migration/`](migration) | Object inventory and wave plan, Synapse inventory queries, history-copy config |
| [`docs/`](docs) | Requirements, architecture, **hands-on guide**, conversion playbook, CI/CD, runbook, handover, ADRs |

## Documentation

1. [Business context and requirements](docs/01-functional-requirements.md)
2. [Architecture](docs/02-architecture.md)
3. **[Hands-on guide (Labs 0–11)](docs/03-hands-on-guide.md)**: start here
4. [T-SQL → PySpark conversion playbook](docs/04-tsql-to-pyspark-conversion-playbook.md)
5. [CI/CD and Git workflow](docs/05-cicd-and-git-workflow.md)
6. [Migration plan, parallel run and cut-over](docs/06-migration-runbook.md)
7. [Standards and handover](docs/07-handover-and-standards.md)
8. ADRs: [Lakehouse vs Warehouse](docs/adr/ADR-001-lakehouse-pyspark-over-warehouse-tsql.md) · [Surrogate keys](docs/adr/ADR-002-surrogate-keys.md) · [Shared library](docs/adr/ADR-003-shared-code-via-generated-library-notebook.md)

## Quick start

```bash
pip install -r requirements-dev.txt          # Python 3.11 + Java 17 (matches Fabric Runtime 1.3)
pytest -q                                    # all tests, parquet mode
BWB_TABLE_FORMAT=delta pytest -q             # same tests on Delta Lake

# deploy to your DEV workspace
pip install -r requirements-deploy.txt && az login --allow-no-subscriptions
python deploy/deploy.py --environment DEV --workspace-id <guid>
```

Then in Fabric:

1. Run `nb_00_setup_sample_data` with `batch=day1`.
2. Run `pl_10_nightly_medallion` with `load_date=2025-11-30`.
3. Repeat with `batch=day2` and `load_date=2025-12-01`.
4. Watch the SCD2 versions, MERGE updates and deletes, quarantine and reconciliation (see [Labs 4–6](docs/03-hands-on-guide.md#lab-4--initial-load-day-1)).

## Conversion map

| Legacy (Synapse T-SQL) | Fabric (PySpark) |
|---|---|
| `COPY INTO stg.*` + `TRUNCATE` | `bronze.read_landing` (enforced schema) → append `bronze_erp_*` + archive |
| `dw.usp_Load_DimDate` (`WHILE` loop) | `dimensions.build_dim_date` (`sequence` + `explode`, UK fiscal year) |
| `dw.usp_Load_DimProduct` (SCD1) | `silver.conform_products` + `dimensions.scd1_dimension` |
| `dw.usp_Load_DimCustomer` (SCD2) | `silver.conform_customers` + `dimensions.scd2_dimension` |
| `dw.usp_Load_FactSales` (CTAS + DELETE/INSERT) | `silver.conform_sales_lines` + `quality` rules + `facts.build_fact_sales` + Delta `MERGE` |
| `dw.usp_Build_SalesSummaryWeekly` (CTAS/RENAME, windows) | `aggregates.weekly_sales_summary` |
| `dw.EtlWatermark` / `dw.EtlLog` | `ops_etl_watermark` / `ops_run_log` / `ops_dq_results` / `ops_reconciliation` |
| `dw.usp_Run_Nightly_Load` + ADF trigger | `pl_10_nightly_medallion` |

## Stack

Microsoft Fabric (OneLake, Lakehouse, Spark Runtime 1.3, Data Pipelines, SQL analytics endpoint, Direct Lake) · PySpark 3.5 · Delta Lake 3.2 · pytest · ruff · GitHub Actions · fabric-cicd · Entra ID workload identity federation (OIDC).
