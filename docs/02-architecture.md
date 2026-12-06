# 02 · Architecture

## 1. Current state (legacy)

```mermaid
flowchart LR
    ERP[(ERP)] -->|nightly CSV| ADLS[ADLS Gen2<br/>landing/erp]
    ADF[ADF trigger 02:00] -->|Stored Proc activity| P[dw.usp_Run_Nightly_Load]
    ADLS -->|COPY INTO| STG[stg.* tables<br/>truncate & load]
    P --> STG
    STG -->|T-SQL procs| DW[dw.* star schema<br/>DimCustomer SCD2 · DimProduct · FactSales · SalesSummaryWeekly]
    DW -->|DirectQuery| PBI[Power BI]
    subgraph Synapse dedicated SQL pool BWB_DW
      STG
      DW
    end
```

## 2. Target state (Microsoft Fabric)

```mermaid
flowchart LR
    ERP[(ERP)] -->|nightly CSV| LAND
    SYN[(Synapse dedicated pool<br/>during migration only)] -->|pl_01 Copy activity| LEG

    subgraph WS[Fabric workspace BWB-DE-PROD - capacity F64, UK South]
      subgraph BRZ[LH_Bronze]
        LAND[Files/landing/erp] --> B[bronze_erp_*<br/>append-only + audit cols]
        LEG[legacy_dw_* tables]
        OPS[ops_run_log · ops_etl_watermark<br/>ops_dq_results · ops_reconciliation]
      end
      subgraph SLV[LH_Silver]
        S[silver_customer · silver_product<br/>silver_sales_order_line]
        Q[silver_sales_order_line_quarantine]
      end
      subgraph GLD[LH_Gold]
        G[dim_date · dim_customer SCD2 · dim_product SCD1<br/>fact_sales · agg_sales_weekly]
      end
      B -->|nb_20| S
      B -->|nb_20 DQ fail| Q
      S -->|nb_30 / nb_40 / nb_50| G
      LEG -. nb_90 reconcile .- G
      PL[pl_10_nightly_medallion] -.orchestrates.-> B
      G --> SQLEP[SQL analytics endpoint]
      G --> SM[Direct Lake semantic model]
    end
    SM --> PBI[Power BI reports]
    SQLEP --> ADHOC[Analysts / T-SQL users]
```

### Components

| Layer | Item | Purpose |
|---|---|---|
| Storage | **OneLake**: three Lakehouses (`LH_Bronze`, `LH_Silver`, `LH_Gold`) | Delta tables. Separate lakehouses give per-layer permissions and clear lineage. |
| Compute | **Spark notebooks** (Fabric Runtime 1.3: Spark 3.5, Delta 3.2, Python 3.11) | All transformations, written in PySpark |
| Shared code | `nb_lib_bwb`, generated from `src/bwb_fabric` | One tested library. Each notebook loads it with `%run nb_lib_bwb`. See [ADR-003](adr/ADR-003-shared-code-via-generated-library-notebook.md). |
| Orchestration | **Data Pipelines** `pl_01`, `pl_10` | Historical copy and nightly orchestration, with retries and failure paths |
| Serving | SQL analytics endpoint and Direct Lake semantic model | T-SQL read access for existing users; fast Power BI without import refresh |
| DevOps | GitHub, GitHub Actions, `fabric-cicd` | PR checks, then automated promotion DEV → TEST → PROD |

## 3. Why Lakehouse and Spark rather than a Fabric Warehouse

See [ADR-001](adr/ADR-001-lakehouse-pyspark-over-warehouse-tsql.md). In short, the brief is to *refactor T-SQL into PySpark*. Spark lets us unit test transformations, removes row-by-row patterns and handles both files and tables. T-SQL consumers lose nothing: each Lakehouse exposes a read-only **SQL analytics endpoint**. If a team later needs T-SQL writes, a Fabric Warehouse can query `LH_Gold` across databases without copying data.

## 4. Medallion contract

| Layer | Grain and shape | Write pattern | Retention |
|---|---|---|---|
| Bronze | Source-shaped, every version of every row, typed by schema | Append | Kept indefinitely (replayable) |
| Silver | One current row per business key; cleansed and conformed | Delta `MERGE` upsert | Current state; Delta history 7 days |
| Gold | Star schema and aggregates; surrogate keys | Dimensions: atomic overwrite. Fact: `MERGE`. Aggregates: overwrite. | Current, plus SCD2 history in `dim_customer` |

## 5. Nightly data flow (`pl_10_nightly_medallion`)

```mermaid
flowchart LR
  A[Bronze ingest<br/>nb_10] --> B[Silver conform<br/>nb_20] --> C[Gold dimensions<br/>nb_30] --> D[Gold fact_sales<br/>nb_40] --> E[Weekly summary<br/>nb_50] --> F{run_reconciliation?}
  F -->|true| G[Reconcile with Synapse<br/>nb_90 - fails on mismatch]
  A & B & C & D & E -.on failure.-> X[Fail activity<br/>BWB-ETL-001]
```

Every activity receives `run_id = @pipeline().RunId`, so all rows written in one run can be traced through `_run_id` and `ops_run_log`.

## 6. Environments and security

| | DEV | TEST | PROD |
|---|---|---|---|
| Workspace | `BWB-DE-DEV` | `BWB-DE-TEST` | `BWB-DE-PROD` |
| Capacity | F8 (shared) | F16 | F64 (also covers Power BI viewers) |
| Git | Connected to feature branches for developers | Deployed by CI/CD only | Deployed by CI/CD only, with approval |
| Who has access | Data engineers: Contributor | Engineers: Viewer; SPN: Admin | Engineers: Viewer; SPN: Admin; Report consumers: access through the semantic model only |

* **Deployment identity:** an Entra app registration with a **federated credential per GitHub Environment** (OIDC), so no secret is stored. The tenant setting *Service principals can use Fabric APIs* must be enabled for a security group that contains the app.
* **No GUIDs in code:** notebooks find lakehouse paths at run time with `notebookutils.lakehouse.getWithProperties()`. Item references use `logicalId`s, which Fabric Git sync and fabric-cicd resolve per workspace; `workspace/parameter.yml` handles the rest (connection IDs).
* **Data residency:** the capacity is in UK South and OneLake data stays in-region.

## 7. Performance design

| Legacy technique | Fabric equivalent |
|---|---|
| `DISTRIBUTION = HASH(OrderId)` | Not needed. Spark shuffles at run time, and AQE (on by default) handles skew and partition coalescing. |
| `REPLICATE` small dimensions | Spark broadcasts joins to small dimensions automatically (they are under 10 MB) |
| Clustered columnstore index | Delta/Parquet columnar storage, plus **V-Order** on Gold for Direct Lake (`spark.sql.parquet.vorder.default=true`) |
| Partitioning by `OrderDateKey` | Not partitioned: the data is well under 1 TB, and small partitions hurt. Add liquid clustering or Z-order on `order_date_key` if `fact_sales` grows past about 1 billion rows. |
| `UPDATE STATISTICS` / index rebuild | `nb_99_table_maintenance`: `OPTIMIZE` (compaction) and `VACUUM` weekly |
| Scalar UDF `fn_ProperCase` | Built-in `initcap` (runs in the JVM, no Python UDF overhead) |
| `WHILE` loop for `DimDate` | `sequence()` + `explode`, set-based |
