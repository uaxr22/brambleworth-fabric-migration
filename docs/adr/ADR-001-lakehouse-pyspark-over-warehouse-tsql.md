# ADR-001 · Lakehouse + PySpark rather than Fabric Warehouse + T-SQL

**Status:** Accepted · **Date:** 2026-01-12

## Context
Fabric offers two targets for the Synapse dedicated pool: a **Warehouse**, which runs T-SQL with fewer code changes, and a **Lakehouse**, which runs Spark. The client's brief asks us to refactor the legacy T-SQL into scalable PySpark. The current procedures include row-by-row loops, scalar UDFs and silent data loss, and none of them have tests.

## Decision
Use three Lakehouses (Bronze, Silver, Gold) with all transformations in PySpark, in a tested Python library. Serve T-SQL readers through each Lakehouse's SQL analytics endpoint and Power BI through Direct Lake.

## Consequences
* ✅ Logic can be unit tested locally and in CI, on Parquet and Delta.
* ✅ The same engine handles files (landing CSVs) and tables, with no separate COPY step.
* ✅ The internal team gains Python and Spark skills that match where Fabric is heading.
* ❌ The SQL endpoint is read-only, so analysts who wrote to `dw` need a Warehouse or their own Lakehouse. If needed, a Fabric Warehouse can query `LH_Gold` across databases.
* ❌ Every procedure has to be rewritten; the rewrite effort is in the migration plan.
