# ADR-002 · Surrogate keys: max + row_number

**Status:** Accepted · **Date:** 2026-01-14

## Context
Legacy dimensions used `IDENTITY(1,1)` integer keys and `-1` for the Unknown member. In Fabric Spark, the options are:

1. A Delta identity column
2. A hash key (`xxhash64` or `sha2` of the business key)
3. `max(existing key) + row_number()`

## Decision
Use option 3, with the Unknown member fixed at `-1`.

## Rationale
* The keys stay **integers**, which keeps Direct Lake relationships compact and fast.
* Legacy keys can be **seeded** during migration, which helps the parallel-run comparisons.
* Each dimension has exactly **one writer** (`nb_30`, inside a single pipeline), so there is no concurrency risk.
* Hash keys can collide (`xxhash64`) or take far more storage (`sha2` strings). Identity-column support across Fabric engines and Delta writers is still uneven, so we avoid relying on it.

## Consequences
Never run two writers against the same dimension at once. The pipeline orchestrates the dimension step serially to guarantee this. Revisit if a streaming writer is ever added.
