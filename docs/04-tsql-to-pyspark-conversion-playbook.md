# 04 · T-SQL → PySpark conversion playbook

This is a reference for converting Synapse dedicated SQL pool code into Fabric PySpark. Each entry gives the T-SQL pattern, its Spark equivalent and the **behavioural gotcha** that causes reconciliation differences.

## 1. Approach: how to convert a procedure

1. **Read the whole procedure and list its side effects.** Note which tables it writes, its watermarks, its logging, and any `TRUNCATE`.
2. **Separate the *what* from the *how*.** Temp tables, `DISTRIBUTION`, `CTAS`/`RENAME` swaps, `UPDATE STATISTICS` and `BEGIN TRAN` are Synapse mechanics, not business logic. Drop them, because Delta commits are atomic.
3. **Write the business logic as a pure function** (`DataFrame` in, `DataFrame` out) in `src/bwb_fabric/<layer>.py`.
4. **Write the I/O separately** in `jobs.py`, using `storage.write_table` or `storage.merge_upsert`.
5. **Unit test the edge cases** the T-SQL handled implicitly: NULLs, duplicates, case, rounding, and empty input.
6. **Reconcile against legacy output** with `reconciliation.reconcile` before signing the object off.

## 2. Pattern catalogue

### Structure and DDL

| T-SQL (Synapse) | PySpark / Fabric | Gotcha |
|---|---|---|
| `CREATE TABLE … WITH (DISTRIBUTION = HASH(x), CLUSTERED COLUMNSTORE INDEX)` | Not needed: `df.write.format("delta").save(path)` | Don't port distributions. Use V-Order, `OPTIMIZE`, and liquid clustering or Z-order only for very large tables. |
| `DISTRIBUTION = REPLICATE` | Broadcast join happens automatically for small tables; force it with `F.broadcast(dim)` | |
| `PARTITION (col RANGE RIGHT …)` | Usually **no** partitioning below about 1 TB | Over-partitioning produces small files and slow Direct Lake |
| `CTAS #tmp` / `#temp` tables | A DataFrame variable, or `.cache()` / `.localCheckpoint()` if it's reused | Temp tables were also a performance hack; don't recreate them by habit |
| `CTAS new` + `RENAME OBJECT` swap | `write_table(..., mode="overwrite")` | A Delta overwrite is one atomic commit, so readers never see a partial table |
| `IDENTITY(1,1)` | `max(sk) + row_number()` (see [ADR-002](adr/ADR-002-surrogate-keys.md)) | Only safe with a single writer per table |
| `SET IDENTITY_INSERT ON; INSERT -1` | `dimensions.add_unknown_member` | |
| Explicit `NVARCHAR(n)` lengths | `StringType` (no length) | Add a DQ rule if a downstream system needs maximum lengths |
| `DECIMAL(18,2)` | `DecimalType(18,2)` | Spark widens precision in arithmetic; `cast` back at the end like the T-SQL does |

### Queries

| T-SQL | PySpark | Gotcha |
|---|---|---|
| `ISNULL(a, b)` / `COALESCE` | `F.coalesce(a, b)` | `ISNULL` takes the *first* argument's data type; `coalesce` widens. Cast explicitly. |
| `NULLIF(a, b)` | `F.when(a != b, a)` | `F.nullif` exists in 3.5 but fails on unresolved columns in some builds |
| `LTRIM(RTRIM(x))` | `F.trim(x)` | |
| `UPPER`, `LOWER`, `LEN` | `F.upper`, `F.lower`, `F.length` | `LEN` ignores trailing spaces; `length` doesn't |
| `CHARINDEX(a, b)` | `F.instr(b, a)` or `F.locate(a, b)` | Argument order differs |
| `SUBSTRING(x, s, n)` | `F.substring(x, s, n)` | Both are 1-based |
| `CONCAT_WS('\|', …)` | `F.concat_ws('\|', …)` | Both skip NULLs |
| `+` for string concatenation | `F.concat` | `concat` returns NULL if any input is NULL, like `+` with `CONCAT_NULL_YIELDS_NULL ON` |
| `CASE WHEN … END` | `F.when(...).otherwise(...)` | Without `otherwise`, the result is NULL, as in T-SQL |
| `CAST(x AS INT)` on bad input | `x.cast("int")` returns **NULL** | T-SQL raises an error, so add a DQ rule to catch it |
| `TRY_CAST` | `.cast()` | Same NULL-on-failure behaviour |
| `x / y` with two INTs | `/` always returns a double; use `F.floor(x / y)` or `div` | T-SQL integer division truncates |
| `ROUND(x, 2)` | `F.round(x, 2)`, which rounds HALF_UP | **Never** use `F.bround` (banker's) when matching legacy |
| `CONVERT(INT, CONVERT(CHAR(8), d, 112))` | `F.date_format(d, "yyyyMMdd").cast("int")` | |
| `GETDATE()` | `F.current_timestamp()` | Fabric sessions run in UTC; Synapse `GETDATE()` was UTC too, but check any `AT TIME ZONE` logic |
| `CAST(GETDATE() AS DATE)` | `F.current_date()` | Pass `load_date` as a parameter so reruns are deterministic |
| `DATEADD(DAY, n, d)` | `F.date_add(d, n)`; months: `F.add_months` | |
| `DATEDIFF(DAY, a, b)` | `F.datediff(b, a)` | **Argument order is reversed** |
| `DATEDIFF(MONTH, a, b)` | `F.months_between(b, a)` (fractional) | T-SQL counts boundary crossings; floor or ceil carefully |
| `DATEPART(WEEKDAY, d)` | `F.dayofweek(d)` (Sunday = 1) | T-SQL depends on `@@DATEFIRST`; derive ISO values explicitly |
| `DATEPART(ISO_WEEK, d)` | `F.weekofyear(d)` (ISO) | |
| Week start (`DATEADD(DAY, 1-DATEPART(WEEKDAY,d), d)`) | `F.date_trunc("week", d).cast("date")` | Always returns the Monday |
| `HASHBYTES('SHA2_256', …)` | `F.sha2(F.concat_ws("\|", …), 256)` | Coalesce NULLs to a sentinel first, or a NULL attribute won't change the hash |
| `TOP n … ORDER BY` | `.orderBy(...).limit(n)` | |
| `WHERE x NOT IN (subquery)` | `left_anti` join | `NOT IN` with a NULL in the subquery returns nothing in T-SQL; anti-join doesn't. Decide which behaviour is intended. |
| `WHERE EXISTS` / `NOT EXISTS` | `left_semi` / `left_anti` join | |
| String `=` comparison | `==` | Synapse `CI` collation is case-insensitive and ignores trailing spaces; Spark is exact. Normalise keys with `upper(trim())`. |
| `ORDER BY` with NULLs | `asc_nulls_first()` / `desc_nulls_last()` | T-SQL puts NULLs first ascending and last descending |

### Windows and set logic

| T-SQL | PySpark |
|---|---|
| `ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC)` | `F.row_number().over(Window.partitionBy(k).orderBy(F.col(t).desc_nulls_last()))` |
| `RANK` / `DENSE_RANK` | `F.rank()` / `F.dense_rank()` |
| `LAG(x, 1) OVER (…)` / `LEAD` | `F.lag("x", 1).over(w)` / `F.lead` |
| `AVG(x) OVER (… ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)` | `F.avg("x").over(w.rowsBetween(-3, 0))` |
| `… RANGE BETWEEN …` | `w.rangeBetween(...)`. The default frame with `ORDER BY` is RANGE in both T-SQL and Spark. |
| `CROSS APPLY (SELECT TOP 1 … ORDER BY …)` | `row_number()` window with `rn = 1`, or `groupBy().agg(max)` when you only need the value |
| `OUTER APPLY` | The same, with a left join |
| `CROSS APPLY STRING_SPLIT(x, ',')` | `F.explode(F.split(x, ","))` |
| `PIVOT` / `UNPIVOT` | `groupBy().pivot(col, values).agg(...)` / `F.stack` or `df.unpivot` |
| Recursive CTE (hierarchy) | An iterative loop of joins until no new rows, or GraphFrames. Keep the depth bounded. |

### Procedural code

| T-SQL | PySpark | Notes |
|---|---|---|
| `WHILE` loop or cursor over rows | Set-based: `sequence`/`explode`, window functions | The biggest performance win; never loop over rows in Python |
| `WHILE` loop over *tables* or *dates* (batches) | A Python `for` loop over a list, each iteration a set-based job | Fine |
| Scalar UDF (`dbo.fn_ProperCase`) | A built-in function (`initcap`) where possible; otherwise a pandas UDF | Python UDFs serialise row by row and are slow |
| Dynamic SQL `EXEC(@sql)` | Parameterised Python (f-strings for identifiers only), or config-driven loops | Never build SQL from data values |
| `BEGIN TRAN … COMMIT` across tables | No multi-table transactions in Delta. Make each step idempotent, write in dependency order, and watermark last. | `run_gold_fact_sales` sets the watermark only after the MERGE succeeds |
| `TRY … CATCH` + `THROW` | Python `try/except` + `raise`; the pipeline's Fail activity | Never swallow errors in a notebook |
| `@@ROWCOUNT` | `df.count()` before writing, or Delta `operationMetrics` from `DESCRIBE HISTORY` | |
| `INSERT INTO dw.EtlLog` | `storage.log_run` | |
| `MERGE` / `UPDATE FROM` / `DELETE`+`INSERT` | `DeltaTable.merge` (`storage.merge_upsert`) | Make the source unique per key first, or MERGE fails with *multiple source rows matched* |
| `TRUNCATE` + `INSERT` | `mode("overwrite")` | |
| `COPY INTO` from ADLS | `spark.read.schema(...).csv(...)`, or a Copy activity / OneLake shortcut | |

## 3. Worked example: `dw.usp_Load_FactSales`

| Legacy step | Fabric location |
|---|---|
| Read `@Watermark` from `dw.EtlWatermark` | `storage.get_watermark` (table `ops_etl_watermark`) |
| `CTAS #lines`: clean, `ROW_NUMBER` dedupe | `silver.conform_sales_lines` |
| `WHERE` validity filters | `quality.SALES_LINE_RULES` + `apply_rules` (bad rows quarantined, not lost) |
| `CTAS #fact`: point-in-time `LEFT JOIN` dims, `ISNULL(key,-1)`, measures | `facts.build_fact_sales` |
| `DELETE … WHERE EXISTS` + `INSERT … WHERE status <> 'CANCELLED'` | `storage.merge_upsert(..., delete_condition="s.order_status = 'CANCELLED'")` |
| `UPDATE dw.EtlWatermark` | `storage.set_watermark`, after the MERGE |
| `INSERT dw.EtlLog` | `storage.log_run` |

**A deliberate improvement:** the legacy watermark used the source `LastModified`, so rows that arrived late with an older timestamp were skipped forever. Fabric uses the system time each row landed in silver (`_silver_loaded_at`), so nothing arrives "in the past". The reconciliation output shows the two agree on the sample data. Record differences like this in the inventory and agree them with Finance.

## 4. Reconciliation checklist (per object)

- [ ] Row counts match by month and by key business partition
- [ ] Sums of every additive measure match within £0.01
- [ ] Distinct counts of business keys match
- [ ] Unknown-member (`-1`) counts match, or the difference is explained
- [ ] A sample of 20 random keys matches column by column
- [ ] Edge cases tested: NULLs, duplicates, case variants, cancelled or deleted records, and the first and last day of the fiscal year
