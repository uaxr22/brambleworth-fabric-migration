# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_lib_bwb - shared library (v1.0.0)
#
# **GENERATED FILE - DO NOT EDIT IN FABRIC.** Source: `src/bwb_fabric/` in Git.
# Regenerate with `python scripts/build_lib_notebook.py`.
#
# Use from other notebooks with `%run nb_lib_bwb`.

# CELL ********************

# ---- bwb_fabric.config ----
"""Lakehouse layout and runtime configuration.

Every job receives a ``Layout`` instead of hard-coded paths. In Fabric the layout
is resolved at runtime from the workspace the notebook is running in, so the same
code runs unchanged in DEV, TEST and PROD. Locally (unit tests) the layout points
at a temporary folder.
"""

from dataclasses import dataclass, field

LAKEHOUSES = {"bronze": "LH_Bronze", "silver": "LH_Silver", "gold": "LH_Gold"}

# Business constants carried over from the legacy Synapse ETL (dw.EtlConfig).
UNKNOWN_MEMBER_KEY = -1
HIGH_DATE = "9999-12-31"
FISCAL_YEAR_START_MONTH = 4  # UK fiscal year starts in April
LANDING_ENTITIES = ("customers", "products", "sales_order_lines")


@dataclass(frozen=True)
class Layout:
    """Physical locations of the medallion layers.

    ``roots`` maps layer name -> lakehouse root URI, e.g.
    ``abfss://<ws>@onelake.dfs.fabric.microsoft.com/<lakehouse-id>``.
    ``table_format`` is ``delta`` in Fabric. Local unit tests may use ``parquet``
    when Delta jars are not available; production code paths are identical
    apart from the merge implementation (see ``io.merge_upsert``).
    """

    roots: dict
    table_format: str = "delta"
    options: dict = field(default_factory=dict)

    def table(self, layer: str, name: str) -> str:
        return f"{self.roots[layer]}/Tables/{name}"

    def files(self, layer: str, relative: str = "") -> str:
        base = f"{self.roots[layer]}/Files"
        return f"{base}/{relative}".rstrip("/") if relative else base


def fabric_layout() -> Layout:
    """Resolve lakehouse roots in the *current* Fabric workspace.

    Uses ``notebookutils`` (only available inside Fabric) so that no workspace or
    lakehouse GUID is ever hard-coded in notebook code.
    """
    import notebookutils  # noqa: PLC0415  (Fabric-only module)

    roots = {}
    for layer, name in LAKEHOUSES.items():
        props = notebookutils.lakehouse.getWithProperties(name)
        roots[layer] = props["properties"]["abfsPath"]
    return Layout(roots=roots, table_format="delta")


def local_layout(root_dir: str, table_format: str = "parquet") -> Layout:
    """Layout for local development and unit tests."""
    root_dir = root_dir.rstrip("/")
    return Layout(
        roots={layer: f"{root_dir}/{name}.Lakehouse" for layer, name in LAKEHOUSES.items()},
        table_format=table_format,
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.schemas ----
"""Explicit schemas for landing extracts.

In Synapse these were the ``stg.*`` table DDLs (all NVARCHAR, typed later in the
procs). Here schemas are enforced on read, so bad files fail fast in Bronze
instead of silently truncating in a staging table.
"""

from pyspark.sql import types as T

LANDING_SCHEMAS = {
    "customers": T.StructType(
        [
            T.StructField("customer_code", T.StringType()),
            T.StructField("customer_name", T.StringType()),
            T.StructField("channel_code", T.StringType()),
            T.StructField("region", T.StringType()),
            T.StructField("account_manager", T.StringType()),
            T.StructField("credit_tier", T.StringType()),
            T.StructField("last_modified_ts", T.TimestampType()),
        ]
    ),
    "products": T.StructType(
        [
            T.StructField("product_sku", T.StringType()),
            T.StructField("product_name", T.StringType()),
            T.StructField("brand", T.StringType()),
            T.StructField("category", T.StringType()),
            T.StructField("pack_size", T.StringType()),
            T.StructField("standard_cost_gbp", T.DecimalType(18, 4)),
            T.StructField("is_active", T.StringType()),
            T.StructField("last_modified_ts", T.TimestampType()),
        ]
    ),
    "sales_order_lines": T.StructType(
        [
            T.StructField("order_id", T.StringType()),
            T.StructField("line_no", T.IntegerType()),
            T.StructField("order_date", T.DateType()),
            T.StructField("customer_code", T.StringType()),
            T.StructField("product_sku", T.StringType()),
            T.StructField("quantity_cases", T.IntegerType()),
            T.StructField("unit_price_gbp", T.DecimalType(18, 4)),
            T.StructField("discount_pct", T.DecimalType(5, 2)),
            T.StructField("status", T.StringType()),
            T.StructField("last_modified_ts", T.TimestampType()),
        ]
    ),
}

AUDIT_COLUMNS = ("_ingested_at", "_source_file", "_run_id")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.storage ----
"""Read / write / merge helpers for lakehouse tables.

These replace the Synapse patterns of CTAS + RENAME, DELETE/INSERT upserts and
MERGE. All writes go through these functions so behaviour (schema evolution,
audit columns, merge semantics) is consistent across notebooks.
"""

import datetime as dt
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T



def new_run_id() -> str:
    return f"{dt.datetime.now(dt.UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"


def table_exists(spark: SparkSession, layout: Layout, layer: str, name: str) -> bool:
    path = layout.table(layer, name)
    try:
        spark.read.format(layout.table_format).load(path).limit(0).collect()
        return True
    except Exception:  # noqa: BLE001 - Spark raises AnalysisException / Py4J errors
        return False


def read_table(spark: SparkSession, layout: Layout, layer: str, name: str) -> DataFrame:
    return spark.read.format(layout.table_format).load(layout.table(layer, name))


def read_table_or_empty(spark: SparkSession, layout: Layout, layer: str, name: str, schema: T.StructType) -> DataFrame:
    if table_exists(spark, layout, layer, name):
        return read_table(spark, layout, layer, name)
    return spark.createDataFrame([], schema)


def write_table(
    df: DataFrame,
    layout: Layout,
    layer: str,
    name: str,
    mode: str = "overwrite",
    partition_by: list | None = None,
) -> None:
    """Write a whole table. Replaces Synapse CTAS + RENAME OBJECT swaps.

    Delta overwrite is atomic, so readers never see a half-written table, which
    is what the legacy ``_new`` / ``_old`` rename dance achieved.
    """
    writer = df.write.format(layout.table_format).mode(mode)
    if layout.table_format == "delta":
        writer = (
            writer.option("overwriteSchema", "true") if mode == "overwrite" else writer.option("mergeSchema", "true")
        )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(layout.table(layer, name))


def overwrite_from_self(spark: SparkSession, df: DataFrame, layout: Layout, layer: str, name: str) -> None:
    """Overwrite a table with a DataFrame that was derived from the same table.

    Delta handles this natively (snapshot isolation). Plain parquet (local tests)
    does not, so the result is materialised first.
    """
    if layout.table_format != "delta":
        df = df.localCheckpoint(eager=True)
    write_table(df, layout, layer, name, mode="overwrite")


def merge_upsert(
    spark: SparkSession,
    df: DataFrame,
    layout: Layout,
    layer: str,
    name: str,
    keys: list,
    delete_condition: str | None = None,
) -> dict:
    """Upsert ``df`` into a table on ``keys``.

    ``delete_condition`` is a SQL predicate evaluated against the *source* row
    (aliased ``s``). Matching target rows are deleted and the source row is
    not inserted. This mirrors the legacy proc which deleted cancelled lines.

    Returns simple counts for the run log.
    """
    source_count = df.count()
    if not table_exists(spark, layout, layer, name):
        to_insert = df.alias("s").where(f"NOT ({delete_condition})") if delete_condition else df
        write_table(to_insert, layout, layer, name, mode="overwrite")
        return {"source_rows": source_count, "mode": "initial_load"}

    if layout.table_format == "delta":
        from delta.tables import DeltaTable  # noqa: PLC0415

        target = DeltaTable.forPath(spark, layout.table(layer, name))
        on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        builder = target.alias("t").merge(df.alias("s"), on)
        if delete_condition:
            builder = builder.whenMatchedDelete(condition=delete_condition)
            builder = builder.whenMatchedUpdateAll().whenNotMatchedInsertAll(condition=f"NOT ({delete_condition})")
        else:
            builder = builder.whenMatchedUpdateAll().whenNotMatchedInsertAll()
        builder.execute()
        return {"source_rows": source_count, "mode": "delta_merge"}

    # Local fallback (parquet): anti-join + union, then overwrite.
    existing = read_table(spark, layout, layer, name)
    src = df.alias("s")
    keep_src = src.where(f"NOT ({delete_condition})") if delete_condition else src
    remaining = existing.join(df.select(*keys), on=keys, how="left_anti")
    result = remaining.unionByName(keep_src.select(*existing.columns))
    overwrite_from_self(spark, result, layout, layer, name)
    return {"source_rows": source_count, "mode": "overwrite_fallback"}


# --------------------------------------------------------------------------- #
# Operational tables: watermarks and run log (replace dw.EtlWatermark / dw.EtlLog)
# --------------------------------------------------------------------------- #
WATERMARK_SCHEMA = T.StructType(
    [
        T.StructField("table_name", T.StringType(), False),
        T.StructField("watermark_ts", T.TimestampType(), True),
        T.StructField("updated_at", T.TimestampType(), True),
    ]
)

RUN_LOG_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), False),
        T.StructField("step", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("rows_affected", T.LongType(), True),
        T.StructField("message", T.StringType(), True),
        T.StructField("logged_at", T.TimestampType(), False),
    ]
)


def get_watermark(spark: SparkSession, layout: Layout, table_name: str):
    wm = read_table_or_empty(spark, layout, "bronze", "ops_etl_watermark", WATERMARK_SCHEMA)
    row = wm.where(F.col("table_name") == table_name).select("watermark_ts").first()
    return row["watermark_ts"] if row else None


def set_watermark(spark: SparkSession, layout: Layout, table_name: str, value) -> None:
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    row = spark.createDataFrame([(table_name, value, now)], WATERMARK_SCHEMA)
    merge_upsert(spark, row, layout, "bronze", "ops_etl_watermark", keys=["table_name"])


def log_run(
    spark: SparkSession,
    layout: Layout,
    run_id: str,
    step: str,
    status: str,
    rows_affected: int | None = None,
    message: str | None = None,
) -> None:
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    row = spark.createDataFrame([(run_id, step, status, rows_affected, message, now)], RUN_LOG_SCHEMA)
    write_table(row, layout, "bronze", "ops_run_log", mode="append")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.quality ----
"""Declarative row-level data quality rules.

Legacy procs used ad-hoc ``WHERE`` filters and silently dropped bad rows. Here
every rule is named, rejected rows are kept in a quarantine table with the
reasons, and a summary is written to ``ops_dq_results`` for monitoring.
"""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    kind: str  # not_null | accepted_values | range | expression
    column: str | None = None
    values: tuple = ()
    min_value: float | None = None
    max_value: float | None = None
    expression: str | None = None
    severity: str = "error"  # error -> row is quarantined, warn -> row kept, flagged

    def failing_condition(self):
        """Column expression that is TRUE when the row FAILS the rule."""
        if self.kind == "not_null":
            return F.col(self.column).isNull() | (F.trim(F.col(self.column).cast("string")) == "")
        if self.kind == "accepted_values":
            return F.col(self.column).isNull() | ~F.col(self.column).isin(*self.values)
        if self.kind == "range":
            cond = F.col(self.column).isNull()
            if self.min_value is not None:
                cond = cond | (F.col(self.column) < F.lit(self.min_value))
            if self.max_value is not None:
                cond = cond | (F.col(self.column) > F.lit(self.max_value))
            return cond
        if self.kind == "expression":
            # coalesce: a NULL result counts as a failure (T-SQL WHERE semantics)
            return ~F.coalesce(F.expr(self.expression), F.lit(False))
        raise ValueError(f"Unknown rule kind: {self.kind}")


def apply_rules(df: DataFrame, rules: list) -> tuple:
    """Split ``df`` into (valid, quarantined).

    Both outputs carry ``_dq_errors`` / ``_dq_warnings`` arrays of failed rule names.
    """
    errors = [F.when(r.failing_condition(), F.lit(r.name)) for r in rules if r.severity == "error"]
    warns = [F.when(r.failing_condition(), F.lit(r.name)) for r in rules if r.severity == "warn"]
    empty = F.array().cast("array<string>")
    flagged = df.withColumn(
        "_dq_errors", F.filter(F.array(*errors), lambda x: x.isNotNull()) if errors else empty
    ).withColumn("_dq_warnings", F.filter(F.array(*warns), lambda x: x.isNotNull()) if warns else empty)
    valid = flagged.where(F.size("_dq_errors") == 0)
    quarantined = flagged.where(F.size("_dq_errors") > 0)
    return valid, quarantined


def summarise_rules(df: DataFrame, rules: list, dataset: str, run_id: str) -> DataFrame:
    """One row per rule with failing row counts (single pass over the data)."""
    aggs = [F.sum(F.when(r.failing_condition(), 1).otherwise(0)).alias(r.name) for r in rules]
    aggs.append(F.count(F.lit(1)).alias("__total"))
    counts = df.agg(*aggs).first().asDict()
    total = counts.pop("__total")
    spark = df.sparkSession
    rows = [(run_id, dataset, r.name, r.severity, int(counts[r.name] or 0), int(total)) for r in rules]
    return spark.createDataFrame(
        rows,
        "run_id string, dataset string, rule_name string, severity string, failed_rows long, total_rows long",
    ).withColumn("checked_at", F.current_timestamp())


SALES_LINE_RULES = [
    Rule("order_id_not_null", "not_null", column="order_id"),
    Rule("customer_code_not_null", "not_null", column="customer_code"),
    Rule("product_sku_not_null", "not_null", column="product_sku"),
    Rule("order_date_not_null", "not_null", column="order_date"),
    Rule("quantity_positive", "range", column="quantity_cases", min_value=1, max_value=100000),
    Rule("price_non_negative", "range", column="unit_price_gbp", min_value=0),
    Rule("discount_0_to_100", "range", column="discount_pct", min_value=0, max_value=100),
    Rule(
        "status_valid",
        "accepted_values",
        column="status",
        values=("OPEN", "INVOICED", "SHIPPED", "CANCELLED"),
    ),
    Rule(
        "order_date_not_future",
        "expression",
        expression="order_date <= current_date()",
        severity="warn",
    ),
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.bronze ----
"""Bronze: raw landing files -> append-only Delta tables with audit columns.

Replaces the legacy ``COPY INTO stg.*`` + ``TRUNCATE`` pattern. Bronze is never
truncated: it is the replayable history of every extract that arrived.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F



def landing_path(layout: Layout, entity: str) -> str:
    return layout.files("bronze", f"landing/erp/{entity}")


def read_landing(spark: SparkSession, layout: Layout, entity: str) -> DataFrame:
    """Read every CSV under the entity landing folder with an enforced schema."""
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "FAILFAST")  # malformed files fail the run instead of nulls
        .option("recursiveFileLookup", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(LANDING_SCHEMAS[entity])
        .load(landing_path(layout, entity))
    )


def add_audit_columns(df: DataFrame, run_id: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_run_id", F.lit(run_id))
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.silver ----
"""Silver: cleansed, de-duplicated, conformed current-state entities.

Each function here is a direct conversion of legacy T-SQL. The original object is
named in the docstring; see docs/04-tsql-to-pyspark-conversion-playbook.md.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CHANNEL_MAP = {
    "GRC": "Grocery",
    "CNV": "Convenience",
    "WHL": "Wholesale",
    "ONL": "Online",
    "DIS": "Discounter",
}


def latest_per_key(df: DataFrame, keys: list, order_cols: list) -> DataFrame:
    """Keep the latest row per business key.

    Legacy pattern::

        ;WITH d AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) rn ...)
        SELECT * FROM d WHERE rn = 1

    ``order_cols`` are sorted DESC with NULLS LAST (T-SQL sorts NULL first on ASC
    and last on DESC, so ``desc_nulls_last`` matches the legacy behaviour).
    """
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _clean_code(col: str):
    # T-SQL comparisons were case-insensitive (SQL_Latin1_General_CP1_CI_AS);
    # Spark is case-sensitive, so business keys are normalised to UPPER + TRIM.
    return F.upper(F.trim(F.col(col)))


def conform_customers(bronze: DataFrame) -> DataFrame:
    """Conversion of ``stg.vw_Customer_Clean`` + dedupe in ``dw.usp_Load_DimCustomer``."""
    mapping = F.create_map(*[F.lit(x) for kv in CHANNEL_MAP.items() for x in kv])
    df = (
        bronze.withColumn("customer_code", _clean_code("customer_code"))
        .where(F.col("customer_code").isNotNull() & (F.col("customer_code") != ""))
        .withColumn("customer_name", F.initcap(F.trim("customer_name")))
        .withColumn("channel_code", _clean_code("channel_code"))
        .withColumn("channel", F.coalesce(mapping[F.col("channel_code")], F.lit("Other")))
        .withColumn(
            "region",
            # ISNULL(NULLIF(LTRIM(RTRIM(Region)), ''), 'Unknown')
            F.coalesce(F.when(F.trim("region") != "", F.trim("region")), F.lit("Unknown")),
        )
        .withColumn("account_manager", F.coalesce(F.trim("account_manager"), F.lit("Unassigned")))
        .withColumn("credit_tier", F.coalesce(_clean_code("credit_tier"), F.lit("C")))
    )
    df = latest_per_key(df, ["customer_code"], ["last_modified_ts", "_ingested_at"])
    return df.select(
        "customer_code",
        "customer_name",
        "channel_code",
        "channel",
        "region",
        "account_manager",
        "credit_tier",
        "last_modified_ts",
    )


def conform_products(bronze: DataFrame) -> DataFrame:
    """Conversion of ``stg.vw_Product_Clean``."""
    df = (
        bronze.withColumn("product_sku", _clean_code("product_sku"))
        .where(F.col("product_sku").isNotNull())
        .withColumn("product_name", F.trim("product_name"))
        .withColumn("brand", F.trim("brand"))
        .withColumn("category", F.coalesce(F.trim("category"), F.lit("Uncategorised")))
        .withColumn("standard_cost_gbp", F.coalesce("standard_cost_gbp", F.lit(0)).cast("decimal(18,4)"))
        # Legacy: CASE WHEN IsActive IN ('Y','1','TRUE') THEN 1 ELSE 0 END
        .withColumn("is_active", F.upper(F.trim("is_active")).isin("Y", "1", "TRUE"))
    )
    df = latest_per_key(df, ["product_sku"], ["last_modified_ts", "_ingested_at"])
    return df.select(
        "product_sku",
        "product_name",
        "brand",
        "category",
        "pack_size",
        "standard_cost_gbp",
        "is_active",
        "last_modified_ts",
    )


def conform_sales_lines(bronze: DataFrame) -> DataFrame:
    """Conversion of the staging section of ``dw.usp_Load_FactSales``.

    * dedupe on (order_id, line_no) keeping the latest modification
    * ISNULL(DiscountPct, 0)
    * UPPER/TRIM codes and status
    """
    df = (
        bronze.withColumn("order_id", _clean_code("order_id"))
        .withColumn("customer_code", _clean_code("customer_code"))
        .withColumn("product_sku", _clean_code("product_sku"))
        .withColumn("status", _clean_code("status"))
        .withColumn("discount_pct", F.coalesce("discount_pct", F.lit(0)).cast("decimal(5,2)"))
    )
    df = latest_per_key(df, ["order_id", "line_no"], ["last_modified_ts", "_ingested_at"])
    return df.select(
        "order_id",
        "line_no",
        "order_date",
        "customer_code",
        "product_sku",
        "quantity_cases",
        "unit_price_gbp",
        "discount_pct",
        "status",
        "last_modified_ts",
        "_ingested_at",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.dimensions ----
"""Gold dimensions: date, SCD type 1 and SCD type 2 builders.

Functions are pure (DataFrame in, DataFrame out) so they are unit-testable
without a lakehouse. Dimensions are small, so jobs rebuild and atomically
overwrite them; Delta time travel keeps the previous versions.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F



# --------------------------------------------------------------------------- #
# Date dimension  (legacy: dw.usp_Load_DimDate using a WHILE loop)
# --------------------------------------------------------------------------- #
def build_dim_date(spark: SparkSession, start_date: str, end_date: str) -> DataFrame:
    """Set-based replacement for the legacy row-by-row WHILE loop."""
    days = spark.sql(
        f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date"
    )
    fy_start = FISCAL_YEAR_START_MONTH
    fiscal_year = F.when(F.month("date") >= fy_start, F.year("date") + 1).otherwise(F.year("date"))
    return (
        days.withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("day_of_month", F.dayofmonth("date"))
        # ISO: Monday = 1 ... Sunday = 7, independent of any session setting
        # (legacy DATEPART(WEEKDAY) depended on @@DATEFIRST).
        .withColumn("iso_day_of_week", ((F.dayofweek("date") + 5) % 7) + 1)
        .withColumn("day_name", F.date_format("date", "EEEE"))
        .withColumn("iso_week", F.weekofyear("date"))
        .withColumn("week_start_date", F.date_trunc("week", "date").cast("date"))
        .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
        .withColumn("fiscal_year", fiscal_year)
        .withColumn("fiscal_year_label", F.concat(F.lit("FY"), (fiscal_year % 100).cast("string")))
        .withColumn("fiscal_period", ((F.month("date") - fy_start + 12) % 12) + 1)
        .select(
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "year_month",
            "day_of_month",
            "iso_day_of_week",
            "day_name",
            "iso_week",
            "week_start_date",
            "is_weekend",
            "fiscal_year",
            "fiscal_year_label",
            "fiscal_period",
        )
    )


# --------------------------------------------------------------------------- #
# Surrogate keys  (legacy: IDENTITY(1,1) columns)
# --------------------------------------------------------------------------- #
def assign_surrogate_keys(df: DataFrame, sk_col: str, start_after: int, order_cols: list) -> DataFrame:
    """Deterministic integer keys = max existing key + row_number.

    Safe because each dimension has exactly one writer (the nightly pipeline);
    see docs/adr/ADR-002-surrogate-keys.md.
    """
    w = Window.orderBy(*order_cols)
    return df.withColumn(sk_col, (F.row_number().over(w) + F.lit(start_after)).cast("long"))


def _max_key(df: DataFrame, sk_col: str) -> int:
    value = df.agg(F.max(sk_col)).first()[0]
    return int(value) if value is not None and value > 0 else 0


def row_hash(cols: list):
    """Change-detection hash. Replaces legacy HASHBYTES('SHA2_256', CONCAT_WS('|', ...))."""
    return F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols]), 256)


# --------------------------------------------------------------------------- #
# SCD type 1  (legacy: dw.usp_Load_DimProduct  UPDATE ... FROM + INSERT ... WHERE NOT EXISTS)
# --------------------------------------------------------------------------- #
def scd1_dimension(
    current: DataFrame,
    incoming: DataFrame,
    business_key: str,
    attributes: list,
    sk_col: str,
    unknown_values: dict,
) -> DataFrame:
    """Overwrite attributes in place, add new members, keep surrogate keys stable."""
    existing_keys = current.where(F.col(sk_col) != UNKNOWN_MEMBER_KEY).select(sk_col, business_key)
    matched = incoming.join(existing_keys, on=business_key, how="inner")
    new_members = incoming.join(existing_keys, on=business_key, how="left_anti")
    new_members = assign_surrogate_keys(new_members, sk_col, _max_key(current, sk_col), [business_key])
    # Members that disappeared from the source are retained (legacy never deleted).
    retained = current.where(F.col(sk_col) != UNKNOWN_MEMBER_KEY).join(
        incoming.select(business_key), on=business_key, how="left_anti"
    )
    cols = [sk_col, business_key, *attributes]
    result = matched.select(*cols).unionByName(new_members.select(*cols)).unionByName(retained.select(*cols))
    return add_unknown_member(result, sk_col, business_key, unknown_values)


# --------------------------------------------------------------------------- #
# SCD type 2  (legacy: dw.usp_Load_DimCustomer  UPDATE expire + INSERT new version)
# --------------------------------------------------------------------------- #
def scd2_dimension(
    current: DataFrame,
    incoming: DataFrame,
    business_key: str,
    tracked: list,
    sk_col: str,
    effective_date: str,
    unknown_values: dict,
) -> DataFrame:
    """Return the complete SCD2 dimension after applying ``incoming``.

    Columns: sk, business key, tracked attributes, row_hash, effective_from,
    effective_to, is_current. Matches legacy semantics exactly:

    * changed member  -> current row closed with effective_to = load date - 1,
      new row opened with effective_from = load date
    * new member      -> row opened with effective_from = 1900-01-01
    * unchanged / missing from extract -> untouched
    """
    eff = F.to_date(F.lit(effective_date))
    high = F.to_date(F.lit(HIGH_DATE))
    dim_cols = [sk_col, business_key, *tracked, "row_hash", "effective_from", "effective_to", "is_current"]

    real = current.where(F.col(sk_col) != UNKNOWN_MEMBER_KEY)
    cur_open = real.where("is_current")
    history = real.where(~F.col("is_current"))

    src = incoming.withColumn("row_hash", row_hash(tracked))
    joined = src.alias("s").join(
        cur_open.select(business_key, sk_col, F.col("row_hash").alias("_cur_hash")).alias("c"),
        on=business_key,
        how="left",
    )
    changed_keys = joined.where(F.col(sk_col).isNotNull() & (F.col("row_hash") != F.col("_cur_hash")))
    new_keys = joined.where(F.col(sk_col).isNull())

    # 1. close the current version of changed members
    changed_bk = changed_keys.select(business_key)
    expired = (
        cur_open.join(changed_bk, on=business_key, how="left_semi")
        .withColumn("effective_to", F.date_sub(eff, 1))
        .withColumn("is_current", F.lit(False))
    )
    still_open = cur_open.join(changed_bk, on=business_key, how="left_anti")

    # 2. open new versions for changed + brand-new members
    #    First version of a member is open from 1900-01-01 so that historical facts
    #    dated before the member was first loaded still resolve (legacy behaviour).
    to_open = (
        changed_keys.withColumn("_is_new", F.lit(False))
        .unionByName(new_keys.withColumn("_is_new", F.lit(True)))
        .select(business_key, *tracked, "row_hash", "_is_new")
    )
    to_open = assign_surrogate_keys(to_open, sk_col, _max_key(current, sk_col), [business_key])
    opened = (
        to_open.withColumn("effective_from", F.when(F.col("_is_new"), F.to_date(F.lit("1900-01-01"))).otherwise(eff))
        .withColumn("effective_to", high)
        .withColumn("is_current", F.lit(True))
    )

    result = (
        history.select(*dim_cols)
        .unionByName(still_open.select(*dim_cols))
        .unionByName(expired.select(*dim_cols))
        .unionByName(opened.select(*dim_cols))
    )
    unknown = dict(unknown_values)
    unknown.update({"row_hash": None, "effective_from": "1900-01-01", "effective_to": HIGH_DATE, "is_current": True})
    return add_unknown_member(result, sk_col, business_key, unknown)


def add_unknown_member(df: DataFrame, sk_col: str, business_key: str, values: dict) -> DataFrame:
    """Add the -1 'Unknown' row (legacy: SET IDENTITY_INSERT ON; INSERT -1 ...)."""
    df = df.where(F.col(sk_col) != UNKNOWN_MEMBER_KEY)
    row = {sk_col: UNKNOWN_MEMBER_KEY, business_key: "UNKNOWN", **values}
    exprs = []
    for field in df.schema.fields:
        val = row.get(field.name)
        exprs.append(F.lit(val).cast(field.dataType).alias(field.name))
    unknown = df.sparkSession.range(1).select(*exprs)
    return df.unionByName(unknown)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.facts ----
"""Gold fact: fact_sales.  Conversion of ``dw.usp_Load_FactSales``."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


FACT_SALES_KEYS = ["order_id", "line_no"]


def build_fact_sales(lines: DataFrame, dim_customer: DataFrame, dim_product: DataFrame) -> DataFrame:
    """Resolve surrogate keys and calculate measures.

    Legacy T-SQL (abridged)::

        LEFT JOIN dw.DimCustomer c ON c.CustomerCode = s.CustomerCode
             AND s.OrderDate BETWEEN c.EffectiveFrom AND c.EffectiveTo
        LEFT JOIN dw.DimProduct p ON p.ProductSku = s.ProductSku
        ISNULL(c.CustomerKey, -1), ISNULL(p.ProductKey, -1)
        CONVERT(INT, CONVERT(CHAR(8), s.OrderDate, 112))           AS DateKey
        CAST(s.Qty * s.UnitPrice AS DECIMAL(18,2))                AS GrossSalesAmount
        ROUND(s.Qty * s.UnitPrice * s.DiscountPct / 100.0, 2)     AS DiscountAmount

    Note: Spark ``round`` on decimals is HALF_UP, the same as T-SQL ``ROUND``
    (away from zero). ``bround`` would be banker's rounding - do not use it here.
    """
    cust = dim_customer.where(F.col("customer_key") != UNKNOWN_MEMBER_KEY).select(
        "customer_key", "customer_code", "effective_from", "effective_to"
    )
    prod = dim_product.where(F.col("product_key") != UNKNOWN_MEMBER_KEY).select(
        "product_key", "product_sku", "standard_cost_gbp"
    )
    s = lines.alias("s")
    joined = s.join(
        cust.alias("c"),
        (F.col("s.customer_code") == F.col("c.customer_code"))
        & F.col("s.order_date").between(F.col("c.effective_from"), F.col("c.effective_to")),
        "left",
    ).join(prod.alias("p"), F.col("s.product_sku") == F.col("p.product_sku"), "left")

    qty = F.col("s.quantity_cases").cast("decimal(18,4)")
    gross = (qty * F.col("s.unit_price_gbp")).cast("decimal(18,2)")
    discount = F.round(qty * F.col("s.unit_price_gbp") * F.col("s.discount_pct") / F.lit(100), 2).cast("decimal(18,2)")
    cost = F.round(qty * F.coalesce(F.col("p.standard_cost_gbp"), F.lit(0)), 2).cast("decimal(18,2)")

    return joined.select(
        F.col("s.order_id").alias("order_id"),
        F.col("s.line_no").alias("line_no"),
        F.date_format("s.order_date", "yyyyMMdd").cast("int").alias("order_date_key"),
        F.coalesce("c.customer_key", F.lit(UNKNOWN_MEMBER_KEY)).cast("long").alias("customer_key"),
        F.coalesce("p.product_key", F.lit(UNKNOWN_MEMBER_KEY)).cast("long").alias("product_key"),
        F.col("s.status").alias("order_status"),
        F.col("s.quantity_cases").alias("quantity_cases"),
        F.col("s.unit_price_gbp").cast("decimal(18,4)").alias("unit_price_gbp"),
        gross.alias("gross_sales_gbp"),
        discount.alias("discount_gbp"),
        (gross - discount).cast("decimal(18,2)").alias("net_sales_gbp"),
        cost.alias("standard_cost_gbp"),
        (gross - discount - cost).cast("decimal(18,2)").alias("gross_margin_gbp"),
        F.col("s.last_modified_ts").alias("source_modified_ts"),
        F.current_timestamp().alias("_loaded_at"),
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.aggregates ----
"""Gold aggregates.  Conversion of ``dw.usp_Build_SalesSummaryWeekly``."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _nullif_zero(col):
    """T-SQL NULLIF(x, 0). (F.nullif exists from Spark 3.5 but fails on unresolved
    columns in some 3.5.x builds, so the CASE form is used.)"""
    return F.when(col != 0, col)


def weekly_sales_summary(
    fact: DataFrame, dim_date: DataFrame, dim_customer: DataFrame, dim_product: DataFrame
) -> DataFrame:
    """Weekly net sales by channel and category with rolling / ranking metrics.

    Legacy logic retained for parity:

    * rolling 4-week average uses ``ROWS BETWEEN 3 PRECEDING AND CURRENT ROW``
      (i.e. the last 4 *rows*, not calendar weeks - a missing week widens the window)
    * week-on-week change uses LAG(...,1) and NULLIF to avoid divide-by-zero
    * rank uses DENSE_RANK within week and channel
    """
    f = fact.where(F.col("order_status") != "CANCELLED")
    d = dim_date.select("date_key", "week_start_date", "fiscal_year")
    c = dim_customer.select("customer_key", F.coalesce("channel", F.lit("Unknown")).alias("channel"))
    p = dim_product.select("product_key", F.coalesce("category", F.lit("Unknown")).alias("category"))

    weekly = (
        f.join(d, f.order_date_key == d.date_key, "inner")
        .join(c, "customer_key", "left")
        .join(p, "product_key", "left")
        .groupBy("week_start_date", "fiscal_year", "channel", "category")
        .agg(
            F.sum("net_sales_gbp").cast("decimal(18,2)").alias("net_sales_gbp"),
            F.sum("gross_margin_gbp").cast("decimal(18,2)").alias("gross_margin_gbp"),
            F.sum("quantity_cases").cast("long").alias("quantity_cases"),
            F.countDistinct("order_id").alias("order_count"),
        )
    )

    series = Window.partitionBy("channel", "category").orderBy("week_start_date")
    rank_w = Window.partitionBy("week_start_date", "channel").orderBy(F.col("net_sales_gbp").desc())
    prev = F.lag("net_sales_gbp", 1).over(series)
    return (
        weekly.withColumn(
            "rolling_4wk_avg_net_sales_gbp",
            F.avg("net_sales_gbp").over(series.rowsBetween(-3, 0)).cast("decimal(18,2)"),
        )
        .withColumn("prev_week_net_sales_gbp", prev)
        .withColumn(
            "wow_change_pct",
            F.round((F.col("net_sales_gbp") - prev) * 100 / _nullif_zero(prev), 2).cast("decimal(9,2)"),
        )
        .withColumn(
            "gross_margin_pct",
            F.round(F.col("gross_margin_gbp") * 100 / _nullif_zero(F.col("net_sales_gbp")), 2).cast("decimal(9,2)"),
        )
        .withColumn("category_rank_in_channel", F.dense_rank().over(rank_w))
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.reconciliation ----
"""Legacy-vs-Fabric reconciliation used to sign off each migration wave."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def monthly_fact_totals_fabric(fact: DataFrame) -> DataFrame:
    return (
        fact.withColumn("year_month", F.substring(F.col("order_date_key").cast("string"), 1, 6))
        .groupBy("year_month")
        .agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum("quantity_cases").cast("decimal(18,2)").alias("quantity_cases"),
            F.sum("net_sales_gbp").cast("decimal(18,2)").alias("net_sales_gbp"),
        )
    )


def monthly_fact_totals_legacy(legacy_fact: DataFrame) -> DataFrame:
    """Aggregate the extract of Synapse ``dw.FactSales`` (PascalCase columns)."""
    return (
        legacy_fact.withColumn("year_month", F.substring(F.col("OrderDateKey").cast("string"), 1, 6))
        .groupBy("year_month")
        .agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum("QuantityCases").cast("decimal(18,2)").alias("quantity_cases"),
            F.sum("NetSalesAmount").cast("decimal(18,2)").alias("net_sales_gbp"),
        )
    )


def reconcile(
    legacy: DataFrame, fabric: DataFrame, keys: list, measures: list, abs_tolerance: float = 0.01
) -> DataFrame:
    """Full outer join on ``keys``; one status per key.

    MATCH / MISMATCH / MISSING_IN_FABRIC / MISSING_IN_LEGACY.
    """
    l_ = legacy.select(*keys, *[F.col(m).alias(f"legacy_{m}") for m in measures]).withColumn("_l", F.lit(1))
    f_ = fabric.select(*keys, *[F.col(m).alias(f"fabric_{m}") for m in measures]).withColumn("_f", F.lit(1))
    j = l_.join(f_, on=keys, how="full_outer")
    diff_cols = []
    for m in measures:
        diff = (F.coalesce(F.col(f"fabric_{m}"), F.lit(0)) - F.coalesce(F.col(f"legacy_{m}"), F.lit(0))).cast(
            "decimal(18,2)"
        )
        j = j.withColumn(f"diff_{m}", diff)
        diff_cols.append(F.abs(F.col(f"diff_{m}")) > F.lit(abs_tolerance))
    any_diff = diff_cols[0]
    for c in diff_cols[1:]:
        any_diff = any_diff | c
    status = (
        F.when(F.col("_f").isNull(), "MISSING_IN_FABRIC")
        .when(F.col("_l").isNull(), "MISSING_IN_LEGACY")
        .when(any_diff, "MISMATCH")
        .otherwise("MATCH")
    )
    return j.withColumn("status", status).drop("_l", "_f").orderBy(*keys)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.sample_data ----
"""Deterministic sample data for Brambleworth Brands (fictitious).

Two ERP extract batches are generated so the tutorial can show incremental
behaviour:

* ``day1``  - full history Jan-Nov 2025 (initial migration load)
* ``day2``  - 1 Dec 2025 delta: SCD2 customer changes, SCD1 product rename,
  a new customer/product, order line updates, cancellations, duplicates,
  bad rows (quarantined) and an order for an unknown customer.

``legacy_fact_rows`` is an *independent* pure-Python implementation of the
legacy ``dw.usp_Load_FactSales`` rules. It plays the role of the Synapse
``dw.FactSales`` extract in the reconciliation step when no real Synapse pool
is available (e.g. on a Fabric trial capacity).
"""

import datetime as dt
import random
from decimal import ROUND_HALF_UP, Decimal

REGIONS = ["London", "South East", "Midlands", "North West", "Yorkshire", "Scotland", "Wales", "Northern Ireland"]
CHANNELS = ["GRC", "CNV", "WHL", "ONL", "DIS"]
MANAGERS = ["A. Patel", "J. Okafor", "S. McLeod", "R. Hughes", "L. Byrne", "T. Nowak"]
RETAILER_STEMS = [
    "Greenleaf Grocers",
    "Harbour Supermarkets",
    "Kestrel Convenience",
    "Millbrook Stores",
    "Northgate Wholesale",
    "Pennine Foodhall",
    "Riverside Express",
    "Sandpiper Online",
    "Thornfield Discount",
    "Union Street Market",
    "Valley Cash & Carry",
    "Westcliff Local",
    "Ashdown Retail",
    "Bracken Mart",
    "Cobble Lane Co-op",
]
BRANDS = {
    "Household Cleaning": (
        "Glimmerwell",
        [
            "Multi-Surface Spray 750ml",
            "Lemon Washing-Up Liquid 900ml",
            "Bio Laundry Pods x40",
            "Bathroom Mousse 500ml",
            "Glass Wipes x60",
        ],
    ),
    "Personal Care": (
        "Seabreeze",
        [
            "Sea Mineral Shower Gel 400ml",
            "Oat Hand Wash 300ml",
            "Sensitive Toothpaste 75ml",
            "Coconut Shampoo 500ml",
            "Aloe Body Lotion 400ml",
        ],
    ),
    "Snacks": (
        "Moorcroft Bakes",
        [
            "Sea Salt Crisps 6pk",
            "Cheddar Oatcakes 200g",
            "Ginger Biscuits 250g",
            "Fruit & Nut Bars 5pk",
            "Sourdough Crackers 150g",
        ],
    ),
    "Beverages": (
        "Hedgerow Drinks",
        [
            "Elderflower Presse 750ml",
            "Sparkling Apple 4x330ml",
            "Breakfast Tea 80 bags",
            "Cold Brew Coffee 1L",
            "Ginger Beer 4x275ml",
        ],
    ),
}
STATUSES = ["INVOICED", "INVOICED", "INVOICED", "SHIPPED", "OPEN"]

CUSTOMER_COLS = [
    "customer_code",
    "customer_name",
    "channel_code",
    "region",
    "account_manager",
    "credit_tier",
    "last_modified_ts",
]
PRODUCT_COLS = [
    "product_sku",
    "product_name",
    "brand",
    "category",
    "pack_size",
    "standard_cost_gbp",
    "is_active",
    "last_modified_ts",
]
LINE_COLS = [
    "order_id",
    "line_no",
    "order_date",
    "customer_code",
    "product_sku",
    "quantity_cases",
    "unit_price_gbp",
    "discount_pct",
    "status",
    "last_modified_ts",
]


def _ts(d: dt.datetime) -> str:
    return d.strftime("%Y-%m-%d %H:%M:%S")


def _money(x: float, dp: int = 4) -> str:
    return str(Decimal(str(x)).quantize(Decimal(1).scaleb(-dp), rounding=ROUND_HALF_UP))


def generate_batches(seed: int = 42, n_orders: int = 1200) -> dict:
    """Return {'day1': {entity: [row tuples of strings]}, 'day2': {...}}."""
    rng = random.Random(seed)
    t0 = dt.datetime(2025, 11, 30, 22, 0, 0)

    # ---- customers ----
    customers = []
    for i, stem in enumerate(RETAILER_STEMS * 2, start=1):
        suffix = "" if i <= len(RETAILER_STEMS) else f" {rng.choice(['North', 'South', 'East', 'West'])}"
        customers.append(
            [
                f"C{i:04d}",
                f"{stem}{suffix}",
                rng.choice(CHANNELS),
                rng.choice(REGIONS),
                rng.choice(MANAGERS),
                rng.choice(["A", "B", "C"]),
                _ts(t0),
            ]
        )
    customers = customers[:25]
    # messy source values the silver layer must clean
    customers[3][0] = " c0004 "  # lower case + whitespace
    customers[7][3] = ""  # blank region -> 'Unknown'

    # ---- products ----
    products = []
    sku_n = 1000
    prices = {}
    for category, (brand, items) in BRANDS.items():
        for name in items:
            sku_n += 1
            cost = round(rng.uniform(4, 18), 4)
            prices[f"BWB-{sku_n}"] = round(cost * rng.uniform(1.25, 1.6), 4)
            products.append(
                [
                    f"BWB-{sku_n}",
                    f"{brand} {name}",
                    brand,
                    category,
                    "Case of 12",
                    _money(cost),
                    rng.choice(["Y", "Y", "Y", "1", "TRUE"]),
                    _ts(t0),
                ]
            )

    # ---- order lines, Jan-Nov 2025 ----
    codes = [f"C{i:04d}" for i in range(1, 26)]
    skus = list(prices)
    lines = []
    start = dt.date(2025, 1, 1)
    for o in range(1, n_orders + 1):
        od = start + dt.timedelta(days=rng.randint(0, 333))
        cust = rng.choice(codes)
        for ln in range(1, rng.randint(1, 4) + 1):
            sku = rng.choice(skus)
            disc = rng.choice(["", "0", "2.5", "5", "7.5", "10"])
            mod = dt.datetime.combine(od, dt.time(18, 0)) + dt.timedelta(minutes=rng.randint(0, 600))
            lines.append(
                [
                    f"SO{o:06d}",
                    str(ln),
                    od.isoformat(),
                    cust,
                    sku,
                    str(rng.randint(1, 120)),
                    _money(prices[sku] * rng.uniform(0.97, 1.03)),
                    disc,
                    rng.choice(STATUSES),
                    _ts(mod),
                ]
            )

    day1 = {"customers": customers, "products": products, "sales_order_lines": lines}

    # ---- day2 delta ----
    t1 = dt.datetime(2025, 12, 1, 21, 30, 0)
    c_changes = []
    for idx, (field_idx, value) in zip([0, 4, 9], [(2, "ONL"), (3, "Scotland"), (4, "K. Adeyemi")], strict=True):
        row = list(customers[idx])
        row[0] = row[0].strip().upper()
        row[field_idx] = value
        row[6] = _ts(t1)
        c_changes.append(row)
    c_changes.append(["C0026", "Wrenfield Pharmacy Group", "CNV", "London", "A. Patel", "B", _ts(t1)])

    p_changes = [list(products[0])]
    p_changes[0][1] = p_changes[0][1] + " (New Look)"
    p_changes[0][7] = _ts(t1)
    new_sku = "BWB-2001"
    p_changes.append(
        [
            new_sku,
            "Glimmerwell Eco Refill Pouch 1L",
            "Glimmerwell",
            "Household Cleaning",
            "Case of 12",
            "6.1000",
            "Y",
            _ts(t1),
        ]
    )

    l_changes = []
    for ln in lines[10:15]:  # quantity amendments
        row = list(ln)
        row[5] = str(int(row[5]) + 5)
        row[9] = _ts(t1)
        l_changes.append(row)
    for ln in lines[20:23]:  # cancellations
        row = list(ln)
        row[8] = "CANCELLED"
        row[9] = _ts(t1)
        l_changes.append(row)
    for o in range(n_orders + 1, n_orders + 41):  # new December orders
        sku = rng.choice(skus + [new_sku])
        price = prices.get(sku, 8.5)
        l_changes.append(
            [
                f"SO{o:06d}",
                "1",
                "2025-12-01",
                rng.choice(codes + ["C0026"]),
                sku,
                str(rng.randint(1, 80)),
                _money(price),
                "5",
                "OPEN",
                _ts(t1),
            ]
        )
    l_changes.append(list(l_changes[-1]))  # exact duplicate row
    l_changes.append(list(l_changes[-3]))  # another duplicate
    l_changes.append(["SO900001", "1", "2025-12-01", "", skus[0], "10", "9.9900", "0", "OPEN", _ts(t1)])
    l_changes.append(["SO900002", "1", "2025-12-01", "C0001", skus[1], "-4", "9.9900", "0", "OPEN", _ts(t1)])
    l_changes.append(["SO900003", "1", "2025-12-01", "C9999", skus[2], "12", "11.2500", "0", "INVOICED", _ts(t1)])

    day2 = {"customers": c_changes, "products": p_changes, "sales_order_lines": l_changes}
    return {"day1": day1, "day2": day2}


# --------------------------------------------------------------------------- #
# Independent "legacy" oracle
# --------------------------------------------------------------------------- #
_VALID_STATUS = {"OPEN", "INVOICED", "SHIPPED", "CANCELLED"}


def _d(x: str) -> Decimal:
    return Decimal(x) if x not in ("", None) else Decimal(0)


def _r2(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def legacy_fact_rows(batches: list) -> list:
    """Rows of dw.FactSales as the legacy proc would produce them.

    Returns dicts with Synapse column names: OrderId, LineNumber, OrderDateKey,
    QuantityCases, NetSalesAmount.
    """
    latest = {}
    for batch in batches:
        for r in batch["sales_order_lines"]:
            order_id, line_no = r[0].strip().upper(), int(r[1])
            q, p, disc = int(r[5]), _d(r[6]), _d(r[7])
            status = r[8].strip().upper()
            valid = (
                order_id
                and r[3].strip()
                and r[4].strip()
                and r[2]
                and 1 <= q <= 100000
                and p >= 0
                and 0 <= disc <= 100
                and status in _VALID_STATUS
            )
            if not valid:
                continue
            key = (order_id, line_no)
            if key not in latest or r[9] >= latest[key][9]:
                latest[key] = r
    out = []
    for (order_id, line_no), r in sorted(latest.items()):
        if r[8].strip().upper() == "CANCELLED":
            continue
        q, p, disc = Decimal(int(r[5])), _d(r[6]), _d(r[7])
        gross = _r2(q * p)
        discount = _r2(q * p * disc / Decimal(100))
        out.append(
            {
                "OrderId": order_id,
                "LineNumber": line_no,
                "OrderDateKey": int(r[2].replace("-", "")),
                "QuantityCases": int(r[5]),
                "NetSalesAmount": gross - discount,
            }
        )
    return out

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- bwb_fabric.jobs ----
"""Job entry points called by the Fabric notebooks (one per notebook).

Notebooks stay thin: parameters + ``run_*`` call + display. All logic lives
here and in the transformation modules, which are unit tested in CI.
"""

import datetime as dt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


DIM_CUSTOMER_SCHEMA = T.StructType(
    [
        T.StructField("customer_key", T.LongType()),
        T.StructField("customer_code", T.StringType()),
        T.StructField("customer_name", T.StringType()),
        T.StructField("channel", T.StringType()),
        T.StructField("region", T.StringType()),
        T.StructField("account_manager", T.StringType()),
        T.StructField("credit_tier", T.StringType()),
        T.StructField("row_hash", T.StringType()),
        T.StructField("effective_from", T.DateType()),
        T.StructField("effective_to", T.DateType()),
        T.StructField("is_current", T.BooleanType()),
    ]
)
DIM_PRODUCT_SCHEMA = T.StructType(
    [
        T.StructField("product_key", T.LongType()),
        T.StructField("product_sku", T.StringType()),
        T.StructField("product_name", T.StringType()),
        T.StructField("brand", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("pack_size", T.StringType()),
        T.StructField("standard_cost_gbp", T.DecimalType(18, 4)),
        T.StructField("is_active", T.BooleanType()),
    ]
)
CUSTOMER_TRACKED = ["customer_name", "channel", "region", "account_manager", "credit_tier"]
PRODUCT_ATTRS = ["product_name", "brand", "category", "pack_size", "standard_cost_gbp", "is_active"]


# --------------------------------------------------------------------------- #
# 00 - sample data (tutorial only)
# --------------------------------------------------------------------------- #
def run_generate_sample_data(spark: SparkSession, layout: Layout, batch: str) -> dict:
    batches = generate_batches()
    cols = {"customers": CUSTOMER_COLS, "products": PRODUCT_COLS, "sales_order_lines": LINE_COLS}
    counts = {}
    for entity, rows in batches[batch].items():
        df = spark.createDataFrame([tuple(r) for r in rows], ", ".join(f"{c} string" for c in cols[entity]))
        (
            df.coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .csv(f"{landing_path(layout, entity)}/batch={batch}")
        )
        counts[entity] = len(rows)
    # Simulated extract of Synapse dw.FactSales for reconciliation (see sample_data docstring)
    upto = ["day1"] if batch == "day1" else ["day1", "day2"]
    legacy = legacy_fact_rows([batches[b] for b in upto])
    legacy_df = spark.createDataFrame(
        legacy,
        "OrderId string, LineNumber int, OrderDateKey int, QuantityCases int, NetSalesAmount decimal(18,2)",
    )
    write_table(legacy_df, layout, "bronze", "legacy_dw_factsales", mode="overwrite")
    counts["legacy_dw_factsales"] = len(legacy)
    return counts


# --------------------------------------------------------------------------- #
# 10 - bronze
# --------------------------------------------------------------------------- #
def run_bronze(spark: SparkSession, layout: Layout, run_id: str, archive_fn=None, entities=LANDING_ENTITIES) -> dict:
    """Ingest landing CSVs into bronze_erp_<entity>; archive processed files.

    ``archive_fn(src, dst)`` moves a folder. In Fabric pass
    ``lambda s, d: notebookutils.fs.mv(s, d, True)``.
    """
    result = {}
    for entity in entities:
        try:
            df = read_landing(spark, layout, entity)
            df = add_audit_columns(df, run_id).cache()
            n = df.count()
        except Exception as exc:  # noqa: BLE001
            if "Path does not exist" in str(exc) or "PATH_NOT_FOUND" in str(exc):
                result[entity] = 0
                continue
            raise
        if n:
            write_table(df, layout, "bronze", f"bronze_erp_{entity}", mode="append")
            if archive_fn:
                archive_fn(landing_path(layout, entity), layout.files("bronze", f"archive/erp/{entity}/{run_id}"))
        df.unpersist()
        result[entity] = n
        log_run(spark, layout, run_id, f"bronze.{entity}", "SUCCEEDED", n)
    return result


# --------------------------------------------------------------------------- #
# 20 - silver
# --------------------------------------------------------------------------- #
def _new_bronze_rows(spark, layout, entity, run_id, full_reload):
    df = read_table(spark, layout, "bronze", f"bronze_erp_{entity}")
    return df if full_reload else df.where(F.col("_run_id") == run_id)


def run_silver(spark: SparkSession, layout: Layout, run_id: str, full_reload: bool = False) -> dict:
    """``run_id`` must be the same id used for the bronze step of this pipeline run."""
    out = {}
    cust = conform_customers(_new_bronze_rows(spark, layout, "customers", run_id, full_reload))
    out["customers"] = merge_upsert(spark, cust, layout, "silver", "silver_customer", ["customer_code"])
    prod = conform_products(_new_bronze_rows(spark, layout, "products", run_id, full_reload))
    out["products"] = merge_upsert(spark, prod, layout, "silver", "silver_product", ["product_sku"])

    lines = conform_sales_lines(_new_bronze_rows(spark, layout, "sales_order_lines", run_id, full_reload))
    dq_summary = summarise_rules(lines, SALES_LINE_RULES, "silver_sales_order_line", run_id)
    write_table(dq_summary, layout, "bronze", "ops_dq_results", mode="append")
    valid, quarantined = apply_rules(lines, SALES_LINE_RULES)
    valid = valid.drop("_dq_errors").withColumn("_silver_loaded_at", F.current_timestamp())
    out["sales_order_lines"] = merge_upsert(
        spark, valid, layout, "silver", "silver_sales_order_line", ["order_id", "line_no"]
    )
    q_count = quarantined.count()
    if q_count:
        write_table(
            quarantined.withColumn("_run_id", F.lit(run_id)),
            layout,
            "silver",
            "silver_sales_order_line_quarantine",
            mode="append",
        )
    out["quarantined"] = q_count
    log_run(spark, layout, run_id, "silver", "SUCCEEDED", q_count, f"quarantined={q_count}")
    return out


# --------------------------------------------------------------------------- #
# 30 - gold dimensions
# --------------------------------------------------------------------------- #
def run_gold_dimensions(spark: SparkSession, layout: Layout, run_id: str, load_date: str) -> dict:
    # dim_date: static range, rebuilt only if missing
    if not table_exists(spark, layout, "gold", "dim_date"):
        write_table(build_dim_date(spark, "2020-01-01", "2030-12-31"), layout, "gold", "dim_date")

    cur_c = read_table_or_empty(spark, layout, "gold", "dim_customer", DIM_CUSTOMER_SCHEMA)
    inc_c = read_table(spark, layout, "silver", "silver_customer")
    dim_c = scd2_dimension(
        cur_c,
        inc_c,
        "customer_code",
        CUSTOMER_TRACKED,
        "customer_key",
        load_date,
        unknown_values={
            "customer_name": "Unknown",
            "channel": "Unknown",
            "region": "Unknown",
            "account_manager": "Unknown",
            "credit_tier": "U",
        },
    )
    overwrite_from_self(spark, dim_c, layout, "gold", "dim_customer")

    cur_p = read_table_or_empty(spark, layout, "gold", "dim_product", DIM_PRODUCT_SCHEMA)
    inc_p = read_table(spark, layout, "silver", "silver_product")
    dim_p = scd1_dimension(
        cur_p,
        inc_p,
        "product_sku",
        PRODUCT_ATTRS,
        "product_key",
        unknown_values={
            "product_name": "Unknown",
            "brand": "Unknown",
            "category": "Unknown",
            "pack_size": "Unknown",
            "standard_cost_gbp": 0,
            "is_active": False,
        },
    )
    overwrite_from_self(spark, dim_p, layout, "gold", "dim_product")

    res = {
        "dim_customer_rows": read_table(spark, layout, "gold", "dim_customer").count(),
        "dim_product_rows": read_table(spark, layout, "gold", "dim_product").count(),
    }
    log_run(spark, layout, run_id, "gold.dimensions", "SUCCEEDED", res["dim_customer_rows"])
    return res


# --------------------------------------------------------------------------- #
# 40 - gold fact
# --------------------------------------------------------------------------- #
def run_gold_fact_sales(spark: SparkSession, layout: Layout, run_id: str, full_reload: bool = False) -> dict:
    wm_name = "fact_sales"
    watermark = None if full_reload else get_watermark(spark, layout, wm_name)
    lines = read_table(spark, layout, "silver", "silver_sales_order_line")
    if watermark is not None:
        lines = lines.where(F.col("_silver_loaded_at") > F.lit(watermark))
    lines = lines.cache()
    new_wm = lines.agg(F.max("_silver_loaded_at")).first()[0]
    if new_wm is None:
        log_run(spark, layout, run_id, "gold.fact_sales", "SKIPPED", 0, "no new rows")
        return {"rows": 0}

    fact = build_fact_sales(
        lines,
        read_table(spark, layout, "gold", "dim_customer"),
        read_table(spark, layout, "gold", "dim_product"),
    )
    if full_reload and table_exists(spark, layout, "gold", "fact_sales"):
        write_table(fact.where("order_status <> 'CANCELLED'"), layout, "gold", "fact_sales")
        stats = {"mode": "full_reload"}
    else:
        stats = merge_upsert(
            spark,
            fact,
            layout,
            "gold",
            "fact_sales",
            FACT_SALES_KEYS,
            delete_condition="s.order_status = 'CANCELLED'",
        )
    set_watermark(spark, layout, wm_name, new_wm)
    lines.unpersist()
    n = read_table(spark, layout, "gold", "fact_sales").count()
    log_run(spark, layout, run_id, "gold.fact_sales", "SUCCEEDED", n, str(stats))
    return {"rows": n, **stats}


# --------------------------------------------------------------------------- #
# 50 - gold aggregate
# --------------------------------------------------------------------------- #
def run_gold_sales_summary(spark: SparkSession, layout: Layout, run_id: str) -> dict:
    summary = weekly_sales_summary(
        read_table(spark, layout, "gold", "fact_sales"),
        read_table(spark, layout, "gold", "dim_date"),
        read_table(spark, layout, "gold", "dim_customer"),
        read_table(spark, layout, "gold", "dim_product"),
    )
    write_table(summary, layout, "gold", "agg_sales_weekly")
    n = read_table(spark, layout, "gold", "agg_sales_weekly").count()
    log_run(spark, layout, run_id, "gold.agg_sales_weekly", "SUCCEEDED", n)
    return {"rows": n}


# --------------------------------------------------------------------------- #
# 90 - reconciliation
# --------------------------------------------------------------------------- #
def run_reconciliation(spark: SparkSession, layout: Layout, run_id: str, fail_on_mismatch: bool = True):
    legacy = monthly_fact_totals_legacy(read_table(spark, layout, "bronze", "legacy_dw_factsales"))
    fabric = monthly_fact_totals_fabric(read_table(spark, layout, "gold", "fact_sales"))
    rec = reconcile(legacy, fabric, ["year_month"], ["row_count", "quantity_cases", "net_sales_gbp"])
    rec = rec.withColumn("run_id", F.lit(run_id)).withColumn(
        "checked_at", F.lit(dt.datetime.now(dt.UTC).replace(tzinfo=None))
    )
    write_table(rec, layout, "bronze", "ops_reconciliation", mode="append")
    bad = rec.where("status <> 'MATCH'").count()
    log_run(spark, layout, run_id, "reconciliation", "FAILED" if bad else "SUCCEEDED", bad)
    if bad and fail_on_mismatch:
        raise AssertionError(f"Reconciliation failed: {bad} month(s) differ - see ops_reconciliation")
    return rec

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
