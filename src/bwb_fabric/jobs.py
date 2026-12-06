"""Job entry points called by the Fabric notebooks (one per notebook).

Notebooks stay thin: parameters + ``run_*`` call + display. All logic lives
here and in the transformation modules, which are unit tested in CI.
"""

import datetime as dt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bwb_fabric.aggregates import weekly_sales_summary
from bwb_fabric.bronze import add_audit_columns, landing_path, read_landing
from bwb_fabric.config import LANDING_ENTITIES, Layout
from bwb_fabric.dimensions import build_dim_date, scd1_dimension, scd2_dimension
from bwb_fabric.facts import FACT_SALES_KEYS, build_fact_sales
from bwb_fabric.quality import SALES_LINE_RULES, apply_rules, summarise_rules
from bwb_fabric.reconciliation import monthly_fact_totals_fabric, monthly_fact_totals_legacy, reconcile
from bwb_fabric.sample_data import CUSTOMER_COLS, LINE_COLS, PRODUCT_COLS, generate_batches, legacy_fact_rows
from bwb_fabric.silver import conform_customers, conform_products, conform_sales_lines
from bwb_fabric.storage import (
    get_watermark,
    log_run,
    merge_upsert,
    overwrite_from_self,
    read_table,
    read_table_or_empty,
    set_watermark,
    table_exists,
    write_table,
)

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
