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
