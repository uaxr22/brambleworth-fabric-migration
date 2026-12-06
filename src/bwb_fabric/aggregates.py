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
