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
