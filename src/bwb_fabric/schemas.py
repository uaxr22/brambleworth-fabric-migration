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
