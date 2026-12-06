"""Gold fact: fact_sales.  Conversion of ``dw.usp_Load_FactSales``."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from bwb_fabric.config import UNKNOWN_MEMBER_KEY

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
