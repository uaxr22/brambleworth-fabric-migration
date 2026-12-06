"""Gold dimensions: date, SCD type 1 and SCD type 2 builders.

Functions are pure (DataFrame in, DataFrame out) so they are unit-testable
without a lakehouse. Dimensions are small, so jobs rebuild and atomically
overwrite them; Delta time travel keeps the previous versions.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from bwb_fabric.config import FISCAL_YEAR_START_MONTH, HIGH_DATE, UNKNOWN_MEMBER_KEY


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
