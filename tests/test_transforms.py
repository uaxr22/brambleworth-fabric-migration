"""Unit tests for the T-SQL -> PySpark conversions (pure DataFrame functions)."""

import datetime as dt
from decimal import Decimal

from pyspark.sql import functions as F

from bwb_fabric.aggregates import weekly_sales_summary
from bwb_fabric.dimensions import build_dim_date, scd1_dimension, scd2_dimension
from bwb_fabric.facts import build_fact_sales
from bwb_fabric.quality import SALES_LINE_RULES, Rule, apply_rules, summarise_rules
from bwb_fabric.reconciliation import reconcile
from bwb_fabric.silver import conform_customers, conform_sales_lines, latest_per_key

TS1 = dt.datetime(2025, 1, 1, 10, 0)
TS2 = dt.datetime(2025, 1, 2, 10, 0)


# --------------------------------------------------------------------------- silver
def test_latest_per_key_keeps_latest_and_nulls_last(spark):
    df = spark.createDataFrame(
        [("A", 1, TS1), ("A", 2, TS2), ("A", 3, None), ("B", 9, TS1)], "k string, v int, ts timestamp"
    )
    out = {r.k: r.v for r in latest_per_key(df, ["k"], ["ts"]).collect()}
    assert out == {"A": 2, "B": 9}


def test_conform_customers_normalises_codes_and_defaults(spark):
    bronze = spark.createDataFrame(
        [
            (" c0004 ", "greenleaf GROCERS", "grc", "", None, None, TS1, TS1),
            ("C0004", "Greenleaf Grocers", "ONL", "London", "A. Patel", "a", TS2, TS2),
            ("C0005", "x", "ZZZ", None, "B", "B", TS1, TS1),
        ],
        "customer_code string, customer_name string, channel_code string, region string, "
        "account_manager string, credit_tier string, last_modified_ts timestamp, _ingested_at timestamp",
    )
    rows = {r.customer_code: r for r in conform_customers(bronze).collect()}
    assert set(rows) == {"C0004", "C0005"}  # case-insensitive key collapsed
    assert rows["C0004"].channel == "Online" and rows["C0004"].credit_tier == "A"
    assert rows["C0005"].channel == "Other" and rows["C0005"].region == "Unknown"


def test_conform_sales_lines_dedupes_and_defaults_discount(spark):
    bronze = spark.createDataFrame(
        [
            ("so1", 1, dt.date(2025, 1, 1), "c1", "p1", 5, Decimal("2.0000"), None, "open", TS1, TS1),
            ("SO1", 1, dt.date(2025, 1, 1), "C1", "P1", 7, Decimal("2.0000"), None, "invoiced", TS2, TS2),
        ],
        "order_id string, line_no int, order_date date, customer_code string, product_sku string, "
        "quantity_cases int, unit_price_gbp decimal(18,4), discount_pct decimal(5,2), status string, "
        "last_modified_ts timestamp, _ingested_at timestamp",
    )
    rows = conform_sales_lines(bronze).collect()
    assert len(rows) == 1
    assert rows[0].quantity_cases == 7 and rows[0].status == "INVOICED"
    assert rows[0].discount_pct == Decimal("0.00")


# --------------------------------------------------------------------------- quality
def test_apply_rules_quarantines_errors_and_flags_warnings(spark):
    df = spark.createDataFrame([("a", 5), (None, 5), ("c", -1), ("d", 200)], "id string, qty int")
    rules = [
        Rule("id_nn", "not_null", column="id"),
        Rule("qty_pos", "range", column="qty", min_value=1),
        Rule("qty_small", "expression", expression="qty < 100", severity="warn"),
    ]
    valid, bad = apply_rules(df, rules)
    assert sorted(r.id for r in valid.collect()) == ["a", "d"]
    assert bad.count() == 2
    assert [r._dq_warnings for r in valid.where("id = 'd'").collect()] == [["qty_small"]]
    summary = {r.rule_name: r.failed_rows for r in summarise_rules(df, rules, "t", "r1").collect()}
    assert summary == {"id_nn": 1, "qty_pos": 1, "qty_small": 1}


def test_sales_line_rules_cover_status_domain(spark):
    names = {r.name for r in SALES_LINE_RULES}
    assert {"status_valid", "quantity_positive", "customer_code_not_null"} <= names


# --------------------------------------------------------------------------- dimensions
def test_dim_date_fiscal_and_iso_attributes(spark):
    rows = {r.date_key: r for r in build_dim_date(spark, "2025-03-30", "2025-04-07").collect()}
    assert rows[20250331].fiscal_year == 2025 and rows[20250331].fiscal_period == 12
    assert rows[20250401].fiscal_year == 2026 and rows[20250401].fiscal_period == 1
    assert rows[20250401].fiscal_year_label == "FY26"
    assert rows[20250407].iso_day_of_week == 1  # Monday
    assert rows[20250406].iso_day_of_week == 7 and rows[20250406].is_weekend
    assert rows[20250403].week_start_date == dt.date(2025, 3, 31)


def _prod_df(spark, rows):
    return spark.createDataFrame(rows, "product_sku string, product_name string")


def test_scd1_keeps_keys_updates_in_place_and_adds_unknown(spark):
    current = spark.createDataFrame(
        [(1, "P1", "Old name"), (2, "P2", "Two"), (-1, "UNKNOWN", "Unknown")],
        "product_key long, product_sku string, product_name string",
    )
    incoming = _prod_df(spark, [("P1", "New name"), ("P3", "Three")])
    out = {
        r.product_sku: r
        for r in scd1_dimension(
            current, incoming, "product_sku", ["product_name"], "product_key", {"product_name": "Unknown"}
        ).collect()
    }
    assert out["P1"].product_key == 1 and out["P1"].product_name == "New name"
    assert out["P2"].product_key == 2  # retained though absent from extract
    assert out["P3"].product_key == 3
    assert out["UNKNOWN"].product_key == -1
    assert len(out) == 4


def _cust_schema():
    return (
        "customer_key long, customer_code string, region string, row_hash string, "
        "effective_from date, effective_to date, is_current boolean"
    )


def test_scd2_initial_load_opens_from_1900(spark):
    empty = spark.createDataFrame([], _cust_schema())
    inc = spark.createDataFrame([("C1", "London"), ("C2", "Wales")], "customer_code string, region string")
    out = scd2_dimension(empty, inc, "customer_code", ["region"], "customer_key", "2025-11-30", {"region": "Unknown"})
    rows = {r.customer_code: r for r in out.collect()}
    assert rows["C1"].effective_from == dt.date(1900, 1, 1)
    assert rows["C1"].is_current and rows["C1"].effective_to == dt.date(9999, 12, 31)
    assert {rows["C1"].customer_key, rows["C2"].customer_key} == {1, 2}
    assert rows["UNKNOWN"].customer_key == -1


def test_scd2_change_expires_old_and_opens_new_version(spark):
    empty = spark.createDataFrame([], _cust_schema())
    day1 = spark.createDataFrame([("C1", "London"), ("C2", "Wales")], "customer_code string, region string")
    v1 = scd2_dimension(empty, day1, "customer_code", ["region"], "customer_key", "2025-11-30", {"region": "Unknown"})
    v1 = spark.createDataFrame(v1.collect(), v1.schema)
    day2 = spark.createDataFrame([("C1", "Scotland"), ("C3", "Yorkshire")], "customer_code string, region string")
    v2 = scd2_dimension(v1, day2, "customer_code", ["region"], "customer_key", "2025-12-01", {"region": "Unknown"})
    c1 = sorted(v2.where("customer_code = 'C1'").collect(), key=lambda r: r.effective_from)
    assert len(c1) == 2
    assert c1[0].region == "London" and not c1[0].is_current and c1[0].effective_to == dt.date(2025, 11, 30)
    assert c1[1].region == "Scotland" and c1[1].is_current and c1[1].effective_from == dt.date(2025, 12, 1)
    assert c1[1].customer_key not in (1, 2)  # new surrogate key for the new version
    c2 = v2.where("customer_code = 'C2'").collect()
    assert len(c2) == 1 and c2[0].is_current  # unchanged and absent from extract -> untouched
    assert v2.where("customer_code = 'C3' AND is_current").count() == 1
    assert v2.select("customer_key").distinct().count() == v2.count()  # keys unique

    # re-running with the same data is idempotent
    v2 = spark.createDataFrame(v2.collect(), v2.schema)
    v3 = scd2_dimension(v2, day2, "customer_code", ["region"], "customer_key", "2025-12-01", {"region": "Unknown"})
    assert v3.count() == v2.count()


# --------------------------------------------------------------------------- facts
def test_fact_point_in_time_keys_unknown_member_and_rounding(spark):
    dim_c = spark.createDataFrame(
        [
            (1, "C1", dt.date(1900, 1, 1), dt.date(2025, 11, 30)),
            (5, "C1", dt.date(2025, 12, 1), dt.date(9999, 12, 31)),
            (-1, "UNKNOWN", dt.date(1900, 1, 1), dt.date(9999, 12, 31)),
        ],
        "customer_key long, customer_code string, effective_from date, effective_to date",
    )
    dim_p = spark.createDataFrame(
        [(10, "P1", Decimal("0.0500"))], "product_key long, product_sku string, standard_cost_gbp decimal(18,4)"
    )
    lines = spark.createDataFrame(
        [
            ("SO1", 1, dt.date(2025, 11, 30), "C1", "P1", 1, Decimal("0.1250"), Decimal("0.00"), "OPEN", TS1),
            ("SO2", 1, dt.date(2025, 12, 1), "C1", "P1", 3, Decimal("10.0000"), Decimal("2.50"), "OPEN", TS1),
            ("SO3", 1, dt.date(2025, 12, 1), "C9", "PX", 1, Decimal("1.0000"), Decimal("0.00"), "OPEN", TS1),
        ],
        "order_id string, line_no int, order_date date, customer_code string, product_sku string, "
        "quantity_cases int, unit_price_gbp decimal(18,4), discount_pct decimal(5,2), status string, "
        "last_modified_ts timestamp",
    )
    rows = {r.order_id: r for r in build_fact_sales(lines, dim_c, dim_p).collect()}
    assert rows["SO1"].customer_key == 1 and rows["SO2"].customer_key == 5  # point in time
    assert rows["SO3"].customer_key == -1 and rows["SO3"].product_key == -1
    assert rows["SO1"].gross_sales_gbp == Decimal("0.13")  # HALF_UP like T-SQL, not banker's 0.12
    assert rows["SO2"].discount_gbp == Decimal("0.75") and rows["SO2"].net_sales_gbp == Decimal("29.25")
    assert rows["SO2"].order_date_key == 20251201
    assert rows["SO2"].gross_margin_gbp == Decimal("29.10")  # 29.25 - 3*0.05


# --------------------------------------------------------------------------- aggregates
def test_weekly_summary_rolling_wow_and_rank(spark):
    dim_date = build_dim_date(spark, "2025-01-01", "2025-02-28")
    dim_c = spark.createDataFrame([(1, "Grocery")], "customer_key long, channel string")
    dim_p = spark.createDataFrame([(1, "Snacks"), (2, "Beverages")], "product_key long, category string")
    weeks = [20250106, 20250113, 20250120, 20250127, 20250203]
    fact_rows = [(f"O{i}", 1, d, 1, 1, "INVOICED", 1, Decimal(100 * (i + 1)), Decimal(10)) for i, d in enumerate(weeks)]
    fact_rows.append(("X", 1, 20250106, 1, 2, "INVOICED", 1, Decimal(50), Decimal(5)))
    fact_rows.append(("Y", 1, 20250106, 1, 2, "CANCELLED", 1, Decimal(999), Decimal(5)))
    fact = spark.createDataFrame(
        fact_rows,
        "order_id string, line_no int, order_date_key int, customer_key long, product_key long, "
        "order_status string, quantity_cases int, net_sales_gbp decimal(18,2), gross_margin_gbp decimal(18,2)",
    )
    out = weekly_sales_summary(fact, dim_date, dim_c, dim_p)
    snacks = out.where("category = 'Snacks'").orderBy("week_start_date").collect()
    assert [float(r.net_sales_gbp) for r in snacks] == [100, 200, 300, 400, 500]
    assert float(snacks[4].rolling_4wk_avg_net_sales_gbp) == 350.0  # avg(200..500)
    assert float(snacks[1].wow_change_pct) == 100.0
    assert snacks[0].wow_change_pct is None
    wk1 = {
        r.category: r.category_rank_in_channel for r in out.where(F.col("week_start_date") == "2025-01-06").collect()
    }
    assert wk1 == {"Snacks": 1, "Beverages": 2}  # cancelled 999 excluded


# --------------------------------------------------------------------------- reconciliation
def test_reconcile_statuses(spark):
    legacy = spark.createDataFrame([("202501", 10.0), ("202502", 5.0), ("202503", 1.0)], "m string, v double")
    fabric = spark.createDataFrame([("202501", 10.004), ("202502", 6.0), ("202504", 1.0)], "m string, v double")
    out = {r.m: r.status for r in reconcile(legacy, fabric, ["m"], ["v"]).collect()}
    assert out == {
        "202501": "MATCH",
        "202502": "MISMATCH",
        "202503": "MISSING_IN_FABRIC",
        "202504": "MISSING_IN_LEGACY",
    }
