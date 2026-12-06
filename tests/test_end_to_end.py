"""Runs the full nightly chain locally on the sample data, twice (day1, day2),
and checks parity against the independent legacy oracle - the same check the
nb_90_reconciliation notebook performs in Fabric."""

import shutil
from pathlib import Path

from bwb_fabric import jobs
from bwb_fabric.storage import read_table


def _local_mv(src: str, dst: str) -> None:
    Path(dst).parent.mkdir(parents=True, exist_ok=True)
    shutil.move(src, dst)


def _run_day(spark, layout, batch, run_id, load_date):
    jobs.run_generate_sample_data(spark, layout, batch)
    jobs.run_bronze(spark, layout, run_id, archive_fn=_local_mv)
    silver = jobs.run_silver(spark, layout, run_id)
    jobs.run_gold_dimensions(spark, layout, run_id, load_date)
    jobs.run_gold_fact_sales(spark, layout, run_id)
    jobs.run_gold_sales_summary(spark, layout, run_id)
    rec = jobs.run_reconciliation(spark, layout, run_id, fail_on_mismatch=False)
    return silver, rec


def test_nightly_chain_day1_then_day2(spark, layout):
    silver1, rec1 = _run_day(spark, layout, "day1", "run-day1", "2025-11-30")
    assert silver1["quarantined"] == 0
    assert rec1.where("status <> 'MATCH'").count() == 0, rec1.where("status <> 'MATCH'").collect()
    fact1 = read_table(spark, layout, "gold", "fact_sales").count()

    # landing folder archived -> a rerun of bronze ingests nothing
    assert jobs.run_bronze(spark, layout, "run-noop", archive_fn=_local_mv)["sales_order_lines"] == 0

    silver2, rec2 = _run_day(spark, layout, "day2", "run-day2", "2025-12-01")
    assert silver2["quarantined"] == 2  # blank customer + negative qty
    assert rec2.where("status <> 'MATCH'").count() == 0, rec2.where("status <> 'MATCH'").collect()

    fact = read_table(spark, layout, "gold", "fact_sales")
    # 40 new orders + 1 unknown-customer order - 3 cancellations
    assert fact.count() == fact1 + 40 + 1 - 3
    assert fact.where("order_status = 'CANCELLED'").count() == 0
    assert fact.where("order_id = 'SO900003'").first().customer_key == -1

    dim_c = read_table(spark, layout, "gold", "dim_customer")
    assert dim_c.where("customer_code = 'C0001'").count() == 2  # SCD2 history
    assert dim_c.where("is_current").groupBy("customer_code").count().where("count > 1").count() == 0
    assert dim_c.where("customer_code = 'C0026' AND is_current").count() == 1

    dim_p = read_table(spark, layout, "gold", "dim_product")
    assert dim_p.where("product_name LIKE '%(New Look)'").count() == 1  # SCD1 overwrite
    assert dim_p.where("product_sku = 'BWB-2001'").count() == 1

    assert read_table(spark, layout, "gold", "agg_sales_weekly").count() > 0
    assert read_table(spark, layout, "silver", "silver_sales_order_line_quarantine").count() == 2
