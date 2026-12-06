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

from bwb_fabric.config import Layout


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
