"""Bronze: raw landing files -> append-only Delta tables with audit columns.

Replaces the legacy ``COPY INTO stg.*`` + ``TRUNCATE`` pattern. Bronze is never
truncated: it is the replayable history of every extract that arrived.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bwb_fabric.config import Layout
from bwb_fabric.schemas import LANDING_SCHEMAS


def landing_path(layout: Layout, entity: str) -> str:
    return layout.files("bronze", f"landing/erp/{entity}")


def read_landing(spark: SparkSession, layout: Layout, entity: str) -> DataFrame:
    """Read every CSV under the entity landing folder with an enforced schema."""
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "FAILFAST")  # malformed files fail the run instead of nulls
        .option("recursiveFileLookup", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(LANDING_SCHEMAS[entity])
        .load(landing_path(layout, entity))
    )


def add_audit_columns(df: DataFrame, run_id: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_run_id", F.lit(run_id))
    )
