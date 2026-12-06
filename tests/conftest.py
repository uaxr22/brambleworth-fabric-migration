import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

# CI runs the suite twice: parquet (fast, no jars) and delta (real MERGE semantics).
TABLE_FORMAT = os.environ.get("BWB_TABLE_FORMAT", "parquet")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("bwb-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")  # Fabric sessions run in UTC
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
    )
    if TABLE_FORMAT == "delta":
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def layout(tmp_path):
    from bwb_fabric.config import local_layout

    return local_layout(str(tmp_path), table_format=TABLE_FORMAT)
