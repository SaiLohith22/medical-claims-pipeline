"""
Shared test setup. One small local Spark session for all tests.

It tries to start Spark WITH Delta Lake (needed for the MERGE test). If the Delta jars
can't be loaded, it falls back to plain Spark and the Delta tests are skipped.
"""
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "spark_jobs"))
sys.path.insert(0, str(ROOT / "simulator"))

from pyspark.sql import SparkSession  # noqa: E402


def _builder():
    b = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1"))
    if (ROOT / ".ivy2").exists():
        b = b.config("spark.jars.ivy", str(ROOT / ".ivy2"))
    return b


@pytest.fixture(scope="session")
def spark_and_delta():
    try:
        from delta import configure_spark_with_delta_pip
        spark = configure_spark_with_delta_pip(
            _builder()
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")).getOrCreate()
        spark.range(1).write.format("delta").mode("overwrite").save(
            str(ROOT / "data" / "_pytest_delta_probe"))
        delta_ok = True
    except Exception:
        SparkSession.builder.getOrCreate().stop() if SparkSession.getActiveSession() else None
        spark = _builder().getOrCreate()
        delta_ok = False
    spark.sparkContext.setLogLevel("ERROR")
    yield spark, delta_ok
    spark.stop()


@pytest.fixture(scope="session")
def spark(spark_and_delta):
    return spark_and_delta[0]


@pytest.fixture(scope="session")
def delta_available(spark_and_delta):
    return spark_and_delta[1]
