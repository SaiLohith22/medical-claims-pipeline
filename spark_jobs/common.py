"""
Shared Spark setup for every job (Bronze, Silver, Gold).

Adds two things plain Spark does not have:
  1. Delta Lake      - ACID tables on top of files (io.delta:delta-spark)
  2. S3 support      - the "s3a://" file system (org.apache.hadoop:hadoop-aws)
Both are downloaded automatically the first time (a few minutes) and cached.
"""
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

BUCKET = os.getenv("LAKE_BUCKET", "medpulse-lake")
RAW_TELEMETRY = f"s3a://{BUCKET}/raw/telemetry/"
LAKE = f"s3a://{BUCKET}/lake"
CHECKPOINTS = f"s3a://{BUCKET}/checkpoints"


def get_spark(app_name):
    endpoint = os.getenv("AWS_ENDPOINT_URL")          # set -> LocalStack, unset -> real AWS
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
                .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.ivy", "/app/.ivy2")       # cache downloaded jars in the project
        # --- Delta Lake ---
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # --- S3 access ---
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", ""))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    if endpoint:                                      # LocalStack needs these 3 extra settings
        builder = (builder
                   .config("spark.hadoop.fs.s3a.endpoint", endpoint)
                   .config("spark.hadoop.fs.s3a.path.style.access", "true")
                   .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false"))

    # adds the Delta jar that matches the installed delta-spark version, plus hadoop-aws
    # (hadoop-aws 3.3.4 matches the Hadoop version inside PySpark 3.5.x)
    builder = configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"])
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark