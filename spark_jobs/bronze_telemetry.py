"""
Step 4b: BRONZE layer - raw S3 files -> Delta Lake table, with Structured Streaming.

Bronze rule: keep the data EXACTLY as it arrived (no cleaning, no de-duplication),
plus a few columns that record WHEN and FROM WHERE each row was loaded.
If a later layer has a bug, we can always rebuild it from Bronze.

Run:  python spark_jobs/bronze_telemetry.py                (process all new files, then stop)
      python spark_jobs/bronze_telemetry.py --continuous   (keep watching every 30 s)
"""
import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType)
from common import get_spark, RAW_TELEMETRY, LAKE, CHECKPOINTS

BRONZE_PATH = f"{LAKE}/bronze/telemetry"
CHECKPOINT = f"{CHECKPOINTS}/bronze_telemetry"

# Streaming jobs need an explicit schema (Spark can't "guess" from files that don't exist yet).
# Timestamps stay as text here; Silver turns them into real timestamps.
RAW_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("device_id", StringType()),
    StructField("patient_name", StringType()),          # PHI - Bronze access is restricted
    StructField("event_time", StringType()),
    StructField("sent_time", StringType()),
    StructField("glucose_mg_dl", IntegerType()),
    StructField("battery_temp_c", DoubleType()),
    StructField("dose_requested_u", DoubleType()),
    StructField("dose_delivered_u", DoubleType()),
    StructField("error_code", StringType()),
    StructField("firmware", StringType()),
    StructField("_corrupt_record", StringType()),       # broken lines land here instead of crashing
])


def main(continuous):
    spark = get_spark("bronze-telemetry")

    raw = (spark.readStream
           .format("json")
           .schema(RAW_SCHEMA)
           .option("mode", "PERMISSIVE")                # keep bad rows, don't fail the job
           .option("recursiveFileLookup", "true")       # read inside dt=/hour= folders
           .option("maxFilesPerTrigger", 20)            # at most 20 files per micro-batch
           .load(RAW_TELEMETRY))

    bronze = (raw
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingest_date", F.to_date("_ingested_at")))

    writer = (bronze.writeStream
              .format("delta")
              .outputMode("append")
              .option("checkpointLocation", CHECKPOINT)  # remembers which files are done
              .partitionBy("_ingest_date"))

    writer = (writer.trigger(processingTime="30 seconds") if continuous
              else writer.trigger(availableNow=True))    # process what's there, then stop

    print(f"Bronze: {RAW_TELEMETRY}  ->  {BRONZE_PATH}")
    query = writer.start(BRONZE_PATH)
    query.awaitTermination()

    last = query.lastProgress
    if last:
        print(f"Last micro-batch: {last['numInputRows']:,} rows (batch id {last['batchId']})")
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--continuous", action="store_true")
    main(ap.parse_args().continuous)