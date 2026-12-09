"""
Step 5b: SILVER telemetry - the streaming heart of the pipeline.

Bronze (raw) --> Silver (clean, trusted, joined, no PHI)
The rules themselves live in transforms.silver_telemetry (unit tested in tests/).

Run: python spark_jobs/silver_telemetry.py              (process new Bronze data, then stop)
     python spark_jobs/silver_telemetry.py --continuous (keep running every 30 s)
"""
import argparse
from pyspark.sql import functions as F
from common import get_spark, LAKE, CHECKPOINTS
from transforms import silver_telemetry, WATERMARK

BRONZE = f"{LAKE}/bronze/telemetry"
SILVER = f"{LAKE}/silver"
OUT = f"{SILVER}/telemetry"
CHECKPOINT = f"{CHECKPOINTS}/silver_telemetry"


def load_reference(spark):
    devices = spark.read.format("delta").load(f"{SILVER}/dim_device") \
        .select("device_id", "lot_id", F.col("firmware").alias("device_firmware"))
    lots = spark.read.format("delta").load(f"{SILVER}/dim_lot") \
        .select("lot_id", "factory_line", "battery_supplier")
    policies = spark.read.format("delta").load(f"{SILVER}/dim_policy") \
        .select("device_id", "policy_id", "member_token", "plan_type", "age_band")
    return devices.join(lots, "lot_id", "left").join(policies, "device_id", "left")


def main(continuous):
    spark = get_spark("silver-telemetry")
    bronze = spark.readStream.format("delta").load(BRONZE)
    silver = silver_telemetry(bronze, load_reference(spark))

    writer = (silver.writeStream.format("delta")
              .outputMode("append")
              .option("checkpointLocation", CHECKPOINT)
              .partitionBy("event_date"))
    writer = (writer.trigger(processingTime="30 seconds") if continuous
              else writer.trigger(availableNow=True))

    print(f"Silver: {BRONZE}  ->  {OUT}   (watermark {WATERMARK})")
    query = writer.start(OUT)
    query.awaitTermination()
    if query.lastProgress:
        print(f"Last micro-batch: {query.lastProgress['numInputRows']:,} input rows "
              f"(batch id {query.lastProgress['batchId']})")
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--continuous", action="store_true")
    main(ap.parse_args().continuous)
