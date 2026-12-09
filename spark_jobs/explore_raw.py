"""
Step 2c: Look at the raw data with Spark and PROVE each scenario is in it.
Run: python spark_jobs/explore_raw.py
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("explore-raw").master("local[*]")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

lots = spark.read.csv("data/reference/lots.csv", header=True, inferSchema=True)
devices = spark.read.csv("data/reference/devices.csv", header=True, inferSchema=True)
policies = spark.read.csv("data/reference/policies.csv", header=True, inferSchema=True)
tele = (spark.read.json("data/landing/telemetry/telemetry_sample.jsonl")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("sent_time", F.to_timestamp("sent_time")))

print("\n=== Factory lots ===")
lots.show()

print(f"Devices: {devices.count():,}   Policies: {policies.count():,}   Readings: {tele.count():,}")

print("\n=== Scenario 3: duplicate readings (same event_id more than once) ===")
dupes = tele.groupBy("event_id").count().filter("count > 1")
print(f"Duplicate event_ids: {dupes.count():,}")

print("\n=== Scenario 2: late readings (uploaded 5+ minutes after they happened) ===")
late = tele.withColumn("delay_min",
                       (F.col("sent_time").cast("long") - F.col("event_time").cast("long")) / 60)
late.filter("delay_min > 5").select(
    F.count("*").alias("late_readings"),
    F.round(F.min("delay_min"), 1).alias("min_delay_min"),
    F.round(F.max("delay_min"), 1).alias("max_delay_min")).show()

print("=== Scenario 4: which lot is overheating? ===")
(tele.join(devices.select("device_id", "lot_id"), "device_id")
     .groupBy("lot_id")
     .agg(F.round(F.avg("battery_temp_c"), 1).alias("avg_temp_c"),
          F.round(F.max("battery_temp_c"), 1).alias("max_temp_c"),
          F.sum(F.when(F.col("error_code") == "E201_OVERHEAT", 1).otherwise(0)).alias("overheat_errors"),
          F.round(100 * F.avg(F.col("dose_delivered_u") / F.col("dose_requested_u")), 1)
           .alias("dose_accuracy_pct"))
     .orderBy(F.desc("overheat_errors"))
     .show())

print("=== Scenario 5: PHI that must be hashed before analysts see it ===")
policies.select("policy_id", "member_name", "member_ssn", "member_dob").show(3)

print("=== Scenario 7: lapsed policies ===")
policies.groupBy("status").count().show()

spark.stop()