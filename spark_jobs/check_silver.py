"""Step 5 check: prove every Silver rule worked."""
from pyspark.sql import functions as F
from common import get_spark, LAKE

spark = get_spark("check-silver")
bronze = spark.read.format("delta").load(f"{LAKE}/bronze/telemetry")
silver = spark.read.format("delta").load(f"{LAKE}/silver/telemetry")

b, s = bronze.count(), silver.count()
b_unique = bronze.select("event_id").distinct().count()
print("\n=== 1. De-duplication ===")
print(f"Bronze rows: {b:,}   unique event_ids: {b_unique:,}   Silver rows: {s:,}")
print(f"Duplicates removed: {b - s:,}   Silver has duplicates left: "
      f"{s - silver.select('event_id').distinct().count()}")

print("\n=== 2. PHI check (these columns must NOT exist in Silver) ===")
for col in ["patient_name", "member_name", "member_ssn", "member_dob"]:
    print(f"  {col:<13} present in Silver telemetry? {col in silver.columns}")
policy = spark.read.format("delta").load(f"{LAKE}/silver/dim_policy")
policy.select("policy_id", "member_token", "age_band", "plan_type", "status").show(3, truncate=24)

print("=== 3. Join coverage (every reading should find its lot and policy) ===")
silver.select(
    F.sum(F.col("lot_id").isNull().cast("int")).alias("missing_lot"),
    F.sum(F.col("policy_id").isNull().cast("int")).alias("missing_policy")).show()

print("=== 4. Late uploads kept by the watermark ===")
silver.filter("is_late_upload").select(
    F.count("*").alias("late_readings_kept"),
    F.round(F.max("upload_delay_min"), 1).alias("max_delay_min")).show()

print("=== 5. Which lot / supplier is failing? ===")
(silver.groupBy("lot_id", "battery_supplier")
       .agg(F.countDistinct("device_id").alias("pumps"),
            F.sum(F.col("is_overheat").cast("int")).alias("overheat_readings"),
            F.countDistinct(F.when(F.col("is_overheat"), F.col("device_id"))).alias("pumps_overheating"),
            F.round(F.avg("dose_accuracy_pct"), 1).alias("avg_dose_accuracy"))
       .orderBy(F.desc("overheat_readings"))
       .show())
spark.stop()