"""Step 4b check: what is in the Bronze Delta table?"""
from pyspark.sql import functions as F
from common import get_spark, LAKE

spark = get_spark("check-bronze")
path = f"{LAKE}/bronze/telemetry"
bronze = spark.read.format("delta").load(path)

total = bronze.count()
unique = bronze.select("event_id").distinct().count()
print(f"\nBronze rows:          {total:,}")
print(f"Unique event_ids:     {unique:,}")
print(f"Duplicates (kept on purpose in Bronze): {total - unique:,}")
print(f"Corrupt rows:         {bronze.filter(F.col('_corrupt_record').isNotNull()).count():,}")
print(f"Source files loaded:  {bronze.select('_source_file').distinct().count():,}")

print("\n=== Delta table history (every write is a new VERSION) ===")
(spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
      .select("version", "timestamp", "operation",
              F.col("operationMetrics.numOutputRows").alias("rows_added"))
      .orderBy("version").show(truncate=False))

print("=== Sample rows ===")
bronze.select("device_id", "event_time", "battery_temp_c", "error_code",
              "_ingested_at").show(5, truncate=False)
spark.stop()