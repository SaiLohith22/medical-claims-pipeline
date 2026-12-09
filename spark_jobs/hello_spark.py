from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Start Spark. "local[*]" = use all CPU cores on this machine
spark = (SparkSession.builder
         .appName("hello-spark")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "4")  # small data -> fewer pieces
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")  # hide noisy logs

# 2. Five fake pump readings: device, factory lot, battery temp, dose accuracy
readings = [
    ("PUMP-001", "LOT-A", 36.5, 98),
    ("PUMP-002", "LOT-A", 37.1, 97),
    ("PUMP-003", "LOT-B", 48.9, 61),
    ("PUMP-004", "LOT-B", 51.2, 55),
    ("PUMP-005", "LOT-C", 36.9, 99),
]
df = spark.createDataFrame(readings, ["device_id", "lot_id", "battery_temp_c", "dose_accuracy_pct"])

print("\n=== 1. All readings ===")
df.show()

print("=== 2. Overheating pumps (battery above 45 C) ===")
hot = df.filter(F.col("battery_temp_c") > 45)
hot.show()

print("=== 3. Average per lot ===")
by_lot = (df.groupBy("lot_id")
            .agg(F.count("*").alias("pumps"),
                 F.round(F.avg("battery_temp_c"), 1).alias("avg_temp_c"),
                 F.round(F.avg("dose_accuracy_pct"), 1).alias("avg_dose_accuracy"))
            .orderBy(F.desc("avg_temp_c")))
by_lot.show()

print("=== 4. Same answer with Spark SQL ===")
df.createOrReplaceTempView("readings")
spark.sql("""
    SELECT lot_id, COUNT(*) AS pumps, ROUND(AVG(battery_temp_c), 1) AS avg_temp_c
    FROM readings
    GROUP BY lot_id
    ORDER BY avg_temp_c DESC
""").show()

print(f"Spark version: {spark.version}")
spark.stop()