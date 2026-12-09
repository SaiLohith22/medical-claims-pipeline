"""Step 6 check: what does the business see?"""
from pyspark.sql import functions as F
from common import get_spark, LAKE

spark = get_spark("check-gold")
claims = spark.read.format("delta").load(f"{LAKE}/gold/claims")

print("\n=== Claims by decision ===")
(claims.groupBy("decision", "decision_reason")
       .agg(F.count("*").alias("claims"),
            F.round(F.sum("billed_amount"), 0).alias("billed_usd"),
            F.round(F.sum("approved_amount"), 0).alias("approved_usd"))
       .orderBy("decision", F.desc("claims")).show(truncate=False))

print("=== Defect-related vs other claims ===")
(claims.groupBy("is_defect_related")
       .agg(F.count("*").alias("claims"),
            F.round(F.sum("approved_amount"), 0).alias("approved_usd"),
            F.round(F.sum("subrogation_amount"), 0).alias("recoverable_from_manufacturer_usd"))
       .show())

print("=== Claim versions (corrections applied by MERGE) ===")
claims.groupBy("claim_version").count().orderBy("claim_version").show()
print(f"Total claims: {claims.count():,}   unique claim_ids: "
      f"{claims.select('claim_id').distinct().count():,}")

print("\n=== Gold claims table history ===")
(spark.sql(f"DESCRIBE HISTORY delta.`{LAKE}/gold/claims`")
      .select("version", "operation",
              F.col("operationMetrics.numTargetRowsInserted").alias("inserted"),
              F.col("operationMetrics.numTargetRowsUpdated").alias("updated"),
              F.col("operationMetrics.numOutputRows").alias("rows_written"))
      .orderBy("version").show())
spark.stop()