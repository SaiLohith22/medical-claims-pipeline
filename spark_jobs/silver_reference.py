"""
Step 5a: SILVER reference tables (batch job).

Loads the factory and insurer reference files into Delta "dimension" tables:
  dim_lot, dim_device, dim_policy (PII tokenized - see transforms.tokenize_policies)

Run: python spark_jobs/silver_reference.py
"""
import os
from pyspark.sql import functions as F
from common import get_spark, LAKE
from transforms import tokenize_policies

REF_DIR = os.path.abspath("data/reference")
SILVER = f"{LAKE}/silver"


def pii_key():
    key = os.getenv("PII_HASH_KEY")
    if not key:
        print("WARNING: PII_HASH_KEY not set - using a development key. Never do this in production.")
        key = "dev-only-not-secret"
    return key


def main():
    spark = get_spark("silver-reference")
    read = lambda name: spark.read.csv(f"file://{REF_DIR}/{name}.csv",
                                       header=True, inferSchema=True)

    lots = read("lots").withColumn("build_date", F.to_date("build_date"))
    devices = (read("devices")
               .withColumn("ship_date", F.to_date("ship_date"))
               .withColumn("firmware", F.col("firmware").cast("string")))
    policies = tokenize_policies(read("policies"), pii_key())

    for name, df in [("dim_lot", lots), ("dim_device", devices), ("dim_policy", policies)]:
        (df.write.format("delta").mode("overwrite")
           .option("overwriteSchema", "true")
           .save(f"{SILVER}/{name}"))
        print(f"  wrote {df.count():>5,} rows -> {SILVER}/{name}")

    print("\nPolicy columns in Silver (no name, SSN or birth date):")
    print("  " + ", ".join(policies.columns))
    spark.stop()


if __name__ == "__main__":
    main()
