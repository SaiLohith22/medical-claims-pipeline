"""
Step 6c: GOLD claims - automated adjudication + Delta MERGE.

For every claim in a batch file:
  1. Keep only the newest version of each claim inside the file
  2. ADJUDICATE with Spark SQL rules:
       DENIED          policy not found, or service date outside the policy period (lapsed)
       PENDING_REVIEW  billed over $20,000, or a pump replacement with no known defect
       APPROVED        everything else
     approved_amount = (billed - deductible) x insurer pays %   (simplified: deductible per claim)
  3. Flag DEFECT-RELATED claims (patient's pump is from a DEFECTIVE lot). The insurer can
     recover that money from the manufacturer - this is called SUBROGATION.
  4. MERGE into the gold claims table (merge_claims - unit tested):
       new claim_id                       -> INSERT
       same claim_id, HIGHER version      -> UPDATE (a correction)
       same claim_id, same/lower version  -> ignore (a resend - never double count)

Run: python spark_jobs/gold_claims.py --batch 1
"""
import argparse
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
from common import get_spark, LAKE, BUCKET

OUT = f"{LAKE}/gold/claims"
REVIEW_OVER_USD = 20000

ADJUDICATE_SQL = f"""
WITH enriched AS (
    SELECT c.*,
           p.status AS policy_status, p.policy_start, p.policy_end, p.plan_type,
           p.insurer_pays_pct, p.deductible_usd, p.member_token,
           d.lot_id, COALESCE(l.lot_status, 'UNKNOWN') AS lot_status
    FROM claims_src c
    LEFT JOIN dim_policy p ON c.policy_id = p.policy_id
    LEFT JOIN dim_device d ON c.device_id = d.device_id
    LEFT JOIN lot_health l ON d.lot_id   = l.lot_id
),
decided AS (
    SELECT *,
        CASE
            WHEN policy_status IS NULL                                     THEN 'DENIED'
            WHEN service_date < policy_start OR service_date > policy_end  THEN 'DENIED'
            WHEN billed_amount > {REVIEW_OVER_USD}                         THEN 'PENDING_REVIEW'
            WHEN claim_type = 'DEVICE_REPLACEMENT' AND lot_status <> 'DEFECTIVE'
                                                                           THEN 'PENDING_REVIEW'
            ELSE 'APPROVED'
        END AS decision,
        CASE
            WHEN policy_status IS NULL                                     THEN 'POLICY_NOT_FOUND'
            WHEN service_date < policy_start OR service_date > policy_end  THEN 'POLICY_NOT_ACTIVE'
            WHEN billed_amount > {REVIEW_OVER_USD}                         THEN 'HIGH_DOLLAR_REVIEW'
            WHEN claim_type = 'DEVICE_REPLACEMENT' AND lot_status <> 'DEFECTIVE'
                                                                           THEN 'REPLACEMENT_NO_KNOWN_DEFECT'
            ELSE 'AUTO_APPROVED'
        END AS decision_reason,
        (lot_status = 'DEFECTIVE' AND claim_type IN ('ER_VISIT', 'DEVICE_REPLACEMENT'))
            AS is_defect_related
    FROM enriched
)
SELECT claim_id, claim_version, policy_id, member_token, device_id, lot_id, lot_status,
       claim_type, diagnosis_code, service_date, billed_amount, plan_type,
       decision, decision_reason, is_defect_related,
       CASE WHEN decision = 'APPROVED'
            THEN ROUND(GREATEST(billed_amount - deductible_usd, 0) * insurer_pays_pct, 2)
            ELSE 0 END                                                    AS approved_amount,
       CASE WHEN decision = 'APPROVED' AND is_defect_related
            THEN ROUND(GREATEST(billed_amount - deductible_usd, 0) * insurer_pays_pct, 2)
            ELSE 0 END                                                    AS subrogation_amount,
       submitted_at, current_timestamp() AS adjudicated_at
FROM decided
"""


def merge_claims(spark, adjudicated, path):
    """Upsert adjudicated claims into the gold table. Returns counts.
       new claim_id -> INSERT | higher claim_version -> UPDATE | anything else -> ignored.
    Optimization: rows that would change nothing are filtered out BEFORE the MERGE,
    so a pure resend batch touches no files and creates no new table version."""
    if not DeltaTable.isDeltaTable(spark, path):
        adjudicated.write.format("delta").save(path)
        n = adjudicated.count()
        return {"operation": "CREATE", "inserted": n, "updated": 0, "ignored": 0}

    source_rows = adjudicated.count()
    existing = (DeltaTable.forPath(spark, path).toDF()
                .select("claim_id", F.col("claim_version").alias("_target_version")))
    changes = (adjudicated.join(existing, "claim_id", "left")
               .filter(F.col("_target_version").isNull()
                       | (F.col("claim_version") > F.col("_target_version")))
               .drop("_target_version"))
    to_apply = changes.count()
    if to_apply == 0:
        return {"operation": "SKIPPED", "inserted": 0, "updated": 0, "ignored": source_rows}

    (DeltaTable.forPath(spark, path).alias("t")
     .merge(changes.alias("s"), "t.claim_id = s.claim_id")
     .whenMatchedUpdateAll(condition="s.claim_version > t.claim_version")
     .whenNotMatchedInsertAll()
     .execute())
    om = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["operationMetrics"]
    inserted = int(om.get("numTargetRowsInserted", 0))
    updated = int(om.get("numTargetRowsUpdated", 0))
    return {"operation": "MERGE", "inserted": inserted, "updated": updated,
            "ignored": source_rows - inserted - updated}


def main(batch):
    spark = get_spark("gold-claims")
    src_path = f"s3a://{BUCKET}/raw/claims/claims_batch_{batch:04d}.jsonl"

    raw = (spark.read.json(src_path)
           .withColumn("service_date", F.to_date("service_date"))
           .withColumn("submitted_at", F.to_timestamp("submitted_at"))
           .withColumn("claim_version", F.col("claim_version").cast("int")))

    # 1. newest version per claim inside this file (MERGE needs one source row per key)
    w = Window.partitionBy("claim_id").orderBy(F.desc("claim_version"), F.desc("submitted_at"))
    latest = raw.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    latest.createOrReplaceTempView("claims_src")

    spark.read.format("delta").load(f"{LAKE}/silver/dim_policy").createOrReplaceTempView("dim_policy")
    spark.read.format("delta").load(f"{LAKE}/silver/dim_device").createOrReplaceTempView("dim_device")
    spark.read.format("delta").load(f"{LAKE}/gold/lot_health").createOrReplaceTempView("lot_health")

    # 2 + 3. adjudicate, 4. merge
    adjudicated = spark.sql(ADJUDICATE_SQL)
    r = merge_claims(spark, adjudicated, OUT)
    print(f"{r['operation']}: {r['inserted']} inserted, {r['updated']} updated, "
          f"{r['ignored']} ignored (resends)")
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", type=int, required=True)
    main(ap.parse_args().batch)
