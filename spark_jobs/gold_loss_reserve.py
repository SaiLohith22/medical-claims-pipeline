"""
Step 6d: GOLD loss reserve - how much money should HealthShield set aside?

An insurer must hold money today for claims it will have to pay later. Three parts:

  1. APPROVED (case reserve)   claims already approved but not yet paid
  2. PENDING REVIEW            claims a human is still reviewing, weighted by how
                               often reviewers approve (assumption: 70%)
  3. IBNR                      "Incurred But Not Reported": patients with a defective
                               pump who have NOT filed a claim yet - but will.
                               Frequency x severity method:
                                 members not yet claimed
                               x claim rate seen so far in that lot
                               x average approved cost per claimant

  TOTAL RESERVE = approved + pending (expected) + IBNR

  Defect-related money can be recovered from the manufacturer (subrogation).
  Assumption: 80% is actually recovered (legal costs, settlements).
  NET EXPOSURE = total reserve - expected recovery

Every run is a new Delta version, so finance can compare today's reserve with any
earlier day using time travel.

Run: python spark_jobs/gold_loss_reserve.py
"""
from pyspark.sql import functions as F
from common import get_spark, LAKE

OUT = f"{LAKE}/gold/loss_reserve"
REVIEW_APPROVAL_RATE = 0.70
RECOVERY_RATE = 0.80

RESERVE_SQL = f"""
WITH members AS (
    SELECT d.lot_id,
           SUM(CASE WHEN p.status = 'ACTIVE' THEN 1 ELSE 0 END) AS active_members
    FROM dim_policy p JOIN dim_device d ON p.device_id = d.device_id
    GROUP BY d.lot_id
),
claims AS (
    SELECT c.*, p.insurer_pays_pct, p.deductible_usd
    FROM gold_claims c JOIN dim_policy p ON c.policy_id = p.policy_id
),
per_lot AS (
    SELECT lot_id,
           COUNT(*)                                                         AS claims,
           SUM(approved_amount)                                             AS approved_usd,
           SUM(CASE WHEN decision = 'PENDING_REVIEW'
                    THEN GREATEST(billed_amount - deductible_usd, 0) * insurer_pays_pct
                    ELSE 0 END)                                             AS pending_potential_usd,
           SUM(CASE WHEN decision = 'PENDING_REVIEW' AND is_defect_related
                    THEN GREATEST(billed_amount - deductible_usd, 0) * insurer_pays_pct
                    ELSE 0 END)                                             AS pending_defect_potential_usd,
           COUNT(DISTINCT CASE WHEN is_defect_related AND decision <> 'DENIED'
                               THEN member_token END)                       AS defect_claimants,
           SUM(CASE WHEN is_defect_related THEN approved_amount ELSE 0 END) AS defect_approved_usd
    FROM claims
    GROUP BY lot_id
),
calc AS (
    SELECT h.lot_id, h.lot_status, h.battery_supplier,
           m.active_members,
           COALESCE(c.claims, 0)                                AS claims,
           COALESCE(c.defect_claimants, 0)                      AS defect_claimants,
           COALESCE(c.approved_usd, 0)                          AS approved_usd,
           COALESCE(c.pending_potential_usd, 0) * {REVIEW_APPROVAL_RATE}
                                                                AS pending_expected_usd,
           COALESCE(c.pending_defect_potential_usd, 0) * {REVIEW_APPROVAL_RATE}
                                                                AS pending_defect_expected_usd,
           COALESCE(c.defect_approved_usd, 0)                   AS defect_approved_usd,
           CASE WHEN h.lot_status = 'DEFECTIVE' AND c.defect_claimants > 0 THEN
                    (m.active_members - c.defect_claimants)                 -- not yet claimed
                  * (c.defect_claimants / m.active_members)                 -- claim rate so far
                  * (c.defect_approved_usd / c.defect_claimants)            -- cost per claimant
                ELSE 0 END                                      AS ibnr_usd
    FROM lot_health h
    JOIN members m      ON h.lot_id = m.lot_id
    LEFT JOIN per_lot c ON h.lot_id = c.lot_id
)
SELECT lot_id, lot_status, battery_supplier, active_members, claims, defect_claimants,
       ROUND(100.0 * defect_claimants / active_members, 1)                AS claim_rate_pct,
       ROUND(approved_usd, 0)                                             AS approved_usd,
       ROUND(pending_expected_usd, 0)                                     AS pending_expected_usd,
       ROUND(ibnr_usd, 0)                                                 AS ibnr_usd,
       ROUND(approved_usd + pending_expected_usd + ibnr_usd, 0)           AS total_reserve_usd,
       ROUND((defect_approved_usd + pending_defect_expected_usd + ibnr_usd)
             * {RECOVERY_RATE}, 0)                                        AS expected_recovery_usd,
       ROUND(approved_usd + pending_expected_usd + ibnr_usd
             - (defect_approved_usd + pending_defect_expected_usd + ibnr_usd) * {RECOVERY_RATE}, 0)
                                                                          AS net_exposure_usd,
       {REVIEW_APPROVAL_RATE} AS assumed_review_approval_rate,
       {RECOVERY_RATE}        AS assumed_recovery_rate,
       current_timestamp()    AS as_of
FROM calc
ORDER BY total_reserve_usd DESC
"""


def main():
    spark = get_spark("gold-loss-reserve")
    for name, path in [("gold_claims", "gold/claims"), ("lot_health", "gold/lot_health"),
                       ("dim_policy", "silver/dim_policy"), ("dim_device", "silver/dim_device")]:
        spark.read.format("delta").load(f"{LAKE}/{path}").createOrReplaceTempView(name)

    reserve = spark.sql(RESERVE_SQL)
    reserve.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(OUT)

    reserve.select("lot_id", "lot_status", "active_members", "defect_claimants", "claim_rate_pct",
                   "approved_usd", "pending_expected_usd", "ibnr_usd", "total_reserve_usd").show()

    t = reserve.agg(*[F.sum(c).alias(c) for c in
                      ["approved_usd", "pending_expected_usd", "ibnr_usd", "total_reserve_usd",
                       "expected_recovery_usd", "net_exposure_usd"]]).first()
    print("================ HealthShield loss reserve ================")
    print(f"  Approved claims (case reserve)        ${t['approved_usd']:>12,.0f}")
    print(f"  Pending review (x {REVIEW_APPROVAL_RATE:.0%} approval)       ${t['pending_expected_usd']:>12,.0f}")
    print(f"  IBNR (not yet reported)               ${t['ibnr_usd']:>12,.0f}")
    print(f"  ---------------------------------------------------------")
    print(f"  TOTAL RESERVE                         ${t['total_reserve_usd']:>12,.0f}")
    print(f"  Expected recovery from manufacturer   ${t['expected_recovery_usd']:>12,.0f}"
          f"   ({RECOVERY_RATE:.0%} of defect-related)")
    print(f"  NET EXPOSURE                          ${t['net_exposure_usd']:>12,.0f}")
    print(f"\nWrote {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()