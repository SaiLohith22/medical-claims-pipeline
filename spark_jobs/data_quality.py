"""
Step 7b: Data quality checks on the REAL lake (like dbt tests in the fraud project).

Unit tests (tests/) prove the LOGIC is right on tiny hand-made data.
These checks prove the DATA is right after every pipeline run.
Exit code 1 if any check fails - so a scheduler could stop the pipeline.

Run: python spark_jobs/data_quality.py
"""
import sys
from pyspark.sql import functions as F
from common import get_spark, LAKE

PHI = ["patient_name", "member_name", "member_ssn", "member_dob"]
DECISIONS = ["APPROVED", "DENIED", "PENDING_REVIEW"]


def main():
    spark = get_spark("data-quality")
    load = lambda p: spark.read.format("delta").load(f"{LAKE}/{p}")
    bronze, silver = load("bronze/telemetry"), load("silver/telemetry")
    policy, lots = load("silver/dim_policy"), load("gold/lot_health")
    claims, reserve = load("gold/claims"), load("gold/loss_reserve")

    def count(df, cond):
        return df.filter(cond).count()

    checks = [
        ("bronze: has data",
         lambda: (bronze.count() > 0, f"{bronze.count():,} rows")),
        ("silver: no more rows than bronze",
         lambda: (silver.count() <= bronze.count(), f"{silver.count():,} <= {bronze.count():,}")),
        ("silver: event_id is unique",
         lambda: (silver.count() == silver.select("event_id").distinct().count(), "no duplicates")),
        ("silver: no PHI columns",
         lambda: (not [c for c in PHI if c in silver.columns], "checked " + ", ".join(PHI))),
        ("silver: every reading has a lot and a policy",
         lambda: (count(silver, "lot_id IS NULL OR policy_id IS NULL") == 0, "0 missing")),
        ("silver: battery temperature in 20-70 C",
         lambda: (count(silver, "battery_temp_c < 20 OR battery_temp_c > 70") == 0, "all in range")),
        ("dim_policy: no PII columns",
         lambda: (not [c for c in PHI if c in policy.columns], "SSN / name / DOB absent")),
        ("dim_policy: member_token is 64-char SHA-256",
         lambda: (count(policy, "length(member_token) <> 64 OR member_token IS NULL") == 0, "all 64 chars")),
        ("lot_health: percentages between 0 and 100",
         lambda: (count(lots, "pct_pumps_overheating < 0 OR pct_pumps_overheating > 100") == 0, "ok")),
        ("claims: claim_id is unique",
         lambda: (claims.count() == claims.select("claim_id").distinct().count(), f"{claims.count():,} claims")),
        ("claims: decision is a known value",
         lambda: (count(claims, ~F.col("decision").isin(DECISIONS)) == 0, " / ".join(DECISIONS))),
        ("claims: 0 <= approved <= billed",
         lambda: (count(claims, "approved_amount < 0 OR approved_amount > billed_amount") == 0, "ok")),
        ("claims: denied / pending claims pay nothing",
         lambda: (count(claims, "decision <> 'APPROVED' AND approved_amount <> 0") == 0, "ok")),
        ("claims: subrogation <= approved",
         lambda: (count(claims, "subrogation_amount > approved_amount") == 0, "ok")),
        ("reserve: total = approved + pending + IBNR",
         lambda: (count(reserve, "abs(total_reserve_usd - approved_usd - pending_expected_usd - ibnr_usd) > 1") == 0,
                  "every lot adds up")),
        ("reserve: IBNR only on DEFECTIVE lots",
         lambda: (count(reserve, "ibnr_usd > 0 AND lot_status <> 'DEFECTIVE'") == 0, "ok")),
    ]

    failed = 0
    print()
    for name, fn in checks:
        ok, detail = fn()
        failed += 0 if ok else 1
        print(f"  {'PASS' if ok else 'FAIL'}  {name:<48} {detail}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
