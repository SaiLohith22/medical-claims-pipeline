"""Unit tests for the Gold business rules: claims adjudication, MERGE, loss reserve."""
from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from gold_claims import ADJUDICATE_SQL, merge_claims
from gold_loss_reserve import RESERVE_SQL, REVIEW_APPROVAL_RATE


@pytest.fixture()
def reference_views(spark):
    spark.createDataFrame(
        [("P-ACTIVE", "D-BAD", "ACTIVE", date(2026, 1, 1), date(2026, 12, 31), "Gold", 0.9, 500, "tokA"),
         ("P-LAPSED", "D-BAD2", "LAPSED", date(2026, 1, 1), date(2026, 8, 28), "Gold", 0.9, 500, "tokB"),
         ("P-OK", "D-OK", "ACTIVE", date(2026, 1, 1), date(2026, 12, 31), "Silver", 0.8, 1500, "tokC")],
        "policy_id string, device_id string, status string, policy_start date, policy_end date, "
        "plan_type string, insurer_pays_pct double, deductible_usd int, member_token string"
    ).createOrReplaceTempView("dim_policy")
    spark.createDataFrame([("D-BAD", "LOT-BAD"), ("D-BAD2", "LOT-BAD"), ("D-OK", "LOT-OK")],
                          "device_id string, lot_id string").createOrReplaceTempView("dim_device")
    spark.createDataFrame([("LOT-BAD", "DEFECTIVE", "Northwind Cells"), ("LOT-OK", "OK", "Apex Cells")],
                          "lot_id string, lot_status string, battery_supplier string"
                          ).createOrReplaceTempView("lot_health")


def adjudicate(spark, claims):
    rows = [(cid, 1, pol, dev, ctype, "E11.65", date(2026, 12, 8), billed, datetime(2026, 12, 8, 12))
            for cid, pol, dev, ctype, billed in claims]
    spark.createDataFrame(rows, "claim_id string, claim_version int, policy_id string, device_id string, "
                                "claim_type string, diagnosis_code string, service_date date, "
                                "billed_amount double, submitted_at timestamp"
                          ).createOrReplaceTempView("claims_src")
    return {r.claim_id: r for r in spark.sql(ADJUDICATE_SQL).collect()}


def test_adjudication_rules(spark, reference_views):
    r = adjudicate(spark, [
        ("C-APPROVE", "P-ACTIVE", "D-BAD", "ER_VISIT", 5000.0),
        ("C-LAPSED", "P-LAPSED", "D-BAD2", "ER_VISIT", 5000.0),
        ("C-BIG", "P-ACTIVE", "D-BAD", "ER_VISIT", 30000.0),
        ("C-REPLACE-OK-LOT", "P-OK", "D-OK", "DEVICE_REPLACEMENT", 6500.0),
        ("C-NO-POLICY", "P-MISSING", "D-OK", "ER_VISIT", 5000.0),
        ("C-SMALL", "P-OK", "D-OK", "OFFICE_VISIT", 200.0),
    ])
    assert (r["C-APPROVE"].decision, r["C-APPROVE"].decision_reason) == ("APPROVED", "AUTO_APPROVED")
    assert r["C-LAPSED"].decision_reason == "POLICY_NOT_ACTIVE"
    assert r["C-BIG"].decision_reason == "HIGH_DOLLAR_REVIEW"
    assert r["C-REPLACE-OK-LOT"].decision_reason == "REPLACEMENT_NO_KNOWN_DEFECT"
    assert r["C-NO-POLICY"].decision_reason == "POLICY_NOT_FOUND"
    assert r["C-SMALL"].decision == "APPROVED"


def test_payout_math_and_subrogation(spark, reference_views):
    r = adjudicate(spark, [("C1", "P-ACTIVE", "D-BAD", "ER_VISIT", 5000.0),
                           ("C2", "P-OK", "D-OK", "OFFICE_VISIT", 200.0),
                           ("C3", "P-LAPSED", "D-BAD2", "ER_VISIT", 5000.0)])
    assert r["C1"].approved_amount == pytest.approx((5000 - 500) * 0.9)   # 4,050
    assert r["C1"].is_defect_related and r["C1"].subrogation_amount == r["C1"].approved_amount
    assert r["C2"].approved_amount == 0            # under the deductible
    assert r["C2"].is_defect_related is False
    assert r["C3"].approved_amount == 0            # denied claims pay nothing


def test_merge_is_idempotent(spark, delta_available, tmp_path):
    if not delta_available:
        pytest.skip("Delta Lake jars not available in this environment")
    path = str(tmp_path / "claims")
    schema = "claim_id string, claim_version int, amount double"
    first = spark.createDataFrame([("A", 1, 100.0), ("B", 1, 200.0)], schema)
    assert merge_claims(spark, first, path)["operation"] == "CREATE"

    batch2 = spark.createDataFrame([("A", 2, 150.0),      # correction
                                    ("B", 1, 200.0),      # resend
                                    ("C", 1, 300.0)],     # new
                                   schema)
    r = merge_claims(spark, batch2, path)
    assert (r["inserted"], r["updated"], r["ignored"]) == (1, 1, 1)

    again = merge_claims(spark, batch2, path)              # same batch again
    assert (again["inserted"], again["updated"], again["ignored"]) == (0, 0, 3)

    final = {row.claim_id: row for row in spark.read.format("delta").load(path).collect()}
    assert set(final) == {"A", "B", "C"}
    assert final["A"].claim_version == 2 and final["A"].amount == 150.0


def test_loss_reserve_ibnr_formula(spark):
    # one defective lot: 10 active members, 4 have claimed $1,000 each, 1 claim pending review
    members = [(f"P{i}", f"D{i}", "ACTIVE", 0.9, 500) for i in range(10)]
    spark.createDataFrame(members, "policy_id string, device_id string, status string, "
                                   "insurer_pays_pct double, deductible_usd int"
                          ).createOrReplaceTempView("dim_policy")
    spark.createDataFrame([(f"D{i}", "LOT-BAD") for i in range(10)],
                          "device_id string, lot_id string").createOrReplaceTempView("dim_device")
    spark.createDataFrame([("LOT-BAD", "DEFECTIVE", "Northwind Cells")],
                          "lot_id string, lot_status string, battery_supplier string"
                          ).createOrReplaceTempView("lot_health")
    claims = [(f"P{i}", f"tok{i}", "LOT-BAD", "APPROVED", 1000.0, 1555.56, True) for i in range(4)]
    claims.append(("P4", "tok4", "LOT-BAD", "PENDING_REVIEW", 0.0, 1611.11, True))  # (1611.11-500)*0.9 = 1000
    spark.createDataFrame(claims, "policy_id string, member_token string, lot_id string, decision string, "
                                  "approved_amount double, billed_amount double, is_defect_related boolean"
                          ).createOrReplaceTempView("gold_claims")

    row = spark.sql(RESERVE_SQL).first()
    assert row.defect_claimants == 5                       # pending claimant counts as a claimant
    assert row.approved_usd == 4000
    assert row.pending_expected_usd == pytest.approx(1000 * REVIEW_APPROVAL_RATE, abs=1)
    # IBNR = (10 - 5) not yet claimed x 5/10 claim rate x (4000 / 5) per claimant = 2,000
    assert row.ibnr_usd == pytest.approx(2000, abs=1)
    assert row.total_reserve_usd == pytest.approx(4000 + 700 + 2000, abs=1)
