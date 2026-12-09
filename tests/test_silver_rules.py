"""Unit tests for the Silver rules in spark_jobs/transforms.py."""
from datetime import date

from pyspark.sql import Row
from transforms import tokenize_policies, silver_telemetry


def make_policies(spark):
    return spark.createDataFrame([
        Row(policy_id="P1", member_name="Ann Lee", member_ssn="912-34-5678", member_dob="1950-01-01",
            device_id="D1", plan_type="Gold", insurer_pays_pct=0.9, deductible_usd=500,
            policy_start="2026-01-01", policy_end="2026-12-31", status="ACTIVE"),
        Row(policy_id="P2", member_name="Bo Kim", member_ssn="912-34-5678 ", member_dob="1975-06-15",
            device_id="D2", plan_type="Silver", insurer_pays_pct=0.8, deductible_usd=1500,
            policy_start="2026-01-01", policy_end="2026-12-31", status="ACTIVE"),
        Row(policy_id="P3", member_name="Cy Ng", member_ssn="955-55-5555", member_dob="2000-03-03",
            device_id="D3", plan_type="Bronze", insurer_pays_pct=0.6, deductible_usd=3000,
            policy_start="2026-01-01", policy_end="2026-12-31", status="ACTIVE"),
    ])


def test_pii_columns_are_removed(spark):
    out = tokenize_policies(make_policies(spark), key="secret")
    for col in ["member_ssn", "member_name", "member_dob"]:
        assert col not in out.columns


def test_same_ssn_gives_same_token_and_token_is_sha256(spark):
    rows = {r.policy_id: r for r in tokenize_policies(make_policies(spark), "secret").collect()}
    assert rows["P1"].member_token == rows["P2"].member_token      # trailing space is trimmed
    assert rows["P1"].member_token != rows["P3"].member_token
    assert len(rows["P1"].member_token) == 64
    int(rows["P1"].member_token, 16)                                 # valid hex


def test_token_depends_on_secret_key(spark):
    a = tokenize_policies(make_policies(spark), "key-A").filter("policy_id='P1'").first()
    b = tokenize_policies(make_policies(spark), "key-B").filter("policy_id='P1'").first()
    assert a.member_token != b.member_token


def test_age_bands(spark):
    rows = {r.policy_id: r.age_band for r in tokenize_policies(make_policies(spark), "k").collect()}
    assert rows == {"P1": "65_plus", "P2": "40_to_64", "P3": "under_40"}


def make_bronze(spark):
    base = dict(patient_name="Ann Lee", glucose_mg_dl=120, firmware="4.2.1", error_code=None,
                _corrupt_record=None, _source_file="f1", _ingest_date=date(2026, 12, 8))
    t0, t_late = "2026-12-08T14:00:00+00:00", "2026-12-08T14:20:00+00:00"
    rows = [
        dict(base, event_id="E1", device_id="D1", event_time=t0, sent_time=t0,
             battery_temp_c=36.5, dose_requested_u=1.0, dose_delivered_u=0.99),
        dict(base, event_id="E1", device_id="D1", event_time=t0, sent_time=t0,       # duplicate
             battery_temp_c=36.5, dose_requested_u=1.0, dose_delivered_u=0.99),
        dict(base, event_id="E2", device_id="D2", event_time=t0, sent_time=t_late,   # 20 min late
             battery_temp_c=37.0, dose_requested_u=1.0, dose_delivered_u=1.0),
        dict(base, event_id="E3", device_id="D3", event_time=t0, sent_time=t0,       # overheating
             battery_temp_c=51.0, dose_requested_u=2.0, dose_delivered_u=1.0, error_code="E201_OVERHEAT"),
        dict(base, event_id=None, device_id=None, event_time=None, sent_time=None,   # corrupt line
             battery_temp_c=None, dose_requested_u=None, dose_delivered_u=None,
             _corrupt_record='{"broken'),
    ]
    schema = ("event_id string, device_id string, patient_name string, event_time string, "
              "sent_time string, glucose_mg_dl int, battery_temp_c double, dose_requested_u double, "
              "dose_delivered_u double, error_code string, firmware string, _corrupt_record string, "
              "_source_file string, _ingest_date date")
    cols = [c.split()[0] for c in schema.split(", ")]
    return spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], schema)


def make_reference(spark):
    return spark.createDataFrame(
        [("D1", "LOT-1001", "Apex Cells", "POL-1", "tok1"),
         ("D2", "LOT-1001", "Apex Cells", "POL-2", "tok2"),
         ("D3", "LOT-1005", "Northwind Cells", "POL-3", "tok3")],
        "device_id string, lot_id string, battery_supplier string, policy_id string, member_token string")


def silver_rows(spark):
    out = silver_telemetry(make_bronze(spark), make_reference(spark))
    return out, {r.event_id: r for r in out.collect()}


def test_duplicates_and_corrupt_rows_removed(spark):
    out, rows = silver_rows(spark)
    assert out.count() == 3
    assert set(rows) == {"E1", "E2", "E3"}


def test_phi_dropped_from_silver(spark):
    out, _ = silver_rows(spark)
    assert "patient_name" not in out.columns
    assert "member_token" in out.columns


def test_late_upload_kept_and_flagged(spark):
    _, rows = silver_rows(spark)
    assert rows["E2"].upload_delay_min == 20.0
    assert rows["E2"].is_late_upload is True
    assert rows["E1"].is_late_upload is False


def test_overheat_and_dose_accuracy(spark):
    _, rows = silver_rows(spark)
    assert rows["E3"].is_overheat is True
    assert rows["E3"].dose_accuracy_pct == 50.0
    assert rows["E1"].is_overheat is False


def test_stream_static_join_adds_lot(spark):
    _, rows = silver_rows(spark)
    assert rows["E3"].lot_id == "LOT-1005"
    assert rows["E3"].battery_supplier == "Northwind Cells"
    assert all(r.lot_id is not None for r in rows.values())
