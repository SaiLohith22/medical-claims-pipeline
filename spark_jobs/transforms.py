"""
Pure transformation logic, kept separate from reading and writing.

Why a separate file? The jobs (silver_reference.py, silver_telemetry.py) handle the
"plumbing" - S3 paths, Delta, streaming triggers. The business rules live here as plain
functions that take a DataFrame and return a DataFrame. That makes them easy to unit
test with tiny hand-made DataFrames (see tests/).
"""
from pyspark.sql import DataFrame, functions as F

WATERMARK = "30 minutes"      # pumps can be offline up to ~25 min; we wait a bit longer
OVERHEAT_C = 45.0
LATE_UPLOAD_MIN = 5
PII_COLUMNS = ["member_ssn", "member_name", "member_dob"]


def tokenize_policies(policies: DataFrame, key: str) -> DataFrame:
    """HIPAA 'minimum necessary': SSN -> keyed SHA-256 token, DOB -> age band, name dropped."""
    age = F.floor(F.months_between(F.current_date(), F.to_date("member_dob")) / 12)
    return (policies
            .withColumn("member_token",
                        F.sha2(F.concat(F.lit(key), F.trim(F.col("member_ssn"))), 256))
            .withColumn("age_band",
                        F.when(age < 40, "under_40")
                         .when(age < 65, "40_to_64")
                         .otherwise("65_plus"))
            .withColumn("policy_start", F.to_date("policy_start"))
            .withColumn("policy_end", F.to_date("policy_end"))
            .drop(*PII_COLUMNS))


def silver_telemetry(bronze: DataFrame, reference: DataFrame,
                     watermark: str = WATERMARK) -> DataFrame:
    """Bronze readings -> clean, de-duplicated, joined, PHI-free Silver readings.
    Works on a streaming DataFrame (the real job) and on a batch DataFrame (the tests)."""
    clean = (bronze
             .filter(F.col("_corrupt_record").isNull())
             .withColumn("event_time", F.to_timestamp("event_time"))
             .withColumn("sent_time", F.to_timestamp("sent_time"))
             .filter(F.col("event_time").isNotNull() & F.col("device_id").isNotNull()))

    if clean.isStreaming:      # live job: remember event_ids only within the watermark
        deduped = (clean
                   .withWatermark("event_time", watermark)
                   .dropDuplicatesWithinWatermark(["event_id"]))
    else:                      # batch (tests, backfills): plain de-duplication
        deduped = clean.dropDuplicates(["event_id"])

    return (deduped
            .join(F.broadcast(reference), "device_id", "left")
            .drop("patient_name", "_corrupt_record", "_source_file", "_ingest_date", "firmware")
            .withColumn("upload_delay_min",
                        F.round((F.col("sent_time").cast("double")
                                 - F.col("event_time").cast("double")) / 60, 1))
            .withColumn("is_late_upload", F.col("upload_delay_min") > LATE_UPLOAD_MIN)
            .withColumn("dose_accuracy_pct",
                        F.round(100 * F.col("dose_delivered_u") / F.col("dose_requested_u"), 1))
            .withColumn("is_overheat", F.col("battery_temp_c") > OVERHEAT_C)
            .withColumn("event_date", F.to_date("event_time"))
            .withColumn("_silver_at", F.current_timestamp()))
