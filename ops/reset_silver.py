"""
Delete the Silver telemetry table and its checkpoint so Silver can be rebuilt from Bronze.
This is exactly why we keep Bronze: any downstream layer can be thrown away and replayed.

Run: python ops/reset_silver.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "simulator"))
from aws_config import client, BUCKET  # noqa: E402

s3 = client("s3")
for prefix in ["lake/silver/telemetry/", "checkpoints/silver_telemetry/"]:
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})
            deleted += len(keys)
    print(f"deleted {deleted:>4} objects under s3://{BUCKET}/{prefix}")
print("Silver telemetry reset. Re-run silver_telemetry.py to rebuild it from Bronze.")