"""Step 4a check: list what the lander wrote to S3."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "simulator"))
from aws_config import client, BUCKET  # noqa: E402

s3 = client("s3")
files, total_bytes, lines = 0, 0, 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="raw/telemetry/"):
    for obj in page.get("Contents", []):
        files += 1
        total_bytes += obj["Size"]
        body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
        lines += body.count(b"\n")
        if files <= 3:
            print(f"  {obj['Key']}  ({obj['Size'] / 1024:,.0f} KB)")
print(f"\nS3 raw zone: {files} files, {lines:,} readings, {total_bytes / 1024 / 1024:,.1f} MB")