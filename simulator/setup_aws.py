"""
Step 3a: Create the AWS resources the pipeline needs.
  - Kinesis stream "pump-telemetry" with 2 shards  (the live conveyor belt)
  - S3 bucket "medpulse-lake"                      (the data lake storage)
Safe to run more than once.
"""
import time
from botocore.exceptions import ClientError
from aws_config import client, STREAM_NAME, BUCKET, REGION

kinesis = client("kinesis")
s3 = client("s3")

# --- Kinesis stream ---
try:
    kinesis.create_stream(StreamName=STREAM_NAME, ShardCount=2)
    print(f"Creating Kinesis stream '{STREAM_NAME}' (2 shards)...")
except ClientError as e:
    if e.response["Error"]["Code"] == "ResourceInUseException":
        print(f"Kinesis stream '{STREAM_NAME}' already exists")
    else:
        raise

for _ in range(30):                      # wait until the stream is ready
    status = kinesis.describe_stream_summary(StreamName=STREAM_NAME)[
        "StreamDescriptionSummary"]["StreamStatus"]
    if status == "ACTIVE":
        break
    time.sleep(1)
print(f"  stream status: {status}")

# --- S3 bucket ---
try:
    if REGION == "us-east-1":
        s3.create_bucket(Bucket=BUCKET)
    else:
        s3.create_bucket(Bucket=BUCKET,
                         CreateBucketConfiguration={"LocationConstraint": REGION})
    print(f"Created S3 bucket '{BUCKET}'")
except ClientError as e:
    if e.response["Error"]["Code"] in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
        print(f"S3 bucket '{BUCKET}' already exists")
    else:
        raise

print("\nKinesis streams:", kinesis.list_streams()["StreamNames"])
print("S3 buckets:     ", [b["Name"] for b in s3.list_buckets()["Buckets"]])