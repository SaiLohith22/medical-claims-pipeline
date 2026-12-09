"""
Shared AWS settings. boto3 reads AWS_ENDPOINT_URL from the environment:
  - set to http://localstack:4566  -> talks to the fake AWS in Docker (free)
  - not set                        -> talks to real AWS (same code!)
"""
import os
import boto3

REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
STREAM_NAME = os.getenv("TELEMETRY_STREAM", "pump-telemetry")
BUCKET = os.getenv("LAKE_BUCKET", "medpulse-lake")


def client(service):
    return boto3.client(service, region_name=REGION)