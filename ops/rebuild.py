"""
Rebuild the whole lake after LocalStack restarts.
Run: python ops/rebuild.py
"""
import subprocess
import sys
import time
from pathlib import Path

STEPS = [
    ["python", "simulator/setup_aws.py"],
    ["python", "simulator/producer.py", "--backfill", "--minutes", "15", "--interval", "60"],
    ["python", "ingestion/kinesis_to_s3.py", "--once"],
    ["python", "spark_jobs/bronze_telemetry.py"],
    ["python", "spark_jobs/silver_reference.py"],
    ["python", "spark_jobs/silver_telemetry.py"],
]

old = Path("data/checkpoints/lander.json")
if old.exists():
    old.unlink()
    print("Removed old lander checkpoint\n")

for i, cmd in enumerate(STEPS, start=1):
    print(f"\n===== [{i}/{len(STEPS)}] {' '.join(cmd)} =====", flush=True)
    t0 = time.time()
    if subprocess.run(cmd).returncode != 0:
        print(f"\nSTOPPED: step {i} failed.")
        sys.exit(1)
    print(f"----- step {i} done in {time.time() - t0:,.0f}s", flush=True)

print("\nRebuild complete.")