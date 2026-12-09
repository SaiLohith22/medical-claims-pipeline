"""
Step 6a: Insurance claims simulator (HealthShield's claim files).

Hospitals send claims to the insurer in batches (in the US these are "837" files).
We create two batches and upload them to S3:

  Batch 1 - first wave of claims after the pumps start failing
  Batch 2 - the messy follow-up:
              * CORRECTIONS: some batch-1 claims re-sent with a new amount (claim_version 2)
              * RESENDS:     some batch-1 claims sent again unchanged (must not double count)
              * NEW:         claims that arrived late

Claim types
  ER_VISIT            - patient went to the ER (high glucose from under-dosing)
  DEVICE_REPLACEMENT  - pump replaced
  OFFICE_VISIT        - routine visit (happens for everyone, unrelated to the defect)

Run:  python simulator/claims.py --batch 1
      python simulator/claims.py --batch 2
"""
import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from aws_config import client, BUCKET

DEFECTIVE_LOT = "LOT-1005"
OUT_DIR = Path("data/landing/claims")
SERVICE_DAY = date(2026, 12, 8)


def load():
    with open("data/reference/devices.csv") as f:
        lot_of = {d["device_id"]: d["lot_id"] for d in csv.DictReader(f)}
    with open("data/reference/policies.csv") as f:
        return [dict(p, lot_id=lot_of[p["device_id"]]) for p in csv.DictReader(f)]


def make_claim(rng, p, n, claim_type):
    if claim_type == "ER_VISIT":
        billed = rng.uniform(2500, 9000)
        if rng.random() < 0.05:                      # rare ICU admission -> very large claim
            billed = rng.uniform(25000, 60000)
        dx = "E11.65"                                # diabetes with hyperglycemia
    elif claim_type == "DEVICE_REPLACEMENT":
        billed, dx = 6500.0, "T85.614A"              # breakdown of insulin pump
    else:
        billed, dx = rng.uniform(150, 400), "Z00.00" # routine exam
    return {
        "claim_id": f"CLM-{n:07d}",
        "claim_version": 1,
        "policy_id": p["policy_id"],
        "device_id": p["device_id"],
        "claim_type": claim_type,
        "diagnosis_code": dx,
        "service_date": str(SERVICE_DAY - timedelta(days=rng.randint(0, 2))),
        "billed_amount": round(billed, 2),
        "submitted_at": datetime.now(timezone.utc).isoformat(),
    }


def batch_1(rng, policies):
    claims, n = [], 1
    for p in policies:
        if p["lot_id"] == DEFECTIVE_LOT:
            if rng.random() < 0.40:
                claims.append(make_claim(rng, p, n, "ER_VISIT")); n += 1
            if rng.random() < 0.30:
                claims.append(make_claim(rng, p, n, "DEVICE_REPLACEMENT")); n += 1
        elif rng.random() < 0.03:
            claims.append(make_claim(rng, p, n, "OFFICE_VISIT")); n += 1
        if rng.random() < 0.004:                     # a few unexplained replacements elsewhere
            claims.append(make_claim(rng, p, n, "DEVICE_REPLACEMENT")); n += 1
    return claims


def batch_2(rng, policies, first):
    out = []
    corrected = rng.sample(first, 30)
    for c in corrected:                              # CORRECTIONS: new version, new amount
        out.append(dict(c, claim_version=2,
                        billed_amount=round(c["billed_amount"] * rng.uniform(0.7, 1.2), 2),
                        submitted_at=datetime.now(timezone.utc).isoformat()))
    unchanged = [c for c in first if c not in corrected]
    out += rng.sample(unchanged, 20)                 # RESENDS: exact copies of version 1
    n = 900000
    for p in policies:                               # NEW late claims from affected patients
        if p["lot_id"] == DEFECTIVE_LOT and rng.random() < 0.15:
            out.append(make_claim(rng, p, n, "ER_VISIT")); n += 1
    return out


def write_and_upload(claims, batch):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUT_DIR / f"claims_batch_{batch:04d}.jsonl"
    path.write_text("\n".join(json.dumps(c) for c in claims) + "\n")
    key = f"raw/claims/claims_batch_{batch:04d}.jsonl"
    client("s3").upload_file(str(path), BUCKET, key)
    return path, key


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", type=int, choices=[1, 2], required=True)
    batch = ap.parse_args().batch
    policies = load()
    first = batch_1(random.Random(101), policies)    # batch 2 needs batch 1 to build corrections
    claims = first if batch == 1 else batch_2(random.Random(202), policies, first)
    path, key = write_and_upload(claims, batch)

    by_type = {}
    for c in claims:
        by_type[c["claim_type"]] = by_type.get(c["claim_type"], 0) + 1
    print(f"Batch {batch}: {len(claims):,} claims -> s3://{BUCKET}/{key}")
    print("  by type:", by_type)
    if batch == 2:
        print("  includes 30 corrections (version 2), 20 unchanged resends, "
              f"{len(claims) - 50} new late claims")