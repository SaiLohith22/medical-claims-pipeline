"""
Step 2a: Reference (static) data for the three companies.

Creates 3 CSV files in data/reference/:
  lots.csv      - factory batches of insulin pumps    (MedPulse Devices factory)
  devices.csv   - every pump and which lot it came from
  policies.csv  - insurance policy for the patient wearing each pump (HealthShield)

All people, SSNs and companies are FAKE. SSNs start with 9xx on purpose:
real SSNs never start with 9, so this data can never match a real person.
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 42                 # same seed = same data every run (repeatable)
NUM_LOTS = 8
PUMPS_PER_LOT = 250       # 8 x 250 = 2,000 pumps
DEFECTIVE_LOT = "LOT-1005"

OUT = Path("data/reference")

FIRST = ["James", "Maria", "Robert", "Linda", "Michael", "Patricia", "David", "Jennifer",
         "William", "Elizabeth", "Priya", "Arjun", "Wei", "Mei", "Carlos", "Sofia",
         "Ahmed", "Fatima", "Daniel", "Grace", "Kevin", "Aisha", "Thomas", "Nora"]
LAST = ["Smith", "Johnson", "Garcia", "Brown", "Patel", "Nguyen", "Kim", "Lopez",
        "Wilson", "Anderson", "Reddy", "Chen", "Martinez", "Davis", "Khan", "Clark",
        "Lewis", "Walker", "Young", "Hall", "Allen", "Wright", "Scott", "Rao"]

# plan -> (insurer pays %, yearly deductible $)
PLANS = {"Gold": (0.90, 500), "Silver": (0.80, 1500), "Bronze": (0.60, 3000)}


def make_lots(rng):
    suppliers = ["Apex Cells", "Brightline Power", "Northwind Cells"]
    lots = []
    for i in range(NUM_LOTS):
        lot_id = f"LOT-{1001 + i}"
        lots.append({
            "lot_id": lot_id,
            "factory_line": f"LINE-{rng.choice(['A', 'B', 'C'])}",
            # The defective lot used the bad battery shipment
            "battery_supplier": "Northwind Cells" if lot_id == DEFECTIVE_LOT
                                else rng.choice(suppliers[:2]),
            "build_date": str(date(2026, 3, 1) + timedelta(days=14 * i)),
            "units_built": PUMPS_PER_LOT,
            "unit_cost_usd": 6500,
        })
    return lots


def make_devices(rng, lots):
    devices = []
    n = 1
    for lot in lots:
        build = date.fromisoformat(lot["build_date"])
        for _ in range(PUMPS_PER_LOT):
            devices.append({
                "device_id": f"PUMP-{n:05d}",
                "lot_id": lot["lot_id"],
                "firmware": rng.choice(["4.2.0", "4.2.1"]),
                "ship_date": str(build + timedelta(days=rng.randint(7, 30))),
            })
            n += 1
    return devices


def make_policies(rng, devices):
    policies = []
    for i, d in enumerate(devices, start=1):
        plan = rng.choices(list(PLANS), weights=[3, 5, 2])[0]
        pays_pct, deductible = PLANS[plan]
        start = date(2026, 1, 1)
        lapsed = rng.random() < 0.05          # Scenario 7: ~5% of policies lapsed
        end = date(2026, rng.randint(6, 10), 28) if lapsed else date(2026, 12, 31)
        policies.append({
            "policy_id": f"POL-{700000 + i}",
            "member_name": f"{rng.choice(FIRST)} {rng.choice(LAST)}",          # PII
            "member_ssn": f"9{rng.randint(0, 99):02d}-{rng.randint(10, 99)}-{rng.randint(1000, 9999)}",  # PII
            "member_dob": str(date(1950, 1, 1) + timedelta(days=rng.randint(0, 20000))),  # PII
            "device_id": d["device_id"],
            "plan_type": plan,
            "insurer_pays_pct": pays_pct,
            "deductible_usd": deductible,
            "policy_start": str(start),
            "policy_end": str(end),
            "status": "LAPSED" if lapsed else "ACTIVE",
        })
    return policies


def write_csv(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print(f"  wrote {len(rows):>5,} rows -> {path}")


if __name__ == "__main__":
    rng = random.Random(SEED)
    lots = make_lots(rng)
    devices = make_devices(rng, lots)
    policies = make_policies(rng, devices)
    print("Creating reference data...")
    write_csv(lots, OUT / "lots.csv")
    write_csv(devices, OUT / "devices.csv")
    write_csv(policies, OUT / "policies.csv")
    lapsed = sum(p["status"] == "LAPSED" for p in policies)
    print(f"Done. Defective lot: {DEFECTIVE_LOT} | lapsed policies: {lapsed}")