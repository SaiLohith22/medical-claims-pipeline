"""
Step 2b: Telemetry simulator - what every insulin pump sends.

Every pump sends one reading per interval. Messy on purpose:
  Scenario 2 - LATE:      ~2% of readings are stuck offline 10-25 min, then upload
  Scenario 3 - DUPLICATE: ~1% of readings are sent twice (network retry)
  Scenario 4 - DEFECT:    pumps in LOT-1005 slowly overheat and under-dose
  Bonus      - GLITCH:    rare one-off temperature spike on a healthy pump
                          (a good pipeline must NOT call that a defect)
  Scenario 5 - PHI:       each reading carries the patient's name (must be hashed later)

Run it:  python simulator/telemetry.py --minutes 10 --interval 30
"""
import argparse
import csv
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEFECTIVE_LOT = "LOT-1005"
LATE_RATE = 0.02
DUPLICATE_RATE = 0.01
GLITCH_RATE = 0.0003


def load_reference():
    with open("data/reference/devices.csv") as f:
        devices = list(csv.DictReader(f))
    with open("data/reference/policies.csv") as f:
        names = {p["device_id"]: p["member_name"] for p in csv.DictReader(f)}
    for d in devices:
        d["patient_name"] = names[d["device_id"]]
    return devices


class TelemetrySimulator:
    def __init__(self, devices, start_time, interval_s=30, seed=7):
        self.rng = random.Random(seed)
        self.devices = devices
        self.t = start_time
        self.start = start_time
        self.interval = timedelta(seconds=interval_s)
        self.delayed = []   # (release_time, event) for offline pumps
        # Each defective pump starts failing at a random minute in the first 4 minutes
        self.fail_start = {
            d["device_id"]: start_time + timedelta(minutes=self.rng.uniform(0, 4))
            for d in devices if d["lot_id"] == DEFECTIVE_LOT
        }
        self.glucose = {d["device_id"]: self.rng.randint(90, 160) for d in devices}

    def _reading(self, d, now):
        rng = self.rng
        dev = d["device_id"]
        temp = rng.gauss(36.5, 0.6)
        requested = round(rng.uniform(0.5, 2.0), 2)
        delivered = round(requested * rng.uniform(0.97, 1.0), 2)
        error = None

        # Scenario 4: defective lot heats up ~1.5 C per minute after it starts failing
        if dev in self.fail_start and now >= self.fail_start[dev]:
            minutes_failing = (now - self.fail_start[dev]).total_seconds() / 60
            temp = min(58.0, temp + 1.5 * minutes_failing)
            if temp > 42:
                delivered = round(requested * rng.uniform(0.45, 0.80), 2)  # under-dosing
            if temp > 45:
                error = "E201_OVERHEAT"

        # Bonus: one-off glitch on any pump (not a real defect)
        elif rng.random() < GLITCH_RATE:
            temp = rng.uniform(46, 50)
            error = "E201_OVERHEAT"

        # glucose drifts; under-dosing pushes it up
        drift = rng.randint(-6, 6) + (8 if delivered < requested * 0.85 else 0)
        self.glucose[dev] = max(60, min(400, self.glucose[dev] + drift))

        event_time = now + timedelta(seconds=rng.uniform(0, 3))
        return {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "device_id": dev,
            "patient_name": d["patient_name"],          # PHI
            "event_time": event_time.isoformat(),
            "sent_time": event_time.isoformat(),        # changes if the pump was offline
            "glucose_mg_dl": self.glucose[dev],
            "battery_temp_c": round(temp, 1),
            "dose_requested_u": requested,
            "dose_delivered_u": delivered,
            "error_code": error,
            "firmware": d["firmware"],
        }

    def tick(self):
        """Produce everything that ARRIVES during one interval."""
        now = self.t
        out = []
        for d in self.devices:
            ev = self._reading(d, now)
            if self.rng.random() < LATE_RATE:                       # Scenario 2
                release = now + timedelta(minutes=self.rng.uniform(10, 25))
                self.delayed.append((release, ev))
                continue
            out.append(ev)
            if self.rng.random() < DUPLICATE_RATE:                  # Scenario 3
                out.append(dict(ev))

        # pumps that came back online upload their stuck readings now
        still_waiting = []
        for release, ev in self.delayed:
            if release <= now:
                ev = dict(ev, sent_time=release.isoformat())
                out.append(ev)
            else:
                still_waiting.append((release, ev))
        self.delayed = still_waiting

        self.rng.shuffle(out)
        self.t += self.interval
        return out

    def flush_delayed(self):
        out = [dict(ev, sent_time=r.isoformat()) for r, ev in self.delayed]
        self.delayed = []
        return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=10)
    ap.add_argument("--interval", type=int, default=30, help="seconds between readings")
    args = ap.parse_args()

    start = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)
    sim = TelemetrySimulator(load_reference(), start, args.interval)
    ticks = args.minutes * 60 // args.interval

    out_dir = Path("data/landing/telemetry")
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "telemetry_sample.jsonl"
    total = 0
    with open(path, "w") as f:
        for _ in range(ticks):
            for ev in sim.tick():
                f.write(json.dumps(ev) + "\n")
                total += 1
        for ev in sim.flush_delayed():
            f.write(json.dumps(ev) + "\n")
            total += 1
    print(f"Wrote {total:,} readings ({args.minutes} simulated minutes) -> {path}")