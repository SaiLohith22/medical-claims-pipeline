"""Tests for the data simulators: are the messy scenarios really in the data?"""
import random
from collections import Counter
from datetime import date, datetime, timedelta, timezone

import reference_data as ref
from telemetry import TelemetrySimulator, DEFECTIVE_LOT


def build_reference():
    rng = random.Random(ref.SEED)
    lots = ref.make_lots(rng)
    devices = ref.make_devices(rng, lots)
    policies = ref.make_policies(rng, devices)
    return lots, devices, policies


def test_reference_data_shape():
    lots, devices, policies = build_reference()
    assert len(lots) == 8
    assert len(devices) == 2000 and len(policies) == 2000
    bad = [l for l in lots if l["lot_id"] == DEFECTIVE_LOT][0]
    assert bad["battery_supplier"] == "Northwind Cells"


def test_fake_ssns_can_never_be_real():
    _, _, policies = build_reference()
    assert all(p["member_ssn"].startswith("9") for p in policies)


def test_lapsed_policies_end_before_year_end():
    _, _, policies = build_reference()
    lapsed = [p for p in policies if p["status"] == "LAPSED"]
    assert lapsed, "scenario 7 needs some lapsed policies"
    assert all(date.fromisoformat(p["policy_end"]) < date(2026, 12, 31) for p in lapsed)


def run_simulation(minutes=15, interval=30):
    _, devices, policies = build_reference()
    names = {p["device_id"]: p["member_name"] for p in policies}
    for d in devices:
        d["patient_name"] = names[d["device_id"]]
    start = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)
    sim = TelemetrySimulator(devices, start, interval, seed=7)
    events = []
    for _ in range(minutes * 60 // interval):
        events += sim.tick()
    events += sim.flush_delayed()
    lot_of = {d["device_id"]: d["lot_id"] for d in devices}
    return events, lot_of


def test_duplicates_are_generated():
    events, _ = run_simulation()
    counts = Counter(e["event_id"] for e in events)
    assert sum(1 for c in counts.values() if c > 1) > 0


def test_late_uploads_are_10_to_25_minutes_late():
    # readings happen up to 3 s after the tick, so allow a few seconds of slack
    events, _ = run_simulation()
    delays = [(datetime.fromisoformat(e["sent_time"]) - datetime.fromisoformat(e["event_time"]))
              for e in events if e["sent_time"] != e["event_time"]]
    assert delays, "scenario 2 needs late readings"
    assert all(timedelta(minutes=9, seconds=55) <= d <= timedelta(minutes=25) for d in delays)


def test_only_the_defective_lot_overheats_widely():
    events, lot_of = run_simulation()
    hot_pumps = Counter()
    for e in events:
        if e["battery_temp_c"] > 45:
            hot_pumps[lot_of[e["device_id"]]] += 1
    worst_lot, _ = hot_pumps.most_common(1)[0]
    assert worst_lot == DEFECTIVE_LOT
    others = sum(n for lot, n in hot_pumps.items() if lot != DEFECTIVE_LOT)
    assert hot_pumps[DEFECTIVE_LOT] > 20 * max(others, 1)
