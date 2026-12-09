"""
Step 3b: Live producer - 2,000 pumps sending readings into Kinesis in REAL time.

Every --interval seconds, each pump sends one reading.
Late, duplicate, defect and glitch scenarios all come from telemetry.py.

Run:  python simulator/producer.py --minutes 3 --interval 10       (live, real time)
      python simulator/producer.py --backfill --minutes 15 --interval 30
            (BACKFILL: replay the last 15 minutes as fast as possible - like a
             device fleet catching up after an outage. Great for testing.)
Stop early with Ctrl+C.
"""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone

from aws_config import client, STREAM_NAME
from telemetry import TelemetrySimulator, load_reference

BATCH_SIZE = 500          # Kinesis limit: max 500 records per PutRecords call


def send(kinesis, events):
    """Send events in batches of 500. Retry any records Kinesis rejected."""
    sent = 0
    for i in range(0, len(events), BATCH_SIZE):
        batch = [{"Data": json.dumps(ev).encode("utf-8"),
                  "PartitionKey": ev["device_id"]}      # same pump -> same shard -> in order
                 for ev in events[i:i + BATCH_SIZE]]
        for attempt in range(5):
            resp = kinesis.put_records(StreamName=STREAM_NAME, Records=batch)
            if resp["FailedRecordCount"] == 0:
                break
            # keep only the records that failed (e.g., shard was busy) and try again
            batch = [rec for rec, res in zip(batch, resp["Records"]) if "ErrorCode" in res]
            time.sleep(0.5 * (attempt + 1))
        sent += len(events[i:i + BATCH_SIZE])
    return sent


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=3)
    ap.add_argument("--interval", type=int, default=10, help="seconds between readings")
    ap.add_argument("--backfill", action="store_true",
                    help="replay the last N minutes with no waiting")
    args = ap.parse_args()

    kinesis = client("kinesis")
    now = datetime.now(timezone.utc)
    start = now - timedelta(minutes=args.minutes) if args.backfill else now
    # new random seed every run -> every run gets brand-new event_ids
    # (the file simulator in Step 2 keeps seed=7 so its output is repeatable)
    sim = TelemetrySimulator(load_reference(), start, args.interval, seed=time.time_ns())
    ticks = int(args.minutes * 60 // args.interval)

    mode = "BACKFILL (no waiting)" if args.backfill else "LIVE"
    print(f"{mode}: 2,000 pumps -> Kinesis '{STREAM_NAME}', one reading every "
          f"{args.interval}s of event time, {args.minutes} min ({ticks} batches). Ctrl+C to stop.\n")
    total = 0
    try:
        for n in range(1, ticks + 1):
            started = time.time()
            events = sim.tick()
            total += send(kinesis, events)
            late = sum(e["sent_time"] != e["event_time"] for e in events)
            hot = sum(e["error_code"] == "E201_OVERHEAT" for e in events)
            print(f"[{datetime.now():%H:%M:%S}] batch {n:>3}/{ticks}: sent {len(events):,} "
                  f"(late uploads: {late}, overheat: {hot})  total: {total:,}")
            if not args.backfill:
                time.sleep(max(0, args.interval - (time.time() - started)))
        if args.backfill:                          # pumps still offline upload at the end
            leftover = sim.flush_delayed()
            total += send(kinesis, leftover)
            print(f"Uploaded {len(leftover):,} readings from pumps that were still offline")
    except KeyboardInterrupt:
        print("\nStopped by user.")
    print(f"\nDone. Sent {total:,} readings to Kinesis.")