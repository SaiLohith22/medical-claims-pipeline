"""
Step 4a: Kinesis -> S3 "lander" (works like AWS Kinesis Data Firehose).

Reads every shard of the Kinesis stream and writes the raw readings to S3 as
JSON-lines files, partitioned by arrival date and hour:

  s3://medpulse-lake/raw/telemetry/dt=2026-12-08/hour=05/shard-000000000000_<first-seq>.jsonl

Safety features (good interview talking points):
  * CHECKPOINTS - the last sequence number read from each shard is saved to
    data/checkpoints/lander.json. Restart the lander and it continues where it
    stopped instead of re-reading everything.
  * ORDER OF OPERATIONS - the file is written to S3 FIRST, the checkpoint is saved
    SECOND. If the lander crashes in between, it re-reads the same records on restart
    (at-least-once delivery) - nothing is ever lost.
  * IDEMPOTENT FILE NAMES - the file name comes from the first sequence number in it,
    so a re-read after a crash overwrites the same file instead of creating a duplicate.

Run:   python ingestion/kinesis_to_s3.py --once           (drain what is there, then stop)
       python ingestion/kinesis_to_s3.py                  (keep running, Ctrl+C to stop)
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "simulator"))
from aws_config import client, STREAM_NAME, BUCKET  # noqa: E402

CHECKPOINT_FILE = Path("data/checkpoints/lander.json")
PREFIX = "raw/telemetry"
FLUSH_EVERY_SECONDS = 30      # write a file at least every 30 s ...
FLUSH_EVERY_RECORDS = 5000    # ... or sooner if 5,000 records are waiting

kinesis = client("kinesis")
s3 = client("s3")


def load_checkpoints():
    if CHECKPOINT_FILE.exists():
        return json.loads(CHECKPOINT_FILE.read_text())
    return {}


def save_checkpoints(cp):
    CHECKPOINT_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = CHECKPOINT_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(cp, indent=2))
    tmp.replace(CHECKPOINT_FILE)          # atomic swap: never a half-written checkpoint


def new_iterator(shard_id, checkpoints):
    if shard_id in checkpoints:            # resume right after the last record we saved
        args = {"ShardIteratorType": "AFTER_SEQUENCE_NUMBER",
                "StartingSequenceNumber": checkpoints[shard_id]}
    else:                                  # first run: start from the oldest record
        args = {"ShardIteratorType": "TRIM_HORIZON"}
    return kinesis.get_shard_iterator(StreamName=STREAM_NAME, ShardId=shard_id,
                                      **args)["ShardIterator"]


def write_file(shard_id, records):
    """One S3 object per shard per flush. Returns the S3 key."""
    now = datetime.now(timezone.utc)
    first_seq = records[0]["SequenceNumber"]
    key = (f"{PREFIX}/dt={now:%Y-%m-%d}/hour={now:%H}/"
           f"{shard_id}_{first_seq}.jsonl")
    body = "\n".join(r["Data"].decode("utf-8") for r in records) + "\n"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"))
    return key


def run(once):
    checkpoints = load_checkpoints()
    shards = [s["ShardId"] for s in kinesis.list_shards(StreamName=STREAM_NAME)["Shards"]]
    iterators = {s: new_iterator(s, checkpoints) for s in shards}
    buffers = {s: [] for s in shards}
    caught_up = {s: False for s in shards}
    last_flush = time.time()
    files = records_total = 0

    print(f"Lander reading {len(shards)} shards of '{STREAM_NAME}' -> s3://{BUCKET}/{PREFIX}/"
          f"  (resuming: {bool(checkpoints)})")
    try:
        while True:
            for s in shards:
                try:
                    resp = kinesis.get_records(ShardIterator=iterators[s], Limit=10000)
                except kinesis.exceptions.ExpiredIteratorException:
                    iterators[s] = new_iterator(s, checkpoints)
                    continue
                buffers[s].extend(resp["Records"])
                iterators[s] = resp["NextShardIterator"]
                caught_up[s] = not resp["Records"] and resp.get("MillisBehindLatest", 0) == 0

            waiting = sum(len(b) for b in buffers.values())
            all_caught_up = all(caught_up.values())
            if waiting and (waiting >= FLUSH_EVERY_RECORDS
                            or time.time() - last_flush >= FLUSH_EVERY_SECONDS
                            or (once and all_caught_up)):
                for s, recs in buffers.items():
                    if not recs:
                        continue
                    key = write_file(s, recs)                      # 1) data to S3 first
                    checkpoints[s] = recs[-1]["SequenceNumber"]
                    save_checkpoints(checkpoints)                  # 2) then the checkpoint
                    files += 1
                    records_total += len(recs)
                    print(f"[{datetime.now():%H:%M:%S}] wrote {len(recs):>6,} records -> {key}")
                    buffers[s] = []
                last_flush = time.time()

            if once and all_caught_up and not any(buffers.values()):
                break
            time.sleep(1)                  # real Kinesis allows 5 reads/sec per shard
    except KeyboardInterrupt:
        print("\nStopped by user (unsaved records will be re-read next time - nothing lost).")

    print(f"\nDone. {records_total:,} records in {files} new files.")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="drain the stream, then stop")
    run(ap.parse_args().once)