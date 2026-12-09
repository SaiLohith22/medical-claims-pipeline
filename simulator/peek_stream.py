"""
Step 3c: Look inside the Kinesis stream to prove the readings arrived.
Reads every shard from the beginning and counts what is there.
"""
import json
from collections import Counter
from aws_config import client, STREAM_NAME

kinesis = client("kinesis")
shards = kinesis.list_shards(StreamName=STREAM_NAME)["Shards"]

total = 0
per_shard = Counter()
sample = None
for shard in shards:
    it = kinesis.get_shard_iterator(StreamName=STREAM_NAME, ShardId=shard["ShardId"],
                                    ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    while it:
        resp = kinesis.get_records(ShardIterator=it, Limit=10000)
        recs = resp["Records"]
        per_shard[shard["ShardId"]] += len(recs)
        total += len(recs)
        if recs and sample is None:
            sample = json.loads(recs[0]["Data"])
        if not recs and resp.get("MillisBehindLatest", 0) == 0:
            break                       # caught up to the newest record
        it = resp.get("NextShardIterator")

print(f"Stream '{STREAM_NAME}' has {len(shards)} shards")
for shard_id, n in per_shard.items():
    print(f"  {shard_id}: {n:,} records")
print(f"Total records in stream: {total:,}\n")
print("One sample record:")
print(json.dumps(sample, indent=2))