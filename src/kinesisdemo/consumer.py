"""Read a Kinesis stream shard by shard with a file checkpoint. Delivery is at least once: the checkpoint
moves only after the handler has accepted a whole batch, so a crash replays that batch."""

import json
import os


class Checkpoint:
    def __init__(self, path):
        self.path = path
        self.seq = {}
        if os.path.exists(path):
            with open(path) as fh:
                self.seq = json.load(fh)

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(self.seq, fh, sort_keys=True)
        os.replace(tmp, self.path)  # atomic, so a crash never leaves half a file


def shard_ids(client, stream):
    ids, token = [], None
    while True:
        kw = {"NextToken": token} if token else {"StreamName": stream}
        resp = client.list_shards(**kw)
        ids += [s["ShardId"] for s in resp["Shards"]]
        token = resp.get("NextToken")
        if not token:
            return sorted(ids)


def poll_once(client, stream, checkpoint, handler, dead_letter=None, batch_limit=1000, max_batches=100):
    """Drain what is on the stream now. handler(event_dict, partition_key) is called per record.
    Records that are not valid JSON go to dead_letter(raw_bytes, partition_key) instead of stopping the shard.
    Returns {"records": n, "bad": n, "lag_ms": worst MillisBehindLatest seen on the last read of each shard}."""
    total = bad = 0
    lag = 0
    for shard in shard_ids(client, stream):
        last = checkpoint.seq.get(shard)
        kw = {"StreamName": stream, "ShardId": shard}
        if last:
            kw.update(ShardIteratorType="AFTER_SEQUENCE_NUMBER", StartingSequenceNumber=last)
        else:
            kw["ShardIteratorType"] = "TRIM_HORIZON"
        it = client.get_shard_iterator(**kw)["ShardIterator"]
        for _ in range(max_batches):
            resp = client.get_records(ShardIterator=it, Limit=batch_limit)
            records = resp["Records"]
            if not records:
                lag = max(lag, resp.get("MillisBehindLatest", 0))
                break
            for rec in records:
                try:
                    event = json.loads(rec["Data"])
                except (ValueError, UnicodeDecodeError):
                    bad += 1
                    if dead_letter:
                        dead_letter(rec["Data"], rec["PartitionKey"])
                    continue
                handler(event, rec["PartitionKey"])
                total += 1
            checkpoint.seq[shard] = records[-1]["SequenceNumber"]
            checkpoint.save()
            it = resp.get("NextShardIterator")
            if not it:
                break
    return {"records": total, "bad": bad, "lag_ms": lag}
