"""Write records to a Kinesis stream. put_records can fail part of a batch and still return 200,
so every record's result is checked and only the failed ones are retried."""

import json
import time
import uuid

MAX_RECORDS = 500  # per PutRecords call
MAX_BYTES = 5 * 1024 * 1024  # per PutRecords call
MAX_RECORD_BYTES = 1024 * 1024  # per record, partition key included


def make_event(key, kind="order.created", **fields):
    return key, json.dumps({"id": str(uuid.uuid4()), "ts": time.time(), "type": kind, **fields}).encode()


def chunk(records):
    """Split (key, data) pairs into batches that fit the PutRecords limits."""
    batch, size = [], 0
    for key, data in records:
        n = len(data) + len(key.encode())
        if n > MAX_RECORD_BYTES:
            raise ValueError(f"record for key {key!r} is {n} bytes; the limit is {MAX_RECORD_BYTES}")
        if batch and (len(batch) >= MAX_RECORDS or size + n > MAX_BYTES):
            yield batch
            batch, size = [], 0
        batch.append((key, data))
        size += n
    if batch:
        yield batch


def put_batch(client, stream, records, max_attempts=5, sleep=time.sleep, base_delay=0.1):
    """Send all records. Returns {"sent": n, "retries": n}. Raises RuntimeError listing what was not sent."""
    sent = retries = 0
    for batch in chunk(records):
        pending = batch
        for attempt in range(max_attempts):
            resp = client.put_records(
                StreamName=stream,
                Records=[{"Data": d, "PartitionKey": k} for k, d in pending],
            )
            if resp["FailedRecordCount"] == 0:
                sent += len(pending)
                pending = []
                break
            failed = [pending[i] for i, r in enumerate(resp["Records"]) if "ErrorCode" in r]
            sent += len(pending) - len(failed)
            pending = failed
            retries += len(failed)
            sleep(base_delay * (2**attempt))
        if pending:
            codes = sorted({r.get("ErrorCode") for r in resp["Records"] if "ErrorCode" in r})
            raise RuntimeError(f"{len(pending)} records not sent after {max_attempts} attempts ({', '.join(codes)})")
    return {"sent": sent, "retries": retries}
