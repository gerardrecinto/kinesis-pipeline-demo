import json
import os

import boto3
import pytest
from moto import mock_aws

from kinesisdemo import consumer, producer


@pytest.fixture
def kinesis(monkeypatch):
    if os.environ.get("AWS_ENDPOINT_URL"):  # integration run against LocalStack
        yield boto3.client("kinesis", region_name="us-east-1")
        return
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    with mock_aws():
        yield boto3.client("kinesis", region_name="us-east-1")


@pytest.fixture
def stream(kinesis):
    import uuid

    name = f"orders-{uuid.uuid4().hex[:8]}"
    kinesis.create_stream(StreamName=name, ShardCount=2)
    kinesis.get_waiter("stream_exists").wait(StreamName=name)
    return name


def _events(n, keys=10):
    return [producer.make_event(f"c{i % keys}", seq=i) for i in range(n)]


def test_chunk_respects_count_and_size_limits():
    recs = [("k", b"x" * 10)] * 1203
    assert [len(b) for b in producer.chunk(recs)] == [500, 500, 203]
    big = [("k", b"x" * 900_000)] * 7  # 5 per 5 MiB call at most
    assert max(len(b) for b in producer.chunk(big)) <= 5
    with pytest.raises(ValueError, match="limit"):
        list(producer.chunk([("k", b"x" * (1024 * 1024))]))


class _Flaky:
    """Fails the first N attempts for chosen record indexes, like a throttled shard."""

    def __init__(self, fail_first):
        self.fail_first = fail_first
        self.calls = []

    def put_records(self, StreamName, Records):
        self.calls.append(len(Records))
        out, failed = [], 0
        for i, _ in enumerate(Records):
            if self.fail_first > 0 and i % 2 == 0:
                out.append({"ErrorCode": "ProvisionedThroughputExceededException"})
                failed += 1
            else:
                out.append({"SequenceNumber": "1", "ShardId": "s"})
        self.fail_first -= 1
        return {"FailedRecordCount": failed, "Records": out}


def test_only_failed_records_are_retried_with_backoff():
    c, slept = _Flaky(fail_first=2), []
    res = producer.put_batch(c, "s", _events(10), sleep=slept.append, base_delay=1)
    assert res["sent"] == 10 and res["retries"] == 5 + 3
    assert c.calls == [10, 5, 3]
    assert slept == [1, 2]


def test_gives_up_and_says_what_was_not_sent():
    c = _Flaky(fail_first=99)
    with pytest.raises(RuntimeError, match="not sent after 3 attempts.*ProvisionedThroughput"):
        producer.put_batch(c, "s", _events(4), max_attempts=3, sleep=lambda s: None)


def test_produce_and_consume_everything_across_shards(kinesis, stream, tmp_path):
    producer.put_batch(kinesis, stream, _events(1200))
    got = []
    res = consumer.poll_once(
        kinesis, stream, consumer.Checkpoint(str(tmp_path / "cp.json")), lambda e, k: got.append(e["seq"])
    )
    assert res["records"] == 1200 and sorted(got) == list(range(1200))


def test_same_key_stays_in_order_on_one_shard(kinesis, stream, tmp_path):
    producer.put_batch(kinesis, stream, [producer.make_event("same", seq=i) for i in range(50)])
    got = []
    consumer.poll_once(kinesis, stream, consumer.Checkpoint(str(tmp_path / "cp.json")), lambda e, k: got.append(e["seq"]))
    assert got == list(range(50))


def test_checkpoint_resumes_without_rereading(kinesis, stream, tmp_path):
    cp = str(tmp_path / "cp.json")
    producer.put_batch(kinesis, stream, _events(30))
    assert consumer.poll_once(kinesis, stream, consumer.Checkpoint(cp), lambda e, k: None)["records"] == 30
    assert consumer.poll_once(kinesis, stream, consumer.Checkpoint(cp), lambda e, k: None)["records"] == 0
    producer.put_batch(kinesis, stream, _events(7))
    assert consumer.poll_once(kinesis, stream, consumer.Checkpoint(cp), lambda e, k: None)["records"] == 7


def test_handler_failure_does_not_move_the_checkpoint(kinesis, stream, tmp_path):
    cp = str(tmp_path / "cp.json")
    producer.put_batch(kinesis, stream, _events(20, keys=1))

    def boom(e, k):
        if e["seq"] == 5:
            raise RuntimeError("downstream down")

    with pytest.raises(RuntimeError):
        consumer.poll_once(kinesis, stream, consumer.Checkpoint(cp), boom)
    replay = []
    consumer.poll_once(kinesis, stream, consumer.Checkpoint(cp), lambda e, k: replay.append(e["seq"]))
    assert replay == list(range(20))  # whole batch again: at least once


def test_bad_json_goes_to_dead_letter_and_does_not_stop_the_shard(kinesis, stream, tmp_path):
    kinesis.put_records(
        StreamName=stream,
        Records=[
            {"Data": b"not json", "PartitionKey": "k"},
            {"Data": json.dumps({"id": "1", "type": "t", "seq": 1}).encode(), "PartitionKey": "k"},
        ],
    )
    dead, good = [], []
    res = consumer.poll_once(
        kinesis,
        stream,
        consumer.Checkpoint(str(tmp_path / "cp.json")),
        lambda e, k: good.append(e),
        dead_letter=lambda raw, k: dead.append(raw),
    )
    assert res["bad"] == 1 and dead == [b"not json"] and len(good) == 1


@pytest.mark.integration
def test_localstack_roundtrip(kinesis, stream, tmp_path):
    producer.put_batch(kinesis, stream, _events(100))
    res = consumer.poll_once(kinesis, stream, consumer.Checkpoint(str(tmp_path / "cp.json")), lambda e, k: None)
    assert res["records"] == 100
