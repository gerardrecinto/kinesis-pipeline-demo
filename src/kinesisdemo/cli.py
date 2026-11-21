import argparse
import json
import os
import sys
import time

import boto3

from . import consumer, producer


def client():
    # AWS_ENDPOINT_URL (LocalStack, for example) is honored by boto3 itself.
    return boto3.client("kinesis", region_name=os.environ.get("AWS_REGION", "us-east-1"))


def cmd_create(a):
    c = client()
    c.create_stream(StreamName=a.stream, ShardCount=a.shards)
    c.get_waiter("stream_exists").wait(StreamName=a.stream)
    print(f"stream {a.stream} ready with {a.shards} shard(s)")


def cmd_produce(a):
    recs = [producer.make_event(f"customer-{i % a.keys}", seq=i) for i in range(a.count)]
    res = producer.put_batch(client(), a.stream, recs)
    print(json.dumps(res))


def cmd_consume(a):
    seen = {"n": 0}

    def handle(event, key):
        seen["n"] += 1
        if a.print:
            print(key, event["type"], event.get("seq"))

    t = time.time()
    res = consumer.poll_once(client(), a.stream, consumer.Checkpoint(a.checkpoint), handle)
    res["seconds"] = round(time.time() - t, 2)
    print(json.dumps(res))


def main(argv=None):
    p = argparse.ArgumentParser(prog="kinesisdemo", description="Kinesis producer and checkpointed consumer")
    p.add_argument("--stream", default="orders")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("create", help="create the stream")
    s.add_argument("--shards", type=int, default=2)
    s.set_defaults(fn=cmd_create)
    s = sub.add_parser("produce", help="write sample events")
    s.add_argument("--count", type=int, default=1000)
    s.add_argument("--keys", type=int, default=20, help="distinct partition keys")
    s.set_defaults(fn=cmd_produce)
    s = sub.add_parser("consume", help="read new records and move the checkpoint")
    s.add_argument("--checkpoint", default="checkpoint.json")
    s.add_argument("--print", action="store_true")
    s.set_defaults(fn=cmd_consume)
    a = p.parse_args(argv)
    try:
        a.fn(a)
    except Exception as exc:  # boto errors are long; show one line and a hint
        print(f"error: {exc}", file=sys.stderr)
        if "endpoint" in str(exc).lower() or "credentials" in str(exc).lower():
            print("hint: no AWS account? run: moto_server -p 4566", file=sys.stderr)
            print(
                "then set AWS_ENDPOINT_URL=http://localhost:4566, AWS_ACCESS_KEY_ID=test, AWS_SECRET_ACCESS_KEY=test",
                file=sys.stderr,
            )
        return 1
    return 0
