# kinesis-pipeline-demo

A small Kinesis event pipeline in Python, built and tested three ways: GitHub Actions, GitLab CI/CD and Azure DevOps. The producer retries only the records a partial failure dropped. The consumer reads every shard, keeps a checkpoint, and replays a batch if your handler fails (at-least-once).

[![CI](https://github.com/gerardrecinto/kinesis-pipeline-demo/actions/workflows/ci.yml/badge.svg)](https://github.com/gerardrecinto/kinesis-pipeline-demo/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/github/license/gerardrecinto/kinesis-pipeline-demo)](LICENSE)

## Run it

Python 3.10 or newer. No AWS account needed: `moto_server` speaks the Kinesis HTTP API locally.

```bash
git clone https://github.com/gerardrecinto/kinesis-pipeline-demo
cd kinesis-pipeline-demo
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
python -m pytest -q                     # unit tests, in-process
moto_server -p 4566 &                   # a local Kinesis endpoint
export AWS_ENDPOINT_URL=http://localhost:4566 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
kinesisdemo create --shards 2
kinesisdemo produce --count 1000
kinesisdemo consume --checkpoint cp.json   # {"records": 1000, "bad": 0, ...}
kinesisdemo consume --checkpoint cp.json   # {"records": 0, ...}: the checkpoint held
```

Against a real account, drop the three `export`s and use your normal AWS credentials.

## How it behaves

| Case | What happens |
|---|---|
| `PutRecords` returns 200 with `FailedRecordCount > 0` | only the failed records are resent, with exponential backoff; after 5 attempts it raises and names the error codes |
| Batch over 500 records or 5 MiB, or a record over 1 MiB | split into valid batches, or rejected with a clear error |
| Same partition key | stays in order, on one shard |
| Handler raises | checkpoint does not move; the whole batch is delivered again |
| Record is not valid JSON | goes to a dead-letter callback; the shard keeps reading |
| Process restarts | resumes after the last saved sequence number per shard (atomic file write) |

## The same checks in three CI systems

| File | Runs | Status |
|---|---|---|
| `.github/workflows/ci.yml` | ruff, pytest on Python 3.10/3.12/3.13, the HTTP round trip, Azure file validation, GitLab jobs through gitlab-ci-local | runs on every push |
| `.gitlab-ci.yml` | lint, a 3-version test matrix, the HTTP round trip as a merge-request and default-branch job | executed locally with gitlab-ci-local in Docker; not run on a GitLab server |
| `azure-pipelines.yml` | the same stages with `UsePythonVersion`, caching, JUnit and coverage publishing | checked against Microsoft's pipeline schema (`scripts/validate_pipelines.py`); not run on an Azure DevOps organization |

The schema check catches unknown task names and wrong task inputs. It does not catch every typo, and it cannot tell you a service connection or agent pool is set up.

## What is verified and what is not

- Unit tests (8) run against moto in-process; one integration test and the CLI run over HTTP against `moto_server`. Overall coverage is 62%; the CLI wrapper is exercised only by the round trip.
- moto is an emulator. It does not model throttling, resharding or iterator expiry, so the partial-failure path is tested with a fake client that returns `ProvisionedThroughputExceededException`.
- Not run against real AWS Kinesis. Not run with enhanced fan-out, KCL or Lambda event source mappings.
- At-least-once means your handler must be idempotent. This repo does not deduplicate.

MIT licensed.
