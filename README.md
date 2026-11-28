# Scalable LLM Evaluation and Observability Service

A distributed evaluation service built with **Python 3.12, FastAPI, PostgreSQL,
Redis Streams, and Docker Compose**. Submit a job through Swagger UI, let an
independent worker evaluate it, and retrieve the persisted result.

**Team:** Vishva Bhupathi and Abhinaya Allu.

[Five-minute demo guide](docs/demo-guide.md) · [Recorded scaling evidence](docs/benchmark-results.md)

**Verified locally:** 1,087 tests passed, including 216 PostgreSQL/Redis integration
tests; zero failures or skips. Ruff, formatting, dependency, whitespace, isolated
imports/CLI help, and migration-hash checks passed.

The working runtime currently evaluates relevance with a deterministic Jaccard
baseline. It demonstrates durable asynchronous processing and failure recovery;
it does **not** claim to measure semantic relevance, factual correctness, or
faithfulness. The optional Sentence Transformers evaluator exists internally,
but semantic execution is disabled in the worker runtime.

## Architecture

```mermaid
flowchart LR
    Client[Swagger UI / HTTP client] --> API[FastAPI]
    API --> PG[(PostgreSQL jobs + outbox + results)]
    PG --> Dispatcher[Outbox dispatcher]
    Dispatcher --> Redis[(Redis Stream / consumer group)]
    Redis --> Worker[Worker parent: claims + heartbeats]
    Worker --> Child[Spawned Jaccard scoring child]
    Child --> Worker
    Worker --> PG
    PG --> API
    Maintenance[Lease recovery + outbox reconciliation] --> PG
    Maintenance --> Redis
```

PostgreSQL is authoritative. Job creation and outbox insertion commit together.
The dispatcher publishes identifier-only messages outside database transactions
and records the actual Redis message ID. A worker must claim the job in PostgreSQL
before executing it, then commit the result before acknowledging Redis. Delivery
is **at least once**: duplicates are expected and fenced by job state, versions,
claim tokens, leases, and delivery generations.

Four application services share one image: `api`, `dispatcher`, `worker`, and
`maintenance`. Compose manages their lifecycle. Maintenance independently schedules
expired-lease recovery and missing-notification reconciliation. Pending Redis
message recovery runs within each worker.

## Quick start: isolated local demo

Requirements: Docker Desktop with Compose supporting `env_file.format: raw`,
Python 3.12 for the setup/test scripts, and the existing project virtual environment.
The current demo uses the **existing** localhost-only PostgreSQL service on 55432
and isolated test Redis on 56380. It never enables development processing.

1. Confirm the approved infrastructure is running and `llm_eval_test` is at
   `0003_outbox_reconciliation`. No startup command applies migrations.
2. Configure the existing private files `.env.test` and `.redis.test.conf`
   (owner-only permissions `0600`, Git-ignored). `.env.test` uses
   `LLM_EVAL_DATABASE_URL` targeting `127.0.0.1:55432/llm_eval_test`.
   Redis credentials use `requirepass` in `.redis.test.conf`. See the
   [setup and migration notes](docs/engineering-notes.md) for the existing
   infrastructure and credential workflow.
3. Ensure the dedicated test database is empty and no integration suite or other
   worker is using it. Demo processing and integration tests must run separately.
4. Explicitly initialize the reusable empty test stream/group and private settings:

   ```sh
   .venv/bin/python scripts/prepare_demo.py --initialize-test-fixture
   docker compose -f compose.demo.yaml config --quiet
   docker compose -f compose.demo.yaml up --build -d api dispatcher worker maintenance
   docker compose -f compose.demo.yaml ps
   ```

Open **[Swagger UI](http://127.0.0.1:18000/docs)**. The API is exposed only on
`127.0.0.1:18000`; the worker services expose no ports.

The preparation script checks the exact test database identity/revision, requires
empty tables, validates Redis identity/authentication, and refuses conflicting
stream/group data. It writes `.env.demo` with `0600` permissions, containing only
explicitly authorized test targets. Do not print, commit, or share that file.
It designates `llm-eval:test:runtime:compose-demo` and
`runtime-test-compose-demo` as reusable demo fixtures; no dummy jobs are inserted.
It does not connect to development resources.

On Docker Desktop, `host.docker.internal` reaches the existing host-published
ports. Runtime `network_context=docker_host` permits that exact hostname while
retaining database-name, port, revision, Redis run-ID, namespace, and authorization
checks. Host execution still defaults to `127.0.0.1`. Linux Docker installations
may need different networking and are not yet verified.

### Swagger demonstration

Use **POST /evaluations → Try it out** with:

```json
{
  "prompt": "alpha beta",
  "response": "beta gamma",
  "metrics": ["relevance"],
  "evaluator": "jaccard"
}
```

Optionally set `Idempotency-Key` to a unique value such as `my-live-demo-1`.
The API returns **202**, a persisted job ID, current status, and submission time.
Copy that ID into **GET /evaluations/{job_id}/status**, then
**GET /evaluations/{job_id}**. Pending results return 202; completed results return
200 with `relevance_score: 0.3333333333333333`. No manual dispatch/worker call is
needed. A terminal failed job returns 200 with `status: "failed"` and a sanitized
error, without invented scores or measurements.

Matching idempotent submissions return the same job and its actual current state;
conflicting reuse returns 409. Keys are globally scoped until authentication and
tenant ownership exist. Invalid requests return sanitized 422 errors, unknown
UUIDs return 404, and temporary infrastructure unavailability returns safe errors.

For a repeatable HTTP demonstration including concurrent matching submissions:

```sh
.venv/bin/python scripts/demo_smoke.py
```

The script checks docs/OpenAPI, automatic completion, the expected score,
idempotent terminal replay, and conflicting-key behavior. It writes a manifest
of its test-owned job IDs under Git-ignored `data/demo-results/`.

### Shutdown and safety

```sh
# Stop only application services; PostgreSQL/Redis and their volumes are untouched.
docker compose -f compose.demo.yaml down
```

No `down --volumes`, prune, reset, or automatic database cleanup is needed. Job
records survive application restarts. The worker stops claiming work on SIGTERM,
allows a bounded drain, then terminates/kills and reaps its child if necessary.
`init: true` reaps processes; container PID-namespace teardown provides an extra
boundary when a parent dies abruptly. This is process isolation, not an evaluator
sandbox. Compose allows 35 seconds before forced container shutdown.

All application services run as a non-root user with a read-only root filesystem,
private temporary IPC storage, dropped capabilities, bounded logs and resource
limits, and `on-failure:3` restart policies. Health checks verify API liveness or
runtime resource connectivity/identity. They do not prove processing progress;
Docker marks unhealthy containers but does not automatically restart them solely
because a health check fails. Infrastructure outages use the existing bounded
backoff. Startup validation fails closed on incorrect identities.

**Development activation requires separate explicit approval.** Do not change
`.env.demo` to `llm_eval_dev`. A future approved activation must inspect historical
queued jobs, explicitly decide which to schedule, prepare the development stream
and group, pin its Redis run ID, and use matching development authorization.
Configuration presence alone is not processing authorization.

## Baseline and measurements

Tokenization extracts ASCII alphanumeric tokens, lowercases them, and uses sets
(repeated words count once). The score is
`|prompt_tokens ∩ response_tokens| / |prompt_tokens ∪ response_tokens|`.
An empty union returns zero. This lexical baseline ignores meaning, negation,
word order, and non-ASCII language structure. It is a useful deterministic fixture
for distributed-system tests, not a validated LLM-quality metric.

`processing_latency_ms` measures evaluator computation only. It excludes queue
waiting, scoring-process startup, and HTTP transport. Optional faithfulness,
token usage, and estimated cost stay null when unavailable.

### Reproducible scaling experiment

Use only isolated resources with no other test session. Start with one worker:

```sh
docker compose -f compose.demo.yaml up -d --no-build --scale worker=1 worker
.venv/bin/python scripts/load_demo.py --label one-worker --jobs 60 --clients 12
# Check Docker resource headroom before scaling.
docker compose -f compose.demo.yaml up -d --no-build --scale worker=3 worker
.venv/bin/python scripts/load_demo.py --label three-workers --jobs 60 --clients 12
# Return to the default demo size afterward.
docker compose -f compose.demo.yaml up -d --no-build --scale worker=1 worker
```

The script uses synthetic public inputs, unique idempotency keys, 12 concurrent
HTTP clients, and 100ms result polling. Throughput is completed jobs divided by
whole-run wall time; latency runs from the start of POST to observing terminal
GET. It includes queueing and polling overhead. Local manifests retain individual
job IDs and observed latencies. These are small local experiments, not production
capacity estimates or evaluation-quality benchmarks.

Measured on Apple Silicon / Docker Desktop (60 jobs, 12 clients per run):

| Workers | Completed | Failed/timed out | Jobs/s | Median latency | p95 latency |
|---|---:|---:|---:|---:|---:|
| 1 | 60/60 | 0 | 0.883 | 12.86 s | 14.51 s |
| 3 | 60/60 | 0 | 2.134 | 5.31 s | 7.05 s |

The three-worker run achieved **2.42× throughput** in this experiment. A single
worker's sampled usage was 48.73% CPU and 98.92 MiB memory; three workers sampled
50.55–61.60% CPU and 75.72–100.10 MiB each (Docker CPU: 100% is one core).
These are individual samples, not peak or average resource measurements. Each
job spawns a fresh scoring child, so process startup dominates this tiny Jaccard
workload. No claim of linear scaling or semantic evaluation quality follows.

## Development and tests

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/python -m pip check
git diff --check
```

Without explicit integration settings, live tests skip. To run them, stop demo
application services, ensure their **test-owned** records are removed through a
reviewed cleanup process, and use the dedicated empty `llm_eval_test` database
and isolated Redis 56380. Never reset a development database to satisfy tests.
After `docker compose -f compose.demo.yaml down`, the synthetic runs can be
removed safely using their generated manifests:

```sh
.venv/bin/python scripts/cleanup_demo.py --remove-test-owned-records
```

Cleanup refuses active demo containers, unowned/nonterminal records, unknown
Redis messages/groups, or an incorrect Redis identity. It only removes
manifest-owned test jobs (and cascading rows) plus the designated demo stream;
it does not delete volumes or development records. Manually submitted Swagger
jobs are deliberately not cleaned automatically: retain their IDs and handle
any cleanup explicitly. Restarting after cleanup requires the explicit
`prepare_demo.py --initialize-test-fixture` step again.

Run the complete isolated suite without printing credentials (after the cleanup
above, with no other test session active):

```sh
.venv/bin/python - <<'PYTEST'
import os
import subprocess
import sys
from pathlib import Path
from dotenv import dotenv_values

env = os.environ.copy()
env.pop("LLM_EVAL_DATABASE_URL", None)
env["LLM_EVAL_INTEGRATION_DATABASE_URL"] = dotenv_values(
    ".env.test", interpolate=False
)["LLM_EVAL_DATABASE_URL"]
lines = Path(".redis.test.conf").read_text().splitlines()
env["LLM_EVAL_REDIS_INTEGRATION_PASSWORD"] = next(
    line.split()[1] for line in lines if line.startswith("requirepass ")
)
for name in ("DISPATCHER", "WORKER", "HEARTBEAT", "RECOVERY", "PENDING", "CRASH",
             "RECONCILIATION", "STREAM_RECONCILIATION", "RUNTIME_LOOPS",
             "SUPERVISED_WORKER"):
    env[f"LLM_EVAL_RUN_{name}_INTEGRATION"] = "1"
raise SystemExit(subprocess.call([sys.executable, "-m", "pytest", "-q"], env=env))
PYTEST
```

Detailed opt-in flags and fixture rules are in the
[engineering notes](docs/engineering-notes.md). The image deliberately reuses the
existing hashed development lock for reproducibility and does not install the
optional semantic stack. A smaller production-only image is deferred.

## Reliability and current limitations

- Maximum three execution attempts; notification redelivery alone does not
  increment attempts or generations. Exhausted jobs fail without a result row.
- Heartbeats renew leases during scoring; PostgreSQL-clock-derived deadlines and
  ownership checks reject stale or late results. Inference holds no database locks.
- Recovery and reconciliation are bounded; Redis messages contain identifiers only.
- No authentication, tenant isolation, TLS ingress, production deployment, semantic
  worker execution, Prometheus/Grafana dashboards, or CI pipeline yet.
- The demo shares a PostgreSQL *instance* with development but uses a separate
  database and dedicated Redis service/namespace. It is not a production security
  boundary. Do not run integration tests concurrently with the demo.
- A Redis restart changes its run ID and requires explicit identity revalidation
  and regeneration of authorized settings after stopping the app services.
- Stream retention/compaction and large-scale operational tuning remain future work.

[Implementation history and detailed configuration](docs/engineering-notes.md)
contains the existing stage-by-stage design and verification notes.
