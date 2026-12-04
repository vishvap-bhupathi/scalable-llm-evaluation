# Scalable LLM Evaluation and Observability Service

A distributed evaluation service built with **Python 3.12, FastAPI, PostgreSQL,
Redis Streams, and Docker Compose**. Submit a job through Eval Studio or Swagger
UI, let an independent worker evaluate it, and retrieve the persisted result.

**Course:** CSCI 5253 — final project.

**Team members:** Vishva Pavani Bhupathi and Abhinaya Allu.

[Recorded scaling evidence](docs/benchmark-results.md)

**Recorded backend verification:** 1,087 tests passed, including 216 PostgreSQL/Redis
integration tests; zero failures or skips. The frontend revision passes 887
database-independent tests and real isolated browser-to-worker checks. The live
integration suite is not run concurrently with the active demo. Historical
benchmark results below are not live metrics.

The working runtime currently evaluates relevance with a deterministic Jaccard
baseline. It demonstrates durable asynchronous processing and failure recovery;
it does **not** claim to measure semantic relevance, factual correctness, or
faithfulness. The optional Sentence Transformers evaluator exists internally,
but semantic execution is disabled in the worker runtime.

## Eval Studio frontend

Open **<http://127.0.0.1:18000/>** for the local user interface. Swagger remains
available at `/docs`. The interface uses bundled HTML/CSS/vanilla JavaScript and
inline SVG charts; no CDN, external font, or chart service is needed.

Navigation includes Overview, New Evaluation, Evaluation History, System Insights,
and About the Project. Submissions use the existing asynchronous job API; results
are polled and displayed only after the backend reports their persisted state.

- Reports label the saved numerical score and percentage as **vocabulary overlap**,
  show original texts with shared vocabulary highlighted, and include collapsed
  calculation and advanced-detail sections with JSON copy/export.
- The read-only `/studio/evaluations/{job_id}/report` adapter retrieves saved input
  texts and explains them using the exact shared Python tokenizer used by Jaccard.
  It does not run inference, create jobs, or compute a replacement result. Python
  Unicode case-folding, ASCII extraction, original text segments, and set counts
  are computed server-side; the browser does not maintain a second tokenizer.
- History saves up to 50 job IDs in browser-local storage. Prompt/response texts
  and scores are fetched from the backend, not persisted in local storage. It is
  not a system-wide job listing. Browser storage being unavailable is handled
  with session-only history.
- `/health` supplies API liveness only. Redis, worker health, queue depth, and
  system-wide statistics are not invented. Benchmark charts are explicitly
  historical, with the recorded methodology and limitations.
- Private team-photo copies live in Git-ignored `data/studio-team/vishva.webp`
  and `data/studio-team/abhinaya.webp`. The API alone mounts that directory
  read-only. These optimized images have no EXIF metadata and are excluded from
  the build context and package. Missing images show initials. Do not add the
  supplied photos or verification screenshots to Git without explicit approval.

To deploy the frontend on the **already configured, authorized isolated demo**:

```sh
docker compose -f compose.demo.yaml build api
docker compose -f compose.demo.yaml up -d --no-deps --no-build api
```

This updates only the API container. The existing dispatcher, worker, maintenance,
PostgreSQL, and Redis containers stay running. For a fresh installation, follow
all setup steps below first. No schema migration is introduced by Eval Studio.

The report adapter exposes original submitted text to anyone who knows the job
ID; the service still has no authentication. Keep it localhost-only and use
non-sensitive demo inputs. Result rendering escapes user content, and the UI
serves a self-only content security policy.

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

Four application services share one image; Compose manages their lifecycle:

| Component | Responsibility |
|---|---|
| FastAPI (`api`) | Validate submissions, commit durable jobs, serve status/results and Swagger UI. |
| PostgreSQL 17 | Store jobs, results, execution attempts, and transactional outbox events. |
| Redis Streams | Deliver identifier-only notifications through a consumer group. |
| Dispatcher (`dispatcher`) | Publish due outbox events and record confirmed Redis message IDs. |
| Jaccard worker (`worker`) | Claim jobs, supervise scoring children and heartbeats, persist results, acknowledge messages, and recover pending deliveries. |
| Maintenance (`maintenance`) | Independently schedule expired-lease recovery and missing-notification reconciliation. |

## Requirements and dependencies

- Git, Python **3.12**, and Docker Desktop with Docker Compose supporting
  `env_file.format: raw` (the working demo was verified with Compose 5.6.1).
- Available localhost ports: **55432** (PostgreSQL), **56380** (isolated Redis),
  and **18000** (FastAPI). Do not reuse occupied ports or unrelated containers.
- The supplied application limits total 1 GiB RAM for one replica of each service;
  PostgreSQL and test Redis add limits of 512 MiB and 256 MiB. Leave additional
  Docker/host headroom; these caps are not measured minimum system requirements.
- Runtime packages: FastAPI, Pydantic, Uvicorn, SQLAlchemy, Alembic, psycopg 3,
  pydantic-settings, and redis-py. Pytest, HTTPX, and Ruff support verification.
- `pyproject.toml` defines dependencies; `requirements-dev.lock` pins versions and
  hashes used by both the local environment and application image. The separate
  semantic lock is optional: this deployment needs no model weights or paid APIs.

Docker Desktop / Apple Silicon is verified. Linux host networking is not yet
validated; the supplied runtime deliberately allowlists `host.docker.internal`.

## Fresh installation and deployment

These commands are for a **new checkout with fresh project resources**. They are
documentation, not an automatic installer. If project credential files, containers,
databases, or volumes already exist, preserve them and use the existing-runtime
section below. Never replace credentials for an initialized PostgreSQL volume.
No startup command resets data or applies migrations automatically.

### 1. Clone and install locked Python tools

```sh
git clone https://github.com/vishvap-bhupathi/scalable-llm-evaluation.git
cd scalable-llm-evaluation
git switch main
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
```

### 2. Generate local credentials without displaying them

Run from the repository root. This refuses to overwrite any of the four files,
uses generated passwords rather than examples, and creates files with mode 0600.
All four files are Git-ignored. `.redis.dev.conf` satisfies the development
Compose secret declaration; the command below starts only PostgreSQL from that
project and does not enable development Redis processing.

```sh
.venv/bin/python - <<'SETUP'
import os
import secrets
from pathlib import Path

names = (".env.postgres", ".env.test", ".redis.dev.conf", ".redis.test.conf")
if any(Path(name).exists() or Path(name).is_symlink() for name in names):
    raise SystemExit("Existing private configuration found; refusing overwrite.")
password = secrets.token_hex(32)
url = (
    f"postgresql+psycopg://llm_eval_local:{password}"
    "@127.0.0.1:55432/llm_eval_test"
)
contents = {
    ".env.postgres": (
        "POSTGRES_USER=llm_eval_local\n"
        f"POSTGRES_PASSWORD={password}\nPOSTGRES_DB=llm_eval_dev\n"
    ),
    ".env.test": f"LLM_EVAL_DATABASE_URL={url}\n",
    ".redis.dev.conf": "requirepass " + secrets.token_hex(32) + "\n",
    ".redis.test.conf": "requirepass " + secrets.token_hex(32) + "\n",
}
for name, content in contents.items():
    descriptor = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        handle.write(content)
print("Created private local configuration; no credentials displayed.")
SETUP
```

The database URL contains driver, username, password, host, port, and database.
Keep private files outside commits and screenshots. Placeholder `.env.*.example`
files document the shape but must not be used unchanged as credentials.

### 3. Start PostgreSQL and isolated Redis; initialize the test schema

```sh
docker compose --env-file .env.postgres -f compose.yaml up -d --wait postgres
docker compose -f compose.redis-test.yaml up -d --wait redis
# Fresh setup only: create the separate test database, never drop/reset a database.
docker compose --env-file .env.postgres -f compose.yaml exec -T postgres sh -c 'exec createdb --username="$POSTGRES_USER" --owner="$POSTGRES_USER" llm_eval_test'
```

If `llm_eval_test` already exists, stop and inspect its identity/data rather than
rerunning setup or clearing it. Apply the existing migrations only to the new,
empty test database; its expected head is `0003_outbox_reconciliation`:

```sh
.venv/bin/python - <<'MIGRATE'
import os
import subprocess
import sys
from dotenv import dotenv_values
from sqlalchemy.engine import make_url

url = dotenv_values(".env.test", interpolate=False)["LLM_EVAL_DATABASE_URL"]
target = make_url(url)
if (target.drivername, target.host, target.port, target.database) != (
    "postgresql+psycopg", "127.0.0.1", 55432, "llm_eval_test"
) or target.query:
    raise SystemExit("Unexpected database target; refusing migration.")
env = os.environ.copy()
env["LLM_EVAL_DATABASE_URL"] = url
subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], env=env, check=True)
subprocess.run([sys.executable, "-m", "alembic", "current"], env=env, check=True)
MIGRATE
```

PostgreSQL also creates the default `llm_eval_dev` database on first initialization;
this path never migrates or processes it. The demo is deliberately authorized
only for `llm_eval_test` and Redis 56380. No historical jobs are backfilled.

### 4. Authorize and start the four application services

```sh
.venv/bin/python scripts/prepare_demo.py --initialize-test-fixture
docker compose -f compose.demo.yaml config --quiet
docker compose -f compose.demo.yaml build api
docker compose -f compose.demo.yaml up -d --no-build --wait api dispatcher worker maintenance
docker compose -f compose.demo.yaml ps
```

Open **<http://127.0.0.1:18000/docs>** for FastAPI Swagger UI. Liveness is at
`/health`; the API schema is at `/openapi.json`. HTTP examples follow below.
The preparation step creates the designated empty stream/group and a private
`.env.demo` containing explicit test-only authorization and the Redis run ID.

The credential-generation and migration snippets above are for fresh installations;
they must not be run against an existing configured workspace merely to restart it.

## Existing configured runtime

If `.env.demo` is already prepared for the current Redis instance, restart the
application services using the existing image/settings without regenerating
credentials, applying migrations, or requiring an empty database:

```sh
docker compose -f compose.demo.yaml up -d --no-build --wait api dispatcher worker maintenance
docker compose -f compose.demo.yaml ps
```

The preparation procedure below is only for an uninitialized, empty test fixture.
Do not rerun it just to restart an application with persisted jobs.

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
   docker compose -f compose.demo.yaml build api
   docker compose -f compose.demo.yaml up -d --no-build --wait api dispatcher worker maintenance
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

### Submit an evaluation and retrieve its result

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

The same operations are available from a terminal:

```sh
curl -i -X POST http://127.0.0.1:18000/evaluations \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: course-example-1' \
  --data '{"prompt":"alpha beta","response":"beta gamma","metrics":["relevance"],"evaluator":"jaccard"}'
# Paste the UUID returned by POST; repeat the GET if it returns 202.
JOB_ID='PASTE_RETURNED_UUID_HERE'
curl -i "http://127.0.0.1:18000/evaluations/$JOB_ID/status"
curl -i "http://127.0.0.1:18000/evaluations/$JOB_ID"
```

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
