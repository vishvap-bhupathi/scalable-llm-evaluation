> Historical engineering notes preserved from before the Compose demo.
> Use the root README for current startup instructions and verification results.

# Scalable LLM Evaluation and Observability Service

A graduate-level Data Center Scale Computing project by Vishva Bhupathi and
Abhinaya Allu. The goal is a distributed service for evaluating LLM responses
and measuring operational performance.

Current scope: Python 3.12 packaging, FastAPI submission/status/result endpoints,
PostgreSQL persistence, a deterministic Jaccard evaluator, and an optional internal
sentence-embedding evaluator. Redis Streams dispatch, a bounded Jaccard worker,
worker leases/heartbeat ticks, abandoned-job retries (maximum three attempts),
pending-message recovery, and missing-message outbox reconciliation are implemented.
The dispatcher records actual Redis message IDs with publication confirmation.
PostgreSQL remains authoritative; notification delivery is at least once.

Dispatcher and maintenance have disabled-by-default continuous entry points
verified through bounded isolated integration runs. A supervised Jaccard worker
runtime with a managed scoring child is verified through bounded isolated live
integration tests; persistent development processing remains disabled. Semantic workers, authentication,
application containerization, and CI remain future work. HTTP submission stores
jobs/outbox events and does not execute inference. Local PostgreSQL and development/
test Redis use Docker Compose. No continuous development runtime has been activated
or approved to process development jobs.

Checkpoint verification: **877 tests passed, including 192 integration tests**, with
zero failures or skips. All three migrations match the reviewed hashes; the approved
local schemas are at `0003_outbox_reconciliation`. Development data and protected
infrastructure were unchanged by verification. The Task 8 sections below preserve
incremental historical results and limitations; later subsections supersede earlier
statements about functionality that was then unimplemented.

## Installation

The approved local databases are migrated through `0003_outbox_reconciliation`.
Authenticated development and isolated test Redis environments have been verified.
Private configuration, local backups, data, and model artifacts stay outside Git.
See the database/Redis sections below for setup and safety instructions.

Use Python 3.12. From the repository root:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
```

The lock includes runtime and development dependencies with exact versions and
artifact hashes. The editable installation makes `llm_eval` importable while
reflecting source edits. Health and internal evaluators need no database; evaluation
HTTP endpoints require explicit database configuration and a migrated PostgreSQL schema.

## Run

```sh
.venv/bin/python -m uvicorn llm_eval.main:create_app --factory --reload
```

Open <http://127.0.0.1:8000/docs> for interactive API documentation or
<http://127.0.0.1:8000/openapi.json> for the machine-readable API contract.

```sh
curl http://127.0.0.1:8000/health
```

Expected: HTTP 200 with `{"status":"ok"}`. This checks application liveness;
it does not test external dependencies. Reload mode is for local development.
The default interactive documentation loads its UI assets from a public CDN.

## Test and check

```sh
.venv/bin/python -m pytest
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/python -m pip check
```

Database-independent tests use injected services and need no running server, paid
APIs, PostgreSQL, or model downloads. The opt-in integration suite uses the dedicated
local PostgreSQL test database. See Task 7E below for private setup and commands.

### Known test dependency warning

With the locked Starlette 1.10.0 and HTTPX 0.28.1 versions, importing TestClient
emits `StarletteDeprecationWarning`: using `httpx` is deprecated in favor of
`httpx2`. Inspection of the installed `starlette/testclient.py` confirms it tries
`httpx2` first, then falls back to `httpx` and emits this warning. All four tests
pass with that fallback. The warning is not suppressed; dependency migration is
deferred to a separate compatibility change rather than an unrelated upgrade.

## Structure

- `src/llm_eval/main.py`: constructs the app and registers routers.
- `src/llm_eval/api/health.py`: handles the HTTP health request.
- `src/llm_eval/schemas/health.py`: validates the response shape and status value.
- `tests/test_app.py`: verifies observable application behavior.
- `pyproject.toml`: project metadata, dependency requirements, and check settings.
- `requirements-dev.lock`: generated dependency snapshot.
- `AGENTS.md`: engineering workflow and lock-regeneration instructions.

FastAPI connects routes, validation, and documentation. Uvicorn serves the app
over HTTP. `create_app()` constructs a fresh app for the server or each test;
routes remain separate from initialization.

## Provisional evaluation API contracts

`src/llm_eval/schemas/evaluation.py` defines the shared internal and API-specific
contracts. Submission, status, and result routes expose their response models in
OpenAPI; the Task 7 sections below describe current HTTP behavior. Contract unit
tests live in `tests/test_evaluation_schemas.py`.

The proposed lifecycle is submission → queued → processing → completed or failed.
A job may fail before processing starts. Persistence generates UUIDs and enforces
uniqueness and conditional lifecycle transitions. There is no queue or automatic
execution/retry policy; internal evaluators remain separate from HTTP handlers.

| Model | Proposed responsibility |
| --- | --- |
| `EvaluationRequest` | Required `prompt`, `response`, and explicit `metrics`; optional `reference_context`. |
| `EvaluationJobResponse` | An acknowledgement with `job_id`, actual persisted status, and `submitted_at`; replays may report any job state. |
| `EvaluationStatusResponse` | Current state, submission/start/finish times, optional public error. |
| `EvaluationResultResponse` | Completed or failed outcome, independently optional scores and measurements, evaluator provenance. |

Shared contract assumptions (HTTP submissions apply the narrower Task 7 rules):

- Request text preserves whitespace, but blank strings are rejected. Prompt and
  response each allow at most 32,000 characters; context allows 128,000. These are
  character limits, not token or HTTP request-body limits.
- Select one or both metrics: `relevance` and `faithfulness`. Duplicates and empty
  selections are rejected. Faithfulness requires nonblank reference context.
  Metrics have no silent defaults. Latency, tokens, and cost are measurements,
  rather than selectable quality metrics in this provisional contract.
- Scores use a provisional normalized 0–1 scale. Scoring algorithms and rubric
  versions remain method-specific. Relevance and faithfulness are independently
  optional; a completed job need not contain both scores.
- Unknown measurements are `null`, distinct from measured zero. Latency and cost
  must be finite and nonnegative; token counts must be nonnegative integers.
  The internal result contract permits partial failed measurements, but persistence
  and HTTP currently expose failed jobs without measurements. `processing_latency_ms` is
  optional because a job may fail before any measurement exists.
- `processing_latency_ms` means evaluator execution time, excluding queue wait.
  End-to-end job latency is `finished_at - submitted_at`; processing wall time
  is `finished_at - started_at`. Neither is automatically substituted for measured
  evaluator time. Retry aggregation remains a future design decision.
- All timestamps require timezone information and normalize to UTC. Queued jobs
  have no start/finish time; processing jobs require a start and no finish;
  terminal jobs require a finish. Completed jobs also require a start. Timestamp
  ordering is validated. This validates snapshots, not state transitions.
- Error information is optional and allowed only for failed jobs. The persistence service uses fixed public error messages; schema validation does not redact
  secrets. Error codes use lowercase identifiers.
- Token usage refers to evaluation work, not automatically the original LLM
  generation. Input/output counts may independently be unknown. Estimated cost
  is in USD. Metadata can identify evaluator name/version, model, and pricing
  version; missing provenance remains unknown. Pricing and accounting methods
  are not implemented.
- Unknown fields are rejected to catch client spelling mistakes. UUIDs and enums
  validate values; cross-record checks belong to the persistence service, which
  rejects unrequested result scores and mismatched evaluator metadata.

These contracts remain provisional. HTTP submission persists jobs, but no automatic
execution is provided until workers are implemented.

## Internal evaluation engine and deterministic baseline

The engine runs a relevance evaluator locally, without HTTP or job execution.
`evaluation/engine.py` coordinates supported metrics, measures evaluator call
duration using a monotonic performance clock, and creates a validated internal
`EvaluationOutcome`. `evaluation/relevance.py` contains the pure scoring function
and its small adapter. `evaluation/__init__.py` establishes the package;
`tests/test_evaluation_engine.py` covers scoring and coordination.

```python
from llm_eval.evaluation.engine import EvaluationEngine
from llm_eval.schemas.evaluation import EvaluationRequest

request = EvaluationRequest(
    prompt="red blue", response="blue green", metrics=["relevance"]
)
outcome = EvaluationEngine().evaluate(request)
assert outcome.relevance_score == 1 / 3
```

Method: `token_overlap_jaccard`, version `1.0.0`.

1. Apply Python `str.casefold()` to each input.
2. Extract maximal runs matching `[a-z0-9]+`; punctuation, underscores, whitespace,
   and any remaining non-ASCII characters separate tokens.
3. Convert each token list to a set, discarding order and repetition.
4. For prompt set P and response set R, score = `len(P & R) / len(P | R)`.
   If either set is empty, return `0.0`, including when both are empty.

Examples: `RED, blue!` versus `red blue` scores 1; `red blue` versus `blue green`
scores 1/3; `red` versus `green` scores 0; punctuation-only inputs score 0.
The pure scorer handles empty strings; the existing request model still rejects
blank request text. Punctuation-only nonblank requests may reach the scorer.

The score is deterministic; timing varies per run. `processing_latency_ms` covers
only the evaluator call, excluding request validation, outcome construction, and
any future queue wait. It is not end-to-end job latency or a throughput benchmark.
No job ID, status, timestamps, faithfulness score, token usage, or cost is produced.
Existing score/measurement constraints and metadata are reused without inventing
job lifecycle data. Model and pricing metadata remain null.

The engine rejects faithfulness-only and combined metric requests before scoring;
it does not silently return partial success. The request contract can describe
future metrics beyond those currently executable. Evaluator failures propagate to
the caller; future job coordination must decide how to record them.

This lexical baseline does not measure semantic relevance, factual correctness,
or faithfulness. It ignores word order,
negation, repetition, and meaning; copied prompt words can score highly while a
correct paraphrase scores poorly. It performs poorly for non-ASCII/multilingual
text. It applies case folding but no other Unicode normalization, stemming,
stop-word removal, or model tokenization. Its tokens are not provider billing tokens.

The `RelevanceEvaluator` protocol requires only a name, version, and
`score(prompt, response)` method. Another relevance implementation can be injected
into `EvaluationEngine`. Other embedding or judge adapters can implement that
interface, but must separately address loading, provider calls, provenance,
measurement accounting, and reproducibility. Async/provider cancellation and
faithfulness coordination will need deliberate design; no plugin registry is
needed for this baseline. Jaccard uses no models or external services.

## Sentence-embedding relevance (optional)

`evaluation/semantic.py` implements `SentenceEmbeddingEvaluator` behind the same
relevance interface; the default engine still uses Jaccard. Sentence embeddings
map text to dense numeric vectors whose direction can capture related meaning
beyond matching words. This implementation uses
`sentence-transformers/all-MiniLM-L6-v2` on CPU, pinned to model repository revision
`1110a243fdf4706b3f48f1d95db1a4f5529b4d41`. The model card describes 384-dimensional
embeddings and truncation beyond 256 word pieces; the request character limits do
not prevent this truncation. See the [model card](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2)
and [Sentence Transformers loading documentation](https://sbert.net/docs/package_reference/sentence_transformer/model.html).

Raw cosine is `dot(a, b) / (norm(a) * norm(b))`, in [-1, 1]. The reported score
is `max(0, cosine)`: negative similarity maps to zero, positive similarity stays
unchanged. Thus orthogonal vectors score zero rather than 0.5. Numerical rounding
is clamped to the cosine range. This score is not a calibrated probability or
directly interchangeable with Jaccard. Empty/mismatched/nonfinite/zero vectors
raise ValueError. Blank or non-string text is rejected before loading a model.

Method metadata: `sentence_embedding_cosine_clipped`, version `1.0.0`. The model
metadata includes its name and pinned revision. No token usage, cost, faithfulness,
job status, or job ID is manufactured. Cosine may assign high similarity to
contradictions or topical but incorrect answers; this is not a factual correctness
or faithfulness evaluator. Domain/language bias, truncation, and numeric variation
across library/hardware versions remain limitations.

### Dependencies, loading, and resources

The optional `semantic` extra keeps PyTorch and Sentence Transformers out of the
minimal development setup. Its resolved dependency set is in
`requirements-semantic.lock`; it includes the existing development tools.

```sh
.venv/bin/python -m pip install --require-hashes -r requirements-semantic.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
```

Regenerate deliberately on Python 3.12:

```sh
.venv/bin/python -m piptools compile --extra dev --extra semantic --generate-hashes --allow-unsafe --strip-extras --output-file requirements-semantic.lock pyproject.toml
```

Model weights are separate from Python dependencies. An approved real-model CPU
smoke test downloaded only the pinned snapshot's 10 required files (91,567,913
bytes). The five-example benchmark has not been run with the real model.
The adapter always
uses `local_files_only=True`, `trust_remote_code=False`, and `device="cpu"`.
Without an approved, pre-populated local model cache it fails instead of downloading.
Acquiring weights requires separate approval; there is no automatic download path.
The existing ignore rules exclude `models/` and `data/`; keep caches outside Git.

Loading is lazy, not at application import or evaluator construction. A lock guards
a process-ID/revision cache shared by evaluator instances, so successful model
loading occurs once per process. Failed loads are not cached. Future worker setup
should initialize within each process (prefer spawn, not fork after threads/model
initialization). No worker infrastructure is added here. CPU is explicit for
Apple Silicon/other-platform portability; no MPS/CUDA assumptions are made.
All 66 locked packages passed a binary-wheel compatibility preflight and were
installed on Python 3.12.16, macOS 15.8.1 arm64, including PyTorch 2.15.0 and
Sentence Transformers 5.7.0. Other deployment platforms still need validation.
The semantic lock is resolved for this Python 3.12 Apple Silicon environment;
it is not a universal cross-platform lock. Regenerate and verify on other targets.

PyTorch, Transformers, and model files require substantially more disk and memory
than Jaccard. Each process owns a model allocation; measure actual resident memory
before choosing worker counts. The first score call includes lazy initialization
in measured processing latency; subsequent calls reuse the model. Warm up before
latency experiments and report cold-start separately. Model inference remains
outside HTTP routes. See the single-run observations below; these are not a
controlled performance benchmark.

For the approved cache location, set this in the shell before running examples:

```sh
export HF_HOME="$PWD/models/huggingface"
export HF_HUB_OFFLINE=1
```

These settings use existing local files; they do not provision a missing model.

```python
from llm_eval.evaluation.semantic import SentenceEmbeddingEvaluator

# Requires approved model artifacts already in the local cache.
engine = EvaluationEngine(SentenceEmbeddingEvaluator())
outcome = engine.evaluate(request)
```

### Verified CPU integration smoke test

Prompt: "How does a cache reduce database load?"

| Response | Raw cosine | Normalized score | Encoding time |
| --- | --- | --- | --- |
| A cache reduces database load by reusing stored query results. | 0.7979434632 | 0.7979434632 | 121.04 ms |
| Saturn has rings made of ice and rock. | 0.0261662516 | 0.0261662516 | 14.13 ms |

In the measured process (CPU, 4 Torch threads), library import took 5,878.95 ms;
model loading after import took 195.34 ms. Two later normal engine evaluations
of the relevant pair took 10.05 and 10.02 ms and returned the same score. The model
loader was called once and model object identity was reused. Initial encoding can
include runtime warm-up; the difference between these calls is not evidence of
different workload performance. The initial encoding measurements exclude cosine
calculation; the repeated engine measurements include scoring overhead.

Metadata matched `sentence_embedding_cosine_clipped`, version `1.0.0`, and the
pinned model identifier/revision. Inference ran with offline mode enabled.
Peak total process resident memory was 461.1 MiB, including libraries and inference,
not model weights alone. The virtual environment occupied approximately 1.13 GiB
(up from 79 MiB); the ignored model cache occupied 87.4 MiB. These single-run
observations verify integration, not accuracy, general superiority, or capacity.

Nonblocking notices concerned unsupported macOS process-output redirection and
anonymous Hub rate limits. No dependency versions or scoring logic were changed.

### Initial exploratory benchmark

`benchmarks/relevance_initial.json` contains five assistant-authored examples labeled
directly relevant, semantic paraphrase with little overlap, partially relevant,
unrelated, and contradictory/misleading. These are provisional reference categories
awaiting human review, not verified human annotations, model scores, calibrated
numeric targets, or an independently annotated evaluation dataset. Each row records
its label source. Human reviewers should confirm or revise categories before an
accuracy study. The contradiction case intentionally exposes the
difference between similarity and correctness.

After dependency setup and separate approval/provisioning of model artifacts:

```sh
HF_HOME="$PWD/models/huggingface" HF_HUB_OFFLINE=1 .venv/bin/python benchmarks/compare_relevance.py > /private/tmp/relevance-results.jsonl
```

The script scores identical prompt/response pairs with both methods and emits
JSON lines retaining reference labels and their source separately from scores,
method/model metadata,
processing latency, Python/library versions, CPU device, and machine architecture.
It cannot download weights. Record the repository commit, model revision, complete
lockfile, and benchmark file with results. Review scores and rankings by category;
do not compare numeric values as calibrated equivalents. Inspect paraphrases and
contradictions explicitly. This tiny handpicked set is a smoke benchmark, not
evidence of general superiority. Collect a larger independently labeled set and
define an assessment criterion before making quality claims. Timing includes
cold initialization on the first pair and is not a controlled speed comparison.

Unit tests use injected embeddings and mocked constructors to validate mathematics,
metadata, cache behavior, local-only CPU loading options, and engine integration
without installing inference dependencies or downloading any weights. They do not
validate real model quality, real loading compatibility, or measured model resources.

## PostgreSQL configuration foundation (Task 6A)

Task 6A implements dependencies and validated configuration. Task 6B subsequently
verified the dedicated local server. Task 6C adds the ORM schema and an
initial migration, described below. Task 6D adds explicit internal persistence
services; HTTP routes still create no database sessions. Existing HTTP and evaluator
behavior is unchanged.

SQLAlchemy provides ORM/SQL tools; psycopg 3 is the PostgreSQL driver SQLAlchemy
will use. The `psycopg[binary]` distribution supports local development without
requiring a separate libpq build. Alembic manages versioned schema changes. Pydantic Settings introduces typed environment configuration;
no settings module existed previously. Both existing dependency locks include
these additions; the semantic extra remains optional.

`src/llm_eval/config.py` defines `DatabaseSettings`. It does not instantiate
settings, create an engine, or connect at import. Explicit construction requires
`LLM_EVAL_DATABASE_URL`; there is no implicit credential or database default.

```text
postgresql+psycopg://USER:PASSWORD@HOST:PORT/DATABASE
```

The scheme selects PostgreSQL and psycopg 3. The remaining parts identify the
user, password, server, TCP port, and database. This initial configuration supports
explicit password-authenticated TCP URLs only: host, user, password, and database
are required. Only the synchronous `postgresql+psycopg` scheme is accepted. A port
must be 1–65535 when specified; omitting it leaves PostgreSQL's default 5432 to the
future driver. Unix sockets/passwordless authentication are deferred. This checks
URL structure, not connectivity, credentials, server availability, or query options.
Percent-encode reserved characters in username/password (for example `@` as `%40`).

For local development, the convention is loopback `127.0.0.1`,
port `55432`, and database `llm_eval_dev`, avoiding the usual host port 5432.
The dedicated server has been verified locally; recheck port availability on new setups. Copy
`.env.example` to ignored `.env` and replace all `CHANGE_ME` values before using a
real database. The example contains placeholders, not working credentials.

```python
from llm_eval.config import DatabaseSettings

# Read LLM_EVAL_DATABASE_URL from the environment:
settings = DatabaseSettings()

# Or explicitly opt into a local, ignored dotenv file:
settings = DatabaseSettings(_env_file=".env")
```

Precedence is explicit constructor values, then environment variables, then an
explicitly requested dotenv file. `.env` is not loaded automatically. No global
settings instance or cache is created, so imports and the health endpoint continue
working without database settings. Configuration tests isolate the environment
and use temporary dotenv files; they require neither PostgreSQL nor Docker.

The URL is stored as `SecretStr` and omitted from settings representations.
JSON serialization masks it; formatted validation errors hide input values.
Do not log full URLs, extracted secrets, or raw validation-error structures:
structured errors can retain inputs. Future connection code should unwrap the
secret only where needed and keep SQL logging disabled. Keep real credentials in
environment/secrets configuration outside Git, not in source or the example file.

Task 6C defines SQLAlchemy models and an initial migration; Task 6D adds
session management and persistence transactions. Approved lifecycle rules are: completed
jobs must have a result; failed jobs initially have no result (partial results are
deferred); lifecycle timestamps use a consistent database clock; conditional state
and version checks protect against duplicate/stale processing. None of those
persistence rules are implemented by Task 6A. Integration tests use a
separate PostgreSQL test database; unit tests remain database-independent.

## Local PostgreSQL environment (Task 6B configuration)

`compose.yaml` defines only PostgreSQL, under project name `llm-eval-dev`.
It pins the official image `postgres:17.12-bookworm` to this multi-platform digest:

```text
sha256:40865bc877a289da75963d97d72b59633f639fc5af7a4e856bfa3714cae5b536
```

Registry metadata confirmed a native linux/arm64 image for Apple Silicon. Initial
configuration validation inspected the manifest without pulling layers. A later,
separately approved startup verified PostgreSQL 17.12 healthy, UTC server time,
authenticated localhost TCP access, and the named volume mount. No application
tables were present during that verification. New pulls/startup actions still
require explicit approval within the development workflow.

The service binds only `127.0.0.1:55432` to container port 5432. It uses server
timezone UTC, a quiet `pg_isready` health check, no automatic restart, a 1-CPU
limit, a 512-MiB memory limit, and 128 MiB of shared-memory capacity. Shared memory
is not an additional guaranteed allocation. The initial idle sample was 0.05% CPU
and 27.62 MiB RAM out of 512 MiB; connections and workload determine later consumption.
These are development limits, not production sizing or performance-test settings.
Image storage and the initial cluster need disk space; data, WAL, and logs can
grow, and the Compose memory limit does not cap disk use.

The named volume `postgres_data` is project-scoped as
`llm-eval-dev_postgres_data`, mounted at `/var/lib/postgresql/data` for PostgreSQL
17. There is no fixed global container name or external/shared volume. Compose
will generate service/container/network names within this project. Do not reuse
this project name from another worktree while the environment is running.

### Private configuration preparation

Three placeholder templates keep Docker variables out of strict application
dotenv parsing:

| Template | Private copy | Purpose |
| --- | --- | --- |
| `.env.postgres.example` | `.env.postgres` | Compose bootstrap user/password and development database name |
| `.env.example` | `.env` | Application URL targeting `llm_eval_dev` |
| `.env.test.example` | `.env.test` | Integration-test URL targeting separate database `llm_eval_test` |

All private copies are Git-ignored; only the exact placeholder templates are
allowed by `.gitignore`. After review, prepare private files without overwriting
existing ones:

```sh
cp -n .env.postgres.example .env.postgres
cp -n .env.example .env
cp -n .env.test.example .env.test
chmod 600 .env.postgres .env .env.test
```

Replace every `CHANGE_ME` privately before startup. Use matching credentials in
the three files, percent-encoding reserved characters in URL credentials only.
Do not echo passwords, print the private files, or display resolved Compose YAML.
Use `config --quiet` for validation. Docker environment variables remain visible
to users with Docker access; this is a local development setup. The bootstrap
user is a database superuser, not a production application role.

The official image uses `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB`
when initializing an empty data volume. Changing them later does not rotate
existing credentials or rename an initialized database. Do not delete a volume
to resolve a credential mismatch; investigate and plan an explicit change.

### Validation and approved startup commands

Validate using placeholders without exposing resolved values or starting services:

```sh
docker compose --env-file .env.postgres.example -p llm-eval-dev -f compose.yaml config --quiet
lsof -nP -iTCP:55432 -sTCP:LISTEN
```

No output and exit status 1 from `lsof` means it found no matching listener, not
that it reserved the port. Recheck before startup. Also inspect Compose projects
and containers to confirm the project name is unused and existing workloads are
unchanged. Port 55432 was available during preparation; this is time-sensitive.

Only after explicit approval and private configuration preparation:

```sh
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml config --quiet
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml pull postgres
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml up -d --wait --wait-timeout 90 --pull never postgres
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml ps
```

The explicit pull selects the pinned digest; `--pull never` prevents startup from
silently fetching another image. A health check signals readiness to accept
connections; it does not verify application tables, migrations, or API behavior.

### Separate test database and persistence

The image initializes `llm_eval_dev` only. The `.env.test` URL is configuration,
not evidence that `llm_eval_test` exists. After the approved server startup, a
separately reviewed command can create that database without creating tables:

```sh
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml exec -T postgres sh -c 'createdb --username="$POSTGRES_USER" --owner="$POSTGRES_USER" llm_eval_test'
```

This command fails safely if the database already exists; do not drop an existing
database to retry it. Both databases initially share a server and development
credentials, not data. Integration tests must explicitly select `.env.test`
and reject the development database as a destructive-test target. Existing unit
tests do not require Docker or PostgreSQL. The current `DatabaseSettings` can read
the selected URL using `_env_file=".env.test"`, and the opt-in test command is documented below.

For later shutdown, scope commands to this project:

```sh
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml stop postgres
# Optional project teardown; the named data volume remains:
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml down
```

Data survives application/container restarts and ordinary Compose teardown through
the named volume. This has not yet been tested with a running server. Do not add
volume-removal flags, prune Docker resources, or stop unrelated containers. Existing
Kubernetes workloads share Docker Desktop's resources, so monitor actual usage
after approved startup. Compose provisions the server only; Alembic manages application tables.

## Initial database schema and migration (Task 6C)

`src/llm_eval/db/models.py` uses typed SQLAlchemy mappings, separate from Pydantic
API validation. It creates no engine or connections and does not run DDL at import.
ORM constructors do not run Pydantic validation; database constraints take effect
when SQL is executed, not when Python attributes are assigned.
`db/__init__.py` establishes the schema package. The initial migration was
subsequently applied to `llm_eval_dev` in a separately approved verification step.
Task 6D services access the database only when explicitly invoked.

| Table | Stored data and relationship |
| --- | --- |
| `evaluation_jobs` | UUID ID, request text/context, canonical metric selection, evaluator configuration JSONB, lifecycle state/timestamps, public error fields, state version, optional idempotency key/fingerprint |
| `evaluation_results` | Job ID as both primary key and cascading foreign key, nullable scores/measurements, decimal estimated cost, evaluator provenance, additional JSONB metadata, creation time |

One job has zero or one result. The child primary key prevents duplicate results;
the foreign key prevents orphan results and uses `ON DELETE CASCADE`. Relationship
loading is explicit (`lazy="raise"`) to avoid hidden queries. Job UUIDs are generated
by the ORM's UUID4 default during insert, not by a database extension; raw SQL
inserts must supply IDs.

Named checks cover allowed states, request length limits, supported metric sets,
faithfulness requiring context, JSON objects, timestamp ordering/state shape,
finite timestamps, error-code/message pairing, nonnegative state versions, and
idempotency-key/fingerprint pairing and formats. The error pair is allowed only
for failed jobs; error information remains optional. The schema alone does not perform lifecycle transitions; the service conditionally
updates state and increments its version.

Metrics are stored as `['relevance']`, `['faithfulness']`, or
`['relevance', 'faithfulness']`. Service mapping canonicalizes the
two-metric request order; the existing Pydantic contract accepts either order.
Database text-length checks reject empty text, while Pydantic retains responsibility
for rejecting whitespace-only input. JSONB checks ensure objects, not the validity
of evaluator settings or sanitization of arbitrary metadata.

Scores use nullable `DOUBLE PRECISION` with bounds 0–1. Latency is nullable,
finite, and nonnegative. Token counts are nullable nonnegative `BIGINT` values.
Estimated cost uses nullable `NUMERIC(20,10)` / Python Decimal, with finite,
nonnegative checks. PostgreSQL's NaN ordering means score upper bounds and the
explicit less-than-Infinity guards also reject NaN. Missing measurements have no
zero defaults and remain SQL NULL. JSONB uses `none_as_null=True`; JSON null is
not a substitute for a required object. Replace JSON dictionaries as whole values
when editing later; in-place mutation tracking is not configured.

Storage bounds need deliberate API mapping later: BIGINT has a finite range,
NUMERIC(20,10) has ten integer and ten fractional digits and can round fractional
input, and API token integers are currently unbounded. These mappings do not
change the provisional Pydantic contracts. No partial result storage is supported
by the approved lifecycle policy.

All timestamp columns use PostgreSQL TIMESTAMPTZ. Submission and result-creation
timestamps default to database `clock_timestamp()`; start/finish stay NULL until a
service sets them using the same database clock. There are no Python clock
defaults. Finite/order checks reject impossible snapshots. TIMESTAMPTZ represents
an instant, not the original timezone label; naive input rejection belongs at the
Pydantic/service boundary. The session factory configures UTC just as
the local server and Alembic online connection are configured. Evaluator processing
latency is separate from database timestamps and future queue wait.

Indexes are the job/result primary keys, a unique nullable idempotency key, a
chronological `(submitted_at, id)` index, and a queued-only partial index on the
same columns. The result primary key also indexes the foreign key; no redundant
result index or broad JSON/text index is added.

### Cross-table rules and service enforcement

Row-level CHECK constraints cannot establish these relationships across records;
Task 6D's transactional services below are responsible for them:

- Completed jobs must have a result, and only completed jobs may have a result.
- Failed jobs initially have no result; partial outcomes and automatic retries
  are deferred. The provisional response contract is broader than this storage
  policy and must not be mistaken for implemented partial-result persistence.
- Finalization must insert the result and update job state in one transaction;
  failure finalization must not insert a result.
- Conditional status/version checks, version increments, legal transitions,
  immutable terminal outcomes, duplicate handling, and request-fingerprint matching
  belong to transactional services. A nonnegative version column alone
  does not prevent concurrent writes.
- Result metrics must correspond to the requested metrics; stored metadata must
  describe the evaluator actually used; public errors must be sanitized.

The present foreign key/primary key protect identity and cardinality only. Direct
SQL could still create a completed job without a result or attach a result to a
noncompleted job. No trigger claims to enforce these service-level rules. The global
idempotency key will also need owner/tenant scoping before multi-user exposure.

### Alembic and offline review

`alembic.ini`, `alembic/env.py`, and `alembic/script.py.mako` configure migration
discovery, offline/online execution, and future revision templates.
`alembic/versions/0001_evaluation_schema.py` is the immutable initial revision.
It was generated from ORM metadata without database introspection, then reviewed
and corrected. It does not import live ORM definitions. Migration SQL is checked
against model-generated DDL to detect drift in columns, constraints, and indexes.
There is no `metadata.create_all()` application startup path.

Offline review requires no credentials, running PostgreSQL, or Docker:

```sh
.venv/bin/python -m alembic -c alembic.ini heads
.venv/bin/python -m alembic -c alembic.ini upgrade head --sql > /private/tmp/llm-eval-initial-schema.sql
.venv/bin/python -m alembic -c alembic.ini downgrade head:base --sql > /private/tmp/llm-eval-initial-downgrade.sql
```

The upgrade SQL contains a transaction, Alembic's bookkeeping `alembic_version`
table, the two application tables, named constraints, two explicit indexes, and
the revision marker. Downgrade SQL removes the child before the parent and is
destructive if later executed; it has only been generated as text. Do not omit
`--sql` or apply either script until migration review and explicit approval.

The online migration path reads `LLM_EVAL_DATABASE_URL` only
when invoked. It creates a short-lived synchronous engine with NullPool, UTC
connection settings, SQL echo disabled, and parameters hidden. Credentials never
enter `alembic.ini` or Alembic's configuration object. Dotenv loading remains
explicit; do not print URLs or private dotenv files while preparing an environment.

`tests/test_db_schema.py` verifies schema types, null/default behavior, key and
relationship definitions, named guards/indexes, model/migration DDL agreement,
offline upgrade/downgrade output, revision history, and connection-free imports.
These are database-independent tests, not proof that a live PostgreSQL server
rejects each invalid record. The subsequently approved development migration and
rollback-only constraint checks passed. Task 6E subsequently verified the service integration tests against
the separate test database, as described below.

## Persistence services and lifecycle (Task 6D)

`db/session.py` constructs an explicit synchronous SQLAlchemy engine and session
factory. No connections are opened at module import or service construction.
The pool allows five connections per engine/process with no overflow, uses READ
COMMITTED isolation and UTC connection settings, and hides SQL parameters. The
caller owns engine disposal; processes must create their own engines rather than
sharing live pooled connections across forks.

`persistence/jobs.py` contains focused SQL operations and never commits.
`services/jobs.py` owns lifecycle rules and one session/transaction per operation.
`JobRecord` snapshots and the existing result response model are returned rather
than attached ORM objects. Successful operations commit before returning; errors
roll back and sessions close. Reads also use short operation-scoped sessions.
Transactions never encompass model inference.

| Operation | Behavior |
| --- | --- |
| `create(request, spec, idempotency_key=None)` | Revalidates inputs, stores canonical metrics/evaluator snapshot, creates a queued job, or returns the existing matching keyed submission |
| `get(job_id)` | Returns a detached data snapshot including state version, or None |
| `get_result(job_id)` | Returns the completed result; None for missing/noncompleted jobs; raises a conflict if a completed job is missing its result |
| `claim(job_id, expected_version)` | Conditional queued → processing update, database-clock start timestamp, incremented version |
| `complete(job_id, expected_version, data)` | Conditional processing → completed update plus one result insert in the same transaction |
| `fail(job_id, expected_version, reason)` | Conditional queued/processing → failed update with fixed sanitized public error information and no result |

Transitions check job ID, allowed current status, expected version, and absence of
an existing result in the UPDATE predicate. UPDATE row locking plus PostgreSQL's
conditional-update behavior means competing callers cannot both advance the same
version. The result primary key adds another duplicate safeguard; it is not the
only concurrency control. Every accepted transition increments the version using
SQL and obtains lifecycle timestamps from `clock_timestamp()`.

Completion updates the row and inserts its result before commit; a validation or
result-write failure rolls back the state change as well. Other sessions cannot
observe the intermediate state. Result metadata must match the submitted evaluator
snapshot, and unrequested scores are rejected. Unknown requested scores and other
measurements remain NULL, matching the provisional contracts; this service does
not invent measurements or decide whether an evaluator is semantically adequate.
Token counts must fit BIGINT and decimal cost must fit NUMERIC(20,10), with no
silent decimal quantization. Result-response conversion uses the existing API's
floating-point cost field; storage uses Decimal.

Failure accepts only a `FailureReason` code mapped to a fixed public message,
never a raw exception/traceback. Terminal jobs cannot be reopened. Repeated or
stale claim/complete/fail calls raise `LifecycleConflict`; duplicate submission
replays are handled separately. There are no automatic retries, partial failed
results, worker ownership records, Redis messages, or HTTP endpoints.

Idempotency fingerprints use SHA-256 over canonical JSON containing the validated
request and evaluator snapshot. Metric order is canonicalized, but text whitespace
is preserved. A matching key/content replay returns the current job snapshot,
even if already processing or terminal; a reused key with different content
raises `IdempotencyConflict`. PostgreSQL ON CONFLICT DO NOTHING handles competing
submissions without overwriting the original. Keys are globally scoped in this
initial single-project schema; future multi-user access needs tenant scoping.

Example execution flow (requires an explicitly configured, migrated database;
this is not run automatically):

```python
from llm_eval.config import DatabaseSettings
from llm_eval.db.session import build_engine, build_session_factory
from llm_eval.evaluation.engine import EvaluationEngine
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import EvaluatorSpec, JobService, ResultData

engine = build_engine(DatabaseSettings(_env_file=".env"))
try:
    jobs = JobService(build_session_factory(engine))
    request = EvaluationRequest(
        prompt="red blue", response="blue green", metrics=["relevance"]
    )
    spec = EvaluatorSpec(
        evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
    )
    queued = jobs.create(request, spec)
    claimed = jobs.claim(queued.job_id, queued.state_version)
    # No service transaction or row lock remains open during this calculation.
    outcome = EvaluationEngine().evaluate(claimed.request)
    jobs.complete(
        claimed.job_id,
        claimed.state_version,
        ResultData.model_validate(outcome.model_dump()),
    )
finally:
    engine.dispose()
```

The caller must handle evaluator failures outside the inference call using the
claimed version and an appropriate fixed failure reason. Do not log request
snapshots, extracted credentials, complete URLs, or raw sensitive exceptions.

Version fencing prevents illegal/stale lifecycle transitions; it is **not user
authentication or authorization**. These are trusted internal service methods.
Callers with direct SQL access can bypass lifecycle rules; no database trigger
enforces cross-table completion/failure policy. Future external access requires
authentication, ownership checks, restricted database roles, and tenant design.
There is no persisted worker identity or secret claim token: an expected version
is a fencing value, not proof of which caller owns a claim.
Crash recovery/leases and retry attempt history remain future work.

### Unit and opt-in PostgreSQL integration tests

`tests/test_job_service.py` uses fake transaction boundaries, injected repository
responses, SQL compilation, and connection-blocked imports. Unit tests require
neither PostgreSQL nor Docker. `tests/integration/test_persistence.py` is separately
marked `integration` and skips unless `LLM_EVAL_INTEGRATION_DATABASE_URL` is supplied.
There is no fallback to a development URL or automatic loading of private files.

The integration fixture accepts only postgresql+psycopg URLs targeting
`127.0.0.1`/`localhost:55432/llm_eval_test`, with no URL query overrides. It checks
the actual connected database before setup, uses the existing Alembic revision,
does not create/drop databases or tables manually, and never clears all rows.
Each case cleans up only its own UUID-tagged jobs and their cascading results.
The shared integration fixture now requires the existing reviewed revision and
empty application tables; it performs no migrations or schema setup. Provisioning
and migration are separate approved steps. Unexpected data causes refusal, not reset.

Verified cases cover creation/retrieval, completion, queued/processing failure,
terminal-state rejection, competing claims/completions, completion-versus-failure
races, stale versions, injected
write rollback, sequential/concurrent idempotency, duplicate results, NULL values,
and retrieval after disposing/recreating an engine. Final verification passed
**12 PostgreSQL integration tests and 194 total tests**. The test database is at
`0001_evaluation_schema`; cleanup left zero job/result rows. Development schema
and data fingerprints remained unchanged. Races use thread barriers and separate
operation-scoped sessions, with no arbitrary synchronization sleeps.

Normal unit run:

```sh
.venv/bin/python -m pytest -m "not integration"
```

After separate test-database provisioning and private `.env.test` setup, explicitly
opt in without exposing the URL as a shell argument:

```sh
.venv/bin/python - <<'PY'
import os
import subprocess
from dotenv import dotenv_values

env = os.environ.copy()
env["LLM_EVAL_INTEGRATION_DATABASE_URL"] = dotenv_values(".env.test", interpolate=False)["LLM_EVAL_DATABASE_URL"]
subprocess.run([".venv/bin/python", "-m", "pytest", "-m", "integration"],
               env=env, check=True)
PY
```

For the complete suite with integration enabled, remove `"-m", "integration"`
from the subprocess arguments above. Without the explicit integration URL, the
PostgreSQL cases skip. Mocked tests alone do not verify live transaction behavior;
the reported results above include actual local PostgreSQL execution.

[Repository](https://github.com/vishvap-bhupathi/scalable-llm-evaluation) ·
[Notion Project HQ](https://app.notion.com/p/419b8643ca7c80f1a301c34c023dfe66)

## Evaluation submission contract (Task 7A)

Task 7A introduced data contracts and evaluator identity resolution. Tasks 7C–7D
now expose submission, status, and result routes with OpenAPI documentation.
Health behavior is unchanged.

The submission body is:

```json
{
  "prompt": "How does caching reduce database load?",
  "response": "It reuses stored query results.",
  "reference_context": null,
  "metrics": ["relevance"],
  "evaluator": "jaccard"
}
```

`EvaluationSubmissionRequest` inherits the internal `EvaluationRequest` text,
size, and unknown-field validation. Its API-specific selection defaults to
`jaccard`; `sentence_embedding` is the other allowed name. Metrics remain required
and must be exactly `["relevance"]`. Faithfulness, including combined requests
with context, is rejected because no faithfulness evaluator exists. Internal
`EvaluationRequest` still supports its original relevance/faithfulness contracts.
Call `to_evaluation_request()` before passing submission input to the internal
engine or persistence service; this removes the HTTP-only evaluator field.

Clients cannot supply model names, revisions, paths, or executable configuration.
The server's allowlist resolves identity into a frozen, scalar-only
`EvaluatorConfiguration` compatible with the existing persistence `EvaluatorSpec`:

| Selection | Method | Version | Model |
| --- | --- | --- | --- |
| `jaccard` (default) | `token_overlap_jaccard` | `1.0.0` | null |
| `sentence_embedding` | `sentence_embedding_cosine_clipped` | `1.0.0` | `sentence-transformers/all-MiniLM-L6-v2@1110a243fdf4706b3f48f1d95db1a4f5529b4d41` |

Snapshots identify the evaluator intended for a job and make later interpretation
and idempotency fingerprints reproducible. New jobs must store the resolved
snapshot; existing jobs retain their stored snapshot when server defaults change.
Selection imports no inference libraries, loads/downloads no model, performs no
inference, and connects to no database. The resolver's identity metadata comes
from the existing evaluator definitions to avoid duplicating method versions.

**Selection is separate from enablement.** A valid semantic selection describes
intent, not permission or runtime readiness. Semantic HTTP capability is
disabled by default; Task 7B settings and the Task 7C submission gate enforce
explicit enablement. Even enabled submission only stores a snapshot.

`EvaluationJobResponse.status` now accepts all four persisted job states: queued,
processing, completed, and failed. A matching idempotent replay must acknowledge
the actual current state, preserving the original ID and submission timestamp;
it must never reset a completed or failed job to queued. Idempotency keys are
**globally scoped** until authentication and tenant ownership are implemented.
Header validation and HTTP response behavior are documented under Task 7C.

`ErrorResponse` defines the public envelope
`{"error": {"code": "idempotency_conflict", "message": "Key reused."}}`, reusing
the existing bounded public error fields and rejecting unknown fields. Shape
validation does not sanitize arbitrary text: HTTP handlers must supply
safe messages and omit raw input, SQL, credentials, and internal exceptions.

Failed-job HTTP retrieval must explicitly report `status: "failed"` and sanitized
error information, with unavailable measurements left null. It must not create a
result row or fabricate scores, latency, tokens, or cost. Task 7D implements that mapping. Redis delivery,
workers, recovery, and authentication remain absent.

## Application wiring and safe errors (Task 7B)

FastAPI lifespan now owns optional database resources. `create_app()` constructs
an independent application without reading settings, connecting, or loading models.
At lifespan startup, `ApplicationSettings` reads environment variables explicitly;
no dotenv file is loaded automatically. If a validated database URL is present,
the application creates one synchronous engine, session factory, and `JobService`
per application/process. Engine construction is lazy and does not probe the server.
The existing service owns one short session/transaction per operation. Shutdown
clears the service reference and disposes the engine in a thread pool, including
when setup fails after engine construction.

`LLM_EVAL_DATABASE_URL` remains optional for liveness. When absent, startup succeeds
and `get_job_service` raises a safe 503 if requested. Invalid supplied URL or
application settings cause startup to fail with `Invalid application configuration.`
without including the original validation details. An unreachable database does
not prevent startup, since no connection is attempted. `/health` remains HTTP 200
with exactly `{"status":"ok"}` independent of database availability; it is a
liveness check, not a database readiness check.

`LLM_EVAL_SEMANTIC_ENABLED` is a boolean server setting, **false by default**.
It is stored on application state and is independent of evaluator selection.
Enabling it loads no inference library/model and performs no inference or download.
The submission endpoint enforces this flag. Enabling it permits semantic job
records but does not enable execution.
It does not verify that dependencies or approved model artifacts are available.

`api/dependencies.py` resolves the lifespan-owned service without sharing a live
SQLAlchemy session. Synchronous database handlers use normal `def`
(or explicitly offload an entire synchronous operation); calling synchronous SQL
from an `async def` handler would block the event loop. Dependency injection means
a route asks for a service rather than constructing it, allowing tests to replace
it through `app.dependency_overrides[get_job_service]`.

`api/errors.py` registers centralized responses using `ErrorResponse`:

| Failure | Status | Public code |
| --- | --- | --- |
| Request validation | 422 | `validation_error` |
| Idempotency conflict | 409 | `idempotency_conflict` |
| Missing configured service, pool checkout timeout, recognized connection availability failure | 503 | `service_unavailable` |
| Unexpected error, programming/integrity failure, unclassified database failure | 500 | `internal_error` |

Validation output deliberately omits per-field input/context to avoid echoing
prompts or secrets. Recognized database availability errors include invalidated
connections and psycopg operational failures with no SQLSTATE, connection-class
SQLSTATEs, connection capacity exhaustion, or server shutdown/not-ready states.
Other operational errors are not automatically called outages. Responses use fixed
messages and `Cache-Control: no-store`; they never serialize SQL or exception text.
Application diagnostics record only exception class names, not request bodies,
URLs, parameters, or tracebacks. Server-level exception logging is a separate
operational concern: restrict access to those logs and do not expose debug mode
or enable sensitive SQL/request logging. The public schema itself does not redact
arbitrary messages supplied by other code.

Unit tests add temporary test-only routes and inject mocked resources; production
OpenAPI contains `/health` and the three evaluation operations. TestClient must be used as a context manager
to run lifespan. Startup creates no connection and performs no migrations, Redis
delivery, or model execution. Task 7 adds no runtime dependency or schema change.

## Persistent submission endpoint (Task 7C)

Task 7C supersedes the earlier route-planning notes: **POST `/evaluations` is now
implemented** and documented in OpenAPI; Task 7D adds GET status/result endpoints. No inference, model loading, Redis publication, or worker execution
occurs during submission. Newly created jobs remain queued until future workers
exist; this endpoint does not schedule automatic processing.

Run the application with a valid `LLM_EVAL_DATABASE_URL` targeting your already
migrated development database. Supply private settings through the environment;
do not paste connection URLs into command examples or logs. `/health` continues
to work without database configuration; submission then returns sanitized 503.

Example request against an explicitly started local application:

```sh
curl -i -X POST http://127.0.0.1:8000/evaluations \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: cache-example-1' \
  -d '{"prompt":"How does caching reduce database load?","response":"It reuses stored query results.","metrics":["relevance"]}'
```

Illustrative response (IDs/timestamps are generated by persistence):

```http
HTTP/1.1 202 Accepted
Location: /evaluations/12345678-1234-4234-8234-123456789abc/status
Cache-Control: no-store
Content-Type: application/json

{"job_id":"12345678-1234-4234-8234-123456789abc","status":"queued","submitted_at":"2026-11-15T20:00:00Z"}
```

The Location value identifies the implemented status resource. The acknowledgement reports the persisted ID, actual
current status, and original submission timestamp. The synchronous handler calls
`JobService.create()` in FastAPI's thread pool. That service commits before
returning, so 202 is returned only after successful persistence, not before commit.
202 means accepted for later processing, not that an evaluation ran or succeeded.

`evaluator` defaults to `jaccard`. An explicit `sentence_embedding` selection is
rejected with 503 unless `LLM_EVAL_SEMANTIC_ENABLED=true`. Even when enabled,
submission only persists the pinned evaluator snapshot; it never checks/loads
weights or runs inference. Only relevance is accepted. Unsupported metrics,
evaluator names, fields, or malformed inputs produce sanitized 422 responses.

The optional `Idempotency-Key` must be one header value containing 1–128 characters
and at least one non-whitespace character. It is preserved exactly and is
case-sensitive; duplicate header values are rejected. Matching retries reuse the
existing persisted job and return 202 with its actual status, including processing,
completed, or failed. Different request/evaluator content under the same key
returns 409. Without a key, each submission creates a new job. Keys remain
**globally scoped** until authentication and tenant ownership are implemented.
If a client cannot tell whether a commit succeeded, retry with the same key.

Missing database configuration or recognized database availability failures return
503; unexpected internal failures return 500. Error handling uses fixed public
messages without prompts, credentials, SQL, or tracebacks. These responses do not
include a successful-submission Location header. The route does not expose
lifecycle transitions or state versions for clients to modify.

Task 7C API tests inject mocked services and prohibit database/model operations.
They validate HTTP mapping, selection/gating, replay acknowledgements, header
rules, failure responses, and off-event-loop execution. They do not independently
prove HTTP-to-PostgreSQL integration; the subsequent Task 7E run below supplies
that separate verification. PostgreSQL integration tests remain opt-in.

## Job status and result retrieval (Task 7D)

Task 7D implements both GET routes, superseding the earlier notes that these were
planned only. `POST /evaluations` and `/health` retain their existing behavior.
These synchronous handlers read through the existing JobService in FastAPI's
thread pool. GET does not claim, complete, fail, or otherwise change a job, and
retrieval performs no inference or queue delivery.

Using the UUID returned by POST:

```sh
curl -i http://127.0.0.1:8000/evaluations/12345678-1234-4234-8234-123456789abc/status
curl -i http://127.0.0.1:8000/evaluations/12345678-1234-4234-8234-123456789abc
```

| Endpoint / job state | HTTP status | Response model |
| --- | --- | --- |
| Status endpoint, any existing state | 200 | `EvaluationStatusResponse` |
| Result endpoint, queued or processing | 202 | `EvaluationStatusResponse` |
| Result endpoint, completed | 200 | Stored `EvaluationResultResponse` |
| Result endpoint, failed | 200 | Terminal `EvaluationResultResponse`, sanitized error, measurements null |
| Either endpoint, unknown valid UUID | 404 | Public error envelope |
| Either endpoint, malformed UUID | 422 | Sanitized validation error |
| Database unavailable | 503 | Public error envelope |
| Unexpected failure / inconsistent completed outcome | 500 | Public error envelope |

Illustrative queued response (200 from status; 202 from result):

```json
{
  "job_id": "12345678-1234-4234-8234-123456789abc",
  "status": "queued",
  "submitted_at": "2026-11-15T20:00:00Z",
  "started_at": null,
  "finished_at": null,
  "error": null
}
```

Processing includes a start timestamp and no finish. Pending result responses
contain lifecycle fields only, with no invented measurement fields. Newly
submitted jobs remain queued until workers exist; polling does not execute them.
The separate status route supports lightweight lifecycle polling without fetching
stored evaluation measurements.

Completed results include stored scores, evaluator metadata, timestamps, and any
available latency/token/cost measurements. Missing optional values remain null;
actual zero values remain zero. A completed job with no result is an internal
consistency error (500), not a pending result. A status observed just before a
concurrent transition is a valid snapshot; a later poll may show the newer state.

Failed retrieval explicitly returns `status: "failed"`, lifecycle timestamps,
and an allowlisted public error code/message. Stored free-text error messages are
not echoed. Unknown/missing failure codes fall back to a generic evaluation-failed
message. All score, latency, token, and cost fields remain null; no failed-job
result row is read or created. HTTP 200 means the failed outcome was successfully
retrieved, not that evaluation succeeded. Failed-response metadata remains null
because no executed evaluator provenance is asserted.

Status/result responses use `Cache-Control: no-store`. Response models omit
prompts, response text, state versions, configuration snapshots, SQL, and internal
exceptions. OpenAPI documents separate 200 terminal-result and 202 pending-status
schemas. Database-independent API tests inject services and prohibit inference
and real database calls; Task 7E below separately verifies HTTP-to-PostgreSQL
behavior. Redis, workers, authentication, and automatic processing are
still absent.

## Verified PostgreSQL-backed API tests (Task 7E)

Final PostgreSQL-enabled verification passed **324 tests, zero failures, zero
skips**: 297 database-independent cases, 12 persistence integration cases, and
**15 HTTP integration cases**. This is local verification, not CI or a load test.

The new `tests/integration/test_evaluation_api.py` runs FastAPI TestClient through
the real application lifespan, engine, JobService, and PostgreSQL transaction
path. It does not override the job-service dependency. `tests/integration/conftest.py`
shares strict database safety checks with the persistence suite: only the explicit
`LLM_EVAL_INTEGRATION_DATABASE_URL` targeting localhost port 55432 and database
`llm_eval_test` is accepted, without query overrides. The connected database,
exact expected public table names, revision `0001_evaluation_schema`, and empty
job/result tables are checked before any test writes. The fixture performs no
migration, database creation, table reset, or development-data cleanup.

Before running, verify the approved Compose service is healthy, private `.env.test`
is mode 0600 and Git-ignored, and the test database is already migrated and contains
no unexpected records. Do not substitute the development database or reset data
to make these checks pass. Run with secrets supplied only through subprocess
environment variables, not command-line arguments:

```sh
.venv/bin/python - <<'PY'
import os
import subprocess
from dotenv import dotenv_values

env = os.environ.copy()
env["LLM_EVAL_INTEGRATION_DATABASE_URL"] = dotenv_values(
    ".env.test", interpolate=False
)["LLM_EVAL_DATABASE_URL"]
subprocess.run([".venv/bin/python", "-m", "pytest", "-q"], env=env, check=True)
PY
```

To run only HTTP integration cases, append
`tests/integration/test_evaluation_api.py` to the pytest arguments. Without the
integration URL, all 27 PostgreSQL integration cases skip and unit tests remain
independent of PostgreSQL/Docker. TestClient is used as a context manager so
application startup and shutdown run.

Verified API behavior includes committed submission acknowledgements with stored
UUID/status/timestamp, queued status, pending results, completed scores and
metadata, NULL-versus-zero preservation, failed outcomes without result rows,
idempotent replay (including completed jobs), conflicts, invalid input/IDs,
unknown IDs, semantic gating, OpenAPI models, and unchanged health behavior.
Internal services prepare terminal states; no public testing endpoints exist.
Model loading and both evaluators' scoring calls are prohibited by test guards,
even when semantic submission is explicitly enabled.

Two barrier-synchronized concurrent HTTP submissions with the same key both
returned 202 with identical job acknowledgements; PostgreSQL contained exactly
one matching job. This verifies the tested two-client scenario, not throughput
or general distributed reliability.

The database-unavailability case injects a psycopg connection failure at the
application engine boundary after disposing only that test client's pool. It
verifies a sanitized 503 and no success Location header while `/health` remains
available. It is fault injection, not an actual PostgreSQL outage experiment;
no container is stopped or modified.

Each HTTP test records its generated idempotency keys before sending requests,
then deletes only matching test-owned jobs after TestClient shutdown. Foreign-key
cascade cleans their results, including when a committed submission's response
fails. The shared fixture also verifies no job/result rows remain after the suite.
Final checks confirmed zero test job/result records and unchanged development
schema/data fingerprints; private content and credentials were not printed.

The first run had one assertion failure: the test used the prompt “different”
and incorrectly treated that word in the fixed public conflict message as leaked
input. A unique private-input marker corrected the assertion; no application bug
or production-code correction was required. Final Ruff lint/format, dependency,
and whitespace checks passed. Pip's disabled-cache permission warning was nonblocking.

Remaining limitations: no Redis delivery, workers/recovery, automatic execution,
authentication/tenant ownership, or outbox. Idempotency keys are globally scoped.
Passing HTTP/database tests does not establish deployment security, outage recovery,
load capacity, or exactly-once queue processing.

## Transactional outbox foundation (Task 8B)

**Migration `0002_outbox_execution` was subsequently applied to both local
databases in a separately approved controlled run. All 344 tests passed, including
36 PostgreSQL integration cases.** Both live schemas matched ORM metadata, original
development data was preserved, and test-owned records were cleaned up. A private
pre-migration backup was validated. No historical queued jobs required backfill,
and no historical events or attempts were created. Fresh environments still need
an explicitly reviewed migration step; application startup does not migrate.

A transactional outbox stores a job's delivery intent in PostgreSQL together with
the job itself. `JobService.create()` now flushes the new job's initial event in
the same session/transaction and commits before returning. An outbox write failure
rolls back both inserts. Matching idempotent replays return the existing job and
create no event; conflicting keys still raise a conflict. HTTP contracts remain
unchanged after the schema is migrated. No Redis publication or processing occurs.

### Schema additions

| Table | New foundation |
| --- | --- |
| `evaluation_jobs` | `attempt_count` (default 0), `delivery_generation` (default 1), nullable `next_attempt_at`, `claim_token`, `worker_id`, and `lease_expires_at` |
| `evaluation_outbox` | UUID event ID, cascading job FK, generation, fixed event type/schema version, database-clock creation/availability times, optional publication time, publication attempt count, optional dispatcher token/ID/lease, sanitized error-code slot |
| `evaluation_attempts` | UUID attempt ID, cascading job FK, positive attempt/generation numbers, unique claim token, worker ID, processing/completed/failed/abandoned outcome, database-clock start/heartbeat times, optional finish and sanitized error-code slot |

Outbox uniqueness on `(job_id, delivery_generation)` prevents two logical delivery
events for the same scheduling generation. An initial submission uses generation 1;
future intentional retries will increment the generation transactionally. Broker
publication retries must reuse that same event identity/generation rather than
invent a new evaluation attempt. Delivery generation and attempt count have
different meanings: transport duplication is not another execution claim.

Attempt history is separate from the one final evaluation result. It records
worker activity and failures without storing partial scores or sensitive prompts.
Neither new table has an arbitrary payload, prompt, response, context, or executable
configuration column. Workers must later retrieve validated inputs/configuration
from the authoritative job. Error-code constraints validate syntax, not semantic
sanitization; future services must allowlist codes and avoid sensitive identifiers.

Named checks cover positive generations/attempt numbers, nonnegative counters,
finite ordered timestamps, attempt outcome shape, nonblank worker IDs, and paired
lease fields. Job lease fields must be all null, or all present on a processing
job; next-attempt time is nullable and allowed only for queued jobs. Legacy
processing jobs without leases remain valid. Current service transitions remain
unchanged; lease ownership, heartbeats, retries, claim-time counters, and attempt
creation are **not enforced/implemented yet**. No historical attempt activity is
fabricated. Future worker operations must update these fields atomically and
check tokens/versions/expiry before terminal writes; the schema alone cannot
provide those concurrency guarantees.

Indexes support due unpublished events, published-event reconciliation, and
processing jobs with lease expirations. Unique job/generation and job/attempt
indexes also cover each new child table's job FK access. Existing result
relationships, lifecycle state constraints, and terminal-state immutability in
services are preserved. Cross-table generation/attempt/current-lease consistency
remains a future service responsibility, not a row-level CHECK guarantee.

### Migration review and existing jobs

Revision 0002 follows the unchanged `0001_evaluation_schema`. It adds six job
columns, four job checks, a lease index, and the two new tables with their
constraints/indexes. It contains no application-data INSERT, UPDATE, publication,
or historical backfill. New constant column defaults become visible on existing
rows when migration is eventually applied; no historical events or attempts are
created. PostgreSQL ALTER operations and constraint validation still acquire locks,
so review application timing even though the changes are additive.

Offline review commands (no database URL/connection required):

```sh
.venv/bin/alembic upgrade 0001_evaluation_schema:0002_outbox_execution --sql
.venv/bin/alembic downgrade 0002_outbox_execution:0001_evaluation_schema --sql
```

The downgrade removes the new tables/history and fields; it is a destructive
rollback, not a recommended data-preserving recovery procedure. It was inspected
offline only. Initial migration 0001 remains byte-for-byte unchanged.

Historical queued jobs need a later separately approved, repeatable backfill.
That operation should select eligible queued jobs without an outbox event and
insert the initial event transactionally, protected by job/generation uniqueness
and concurrency checks. Terminal jobs must not be scheduled. Replaying an old
idempotency key deliberately does not create an event for an existing historical
job. No automatic startup or migration backfill is included.

Future retry scheduling will invalidate the old token, record the attempt outcome,
return processing to queued, set the next eligible time, increment state/version
and generation, and insert the next event in one short transaction. Current
queued timestamp rules require clearing current start/finish timestamps; prior
attempt history will preserve those times. That behavior requires future service
implementation and tests; it is not present in Task 8B.

### Verification scope

Database-independent tests exercise same-session event creation, rollback paths,
replays, ORM constraints/defaults, frozen migration 0001, and offline migration
shape. DDL tests compare CREATE plus ALTER operations across the migration chain
with all four ORM tables and check expected indexes. Offline SQL generation does
not establish live PostgreSQL constraint behavior or lock duration.

Nine new PostgreSQL integration cases are prepared for atomic commit, rollback
after event flush, replay/conflict, concurrent matching creation, unique generation,
foreign keys for both child tables, and positive generations. Existing HTTP and
persistence integration tests remain prepared. The shared fixture now requires
revision 0002 and all four empty application tables; it skips safely at revision
0001 without applying migrations or deleting records. All 36 PostgreSQL
integration cases subsequently passed after approved migration. Prior Task 7's
324-pass result documents its earlier revision; the new revision passed 344 tests.
Database-independent tests continue without PostgreSQL or Docker.

Redis, dispatchers, workers, automatic retry/lease recovery, historical backfill,
and queue publication remain unimplemented. New jobs and their initial events
remain queued/unpublished; no automatic evaluation occurs.

Initial offline Task 8B verification: **308 database-independent tests passed;
36 PostgreSQL integration cases skipped/pending**. The subsequent approved live
verification passed **344 tests without failures or skips**. Ruff lint and formatting (46 files), dependency,
and whitespace checks passed. Initial revision inspection and SQL rendering were offline/read-only; subsequent
approved upgrades reached 0002 on both databases. Migration 0001's SHA-256 remained
unchanged. Existing data was preserved; no historical jobs were scheduled.

## Redis environment configuration (Task 8C — startup pending approval)

Task 8C configures Redis only. No Redis image has been pulled, no service started,
no stream/group created, and no evaluation event published. PostgreSQL remains
the authoritative source of jobs, results, attempts, and delivery intent. The
existing unrelated Kubernetes Redis is not used or modified.

### Image, resources, and persistence

Both Compose files pin the official image `redis:8.10.3-alpine3.23` to the verified
multi-platform index digest:

```text
sha256:7958cfbb9d152f87dadfbc89f1b0b15938f0b81ff8982feb327476f4911935c3
```

Registry metadata includes native linux/arm64 manifest
`sha256:59a18e562bbc0397a0e62217538c915e8df0bc7dd8aa7a5ae9247085794ae01e`.
Manifest inspection does not pull image layers or verify runtime behavior.

| Configuration | Development | Isolated tests |
| --- | --- | --- |
| Compose file | `compose.yaml` | `compose.redis-test.yaml` (standalone) |
| Project | `llm-eval-dev` | `llm-eval-redis-test` |
| Host endpoint | `127.0.0.1:56379` | `127.0.0.1:56380` |
| Persistent volume | `llm-eval-dev_redis_data` | `llm-eval-redis-test_redis_data` |
| Private authentication file | `.redis.dev.conf` | `.redis.test.conf` |
| Redis maxmemory | 128 MiB | 64 MiB |
| Container memory limit | 512 MiB | 256 MiB |
| CPU limit | 0.5 CPU | 0.5 CPU |

Volumes/networks are project-scoped and there is no fixed global container name.
The test project contains Redis only; never merge its Compose file into the dev
project or override its project name to the development project. Future database
integration must still target `llm_eval_test`. Separate Redis processes, networks,
volumes, ports, and passwords provide isolation rather than Redis DB-number reuse.

`docker/redis/redis.conf` enables AOF, `appendfsync everysec`, and `noeviction`;
RDB snapshot scheduling is disabled. `noeviction` rejects memory-growing writes
instead of silently evicting queued data. Future dispatchers must keep delivery
intent in PostgreSQL and back off on rejection, not discard messages. No TTL,
stream trimming, or cache eviction is configured for queue keys.

Maxmemory is not a total process memory cap. Container headroom allows allocator,
AOF buffers, and rewrite activity, but does not guarantee protection from OOM.
Both services together add configured ceilings of 768 MiB and one CPU, allocated
on demand. Image layers are shared; data volumes are separate. AOF/log storage
uses disk; AOF growth is not capped by the memory limits. Logs rotate at 10 MiB
with three files per service. Shared memory is 16 MiB per container.

AOF every-second synchronization can lose recent writes after a crash and does
not provide exactly-once delivery. PostgreSQL outbox reconciliation remains
necessary. Named volumes preserve AOF files across ordinary container recreation;
restart durability has not yet been tested for these services. See
[Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
and [memory policies](https://redis.io/docs/latest/reference/eviction/).

### Private authentication preparation

No Redis credentials have been generated during configuration. The source files
are ignored by `.gitignore`; do not commit or print them. Generate independent
64-hex-character secrets without shell arguments or output, refusing to overwrite
existing files:

```sh
.venv/bin/python - <<'PY'
import os
import secrets
from pathlib import Path

paths = [Path(".redis.dev.conf"), Path(".redis.test.conf")]
if any(path.exists() for path in paths):
    raise SystemExit("Private Redis files already exist; inspect privately, do not overwrite.")
for path in paths:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write("requirepass " + secrets.token_hex(32) + "\n")
print("Private Redis configuration created; no credentials displayed.")
PY
```

Each file contains exactly one `requirepass` directive. Compose mounts the selected
file as `/run/secrets/redis_auth`; optional path overrides are
`LLM_EVAL_REDIS_AUTH_FILE` and `LLM_EVAL_REDIS_TEST_AUTH_FILE` respectively. These
are file paths, not passwords. Keep credentials out of Redis URLs, CLI arguments,
resolved credential output, and source files.

`docker/redis/start.sh` validates the private file format without printing its
contents, copies it into mode-0600 shared memory owned by the image's Redis user,
then delegates startup/privilege dropping to the official image entrypoint. This
avoids depending on host mode-0600 bind-mounted files being readable by a different
container UID. The mounted public Redis configuration includes that private file.
Only the setup step runs as root; the official entrypoint runs Redis as its Redis
user. This behavior still needs runtime verification after startup approval.

The health check reads the mounted secret into the `REDISCLI_AUTH` environment
for `redis-cli` and requires exactly PONG. It does not put the password in argv or
print it. Docker/host administrators can still inspect container secrets and
process environments. This is a local development password configuration, not
production ACL/TLS or least-privilege role design.

### Validated configuration and proposed startup

Configuration-only commands already passed without creating services:

```sh
docker compose --env-file .env.postgres.example -p llm-eval-dev -f compose.yaml config --quiet
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml config --quiet
sh -n docker/redis/start.sh
```

PostgreSQL service and volume configuration match the previous configuration
exactly. Before startup, recheck private-file permissions, Git exclusion, port
availability, project-name collisions, Docker resources, and existing workloads.
The successful config check validates Compose structure; it does not prove private
files exist, image execution, authentication, or Redis configuration parsing.

**Only after explicit approval**, private credential preparation, and a successful
preflight, the exact proposed development commands are:

```sh
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml config --quiet
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml pull redis
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml up -d --no-deps --wait --wait-timeout 90 --pull never redis
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml ps redis
```

Only Redis is selected; PostgreSQL is not recreated or restarted. If test Redis
startup is also approved, use its distinct project:

```sh
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml config --quiet
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml pull redis
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml up -d --no-deps --wait --wait-timeout 90 --pull never redis
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml ps redis
```

The explicit pull uses the pinned image; startup cannot silently pull another
image. Post-start verification should check authenticated PONG, effective memory
and AOF settings, actual usage, volume mounts, localhost bindings, isolation, and
unchanged unrelated containers. No application jobs should be published.

### Shutdown, cleanup, and future Streams usage

Later, stop only the intended service:

```sh
docker compose --env-file .env.postgres -p llm-eval-dev -f compose.yaml stop redis
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml stop redis
```

For test-container/network teardown only, after confirming project ownership:

```sh
docker compose -p llm-eval-redis-test -f compose.redis-test.yaml down
```

Ordinary teardown preserves the named test volume; stopping Redis preserves its
data. Do not use volume-removal flags, Docker prune, or FLUSHALL. Do not use dev
project-wide `down` merely to stop Redis, because it would also stop PostgreSQL.
Future tests should use generated key namespaces and remove only their own keys
in the isolated test instance. No stream cleanup is needed yet because none exist.

Future dispatchers will XADD identifier-only outbox messages. Workers in one
consumer group will use XREADGROUP, fetch input from PostgreSQL, persist outcomes,
and then XACK. Pending delivery recovery must check PostgreSQL lease/version
ownership; Redis delivery ownership alone does not authorize execution. Stream
retention/backpressure and outbox reconciliation need implementation before
production use. No dispatcher, worker, Redis client dependency, automatic group
creation, or application Redis setting is introduced by Task 8C.

Configuration preflight observed Docker capacity of 10 vCPUs and 7.75 GiB RAM,
with approximately 5.89 GiB available in the Docker VM and low load at the sample
time. Six visible containers included the dedicated PostgreSQL service and five
unrelated Kubernetes workloads. Ports 56379/56380 were available; recheck before
startup because availability and resource use can change. No container IDs, start
times, restart counts, or volume names changed during configuration validation.

## Outbox dispatcher implementation (Task 8D.1)

Task 8D.1 adds an explicit **single-cycle** `OutboxDispatcher.dispatch_once()`
operation. It does not start a process, add a FastAPI hook, or publish any events
automatically. No dispatcher was executed against development jobs during this
task. Workers, inference, worker recovery, outbox reconciliation, retention, and
admission backpressure are still future work. The separate Task 8C Redis services
have already been started and smoke-tested under approval; older preparation
notes describe their configuration-stage state.

### Responsibilities and boundaries

- `dispatch/contracts.py`: frozen, identifier-only `EventEnvelope` and detached
  `ClaimedEvent` values. Extra fields, invalid UUIDs, nonpositive generations,
  and unsupported/noninteger schema versions are rejected.
- `persistence/outbox.py`: focused SQL for due claims, lease refresh, publication
  recording, and deferred retry. These functions never commit independently.
- `dispatch/publisher.py`: explicit synchronous redis-py client with bounded
  socket/connect timeouts, one connection, no implicit command retries, and
  sanitized publication errors. Construction creates no network connection.
- `dispatch/service.py`: transaction ownership, per-event coordination, jittered
  retry scheduling, and counts of claimed/published/deferred/lost claims.
- Unit tests use mocked persistence and Redis clients. Six additional gated
  PostgreSQL + isolated Redis tests are prepared, not executed in this task.

The new runtime dependency is redis-py (`redis`), pinned to 8.1.0 in both hashed
locks. Existing dependency pins are unchanged. It is a client library, not another
Redis server or a worker framework.

### Claim, publish, record

1. Select unpublished rows whose `available_at` is due and whose dispatcher lease
   is absent or expired. Order by availability and event UUID, limit the batch,
   and use PostgreSQL `FOR UPDATE SKIP LOCKED`.
2. Assign a fresh token per event, dispatcher identity, database-clock lease
   expiration, and incremented publication-attempt count. Commit the batch and
   close the session before proceeding.
3. Before each event's network operation, refresh its still-valid lease in another
   short transaction. If its token/lease no longer matches, skip publication and
   report a lost claim. An expired lease is never resurrected by refresh.
4. Call Redis XADD **outside all database sessions and transactions**, without
   trimming the stream. Require a confirmed Redis stream entry ID.
5. Record publication with a conditional update requiring the event ID, matching
   token/dispatcher identity, unexpired lease, and unpublished state. Set
   `published_at` from the database clock and clear lease/error fields.

SKIP LOCKED lets competing dispatchers work on different rows instead of waiting
for each other's locks. A lease is temporary ownership that allows abandoned
claims to be recovered. A new claim after expiry always gets a new token; stale
owners cannot mark publication or change retry scheduling.

All values passed between transactions are detached scalar snapshots. Redis I/O
never holds a SQLAlchemy session or row lock. Lease refresh handles later events
in slow batches; if scheduling delays or Redis calls outlast a lease, publication
may be duplicated, but a stale token cannot record success.

### Redis message format

Future stream name defaults to `llm-eval:evaluations:v1`. XADD fields are strings:

```json
{
  "event_id": "12345678-1234-4234-8234-123456789abc",
  "job_id": "12345678-1234-4234-8234-123456789abd",
  "delivery_generation": "1",
  "schema_version": "1"
}
```

Messages contain no prompts, responses, evaluator/model configuration, passwords,
paths, or executable instructions. Future workers fetch authoritative inputs and
configuration from PostgreSQL. The dispatcher does not change job status, create
attempt records, execute evaluators, create consumer groups, or acknowledge work
on behalf of future workers.

### Failure, uncertainty, and duplicate publication

On Redis failure or an invalid/missing acceptance response, conditionally release
the claim and record a safe `redis_publication_failed` code plus a new
`available_at`. Retry delay uses full jitter:

```text
uniform(0, min(retry_cap_seconds,
               retry_base_seconds * 2 ** (publication_attempt - 1)))
```

The exponent is bounded internally to avoid huge arithmetic after extended
outages. Defaults are a 2-second base and 60-second cap. Redis never receives
raw exception text; errors are not logged with connection strings or credentials.
Transport errors, authentication/configuration problems, and memory write
rejections remain retryable here rather than discarding delivery intent. Operator
alerting and classification of persistent configuration failures are future work.
There is no automatic maximum-attempt discard or dead-letter cutoff in this
increment; the **delay and per-cycle workload** are bounded.

If Redis accepts XADD but its response is lost, retry may append another stream
entry with the same event identity. If PostgreSQL publication recording fails
after acceptance, the exception propagates and the committed lease eventually
expires. Other claimed batch rows also remain recoverable on lease expiry. The
caller must handle infrastructure failures safely; no misleading success report
is returned after a failed database commit.

These are **at-least-once publication semantics**, not exactly-once transport or
execution. Future workers must deduplicate/fence through PostgreSQL job state and
leases. Redis acceptance is not proof of execution or survival of a future Redis
storage failure. This increment only selects unpublished events; reconciliation
for published-but-lost delivery remains a required future component.

### Configuration and future process

`DispatcherSettings` validates identity (1–128 nonblank characters), batch size
(1–100, default 10), lease duration (5–300 seconds, default 30), and bounded retry
parameters. `RedisSettings` takes an explicit secret password, host/port, connect
timeout (default 2 seconds), and command timeout (default 3 seconds). Timeouts must
be positive, finite, and at most 30 seconds. Stream names are bounded and validated.
No settings file is automatically read and no client/engine is globally created.
Keep private passwords out of command arguments, URLs, logs, and source files.

A future independent runner should explicitly construct its own database engine,
session factory, publisher, and dispatcher, repeatedly invoke bounded cycles with
idle/error delays, respond to termination, and close the publisher/engine during
shutdown. Tune lease duration above expected network timeouts plus scheduling
headroom. A process can stall beyond any configured timeout, so fencing and
recovery remain necessary. This runner is **not implemented or started yet**;
FastAPI request handlers remain unrelated to dispatcher scheduling.

### Verification and prepared integration

Task 8D.1 initially passed **352 database-independent tests** with all **42
integration cases skipped/not executed**: 36 existing PostgreSQL cases plus six
new dispatcher cases. Task 8D.2 subsequently verified all 394 cases below. Ruff lint/format, dependency checks, and whitespace checks are required for
this increment; no live dispatcher reliability claim follows from mocked tests.

New unit coverage includes identifier-only envelope validation, bounded ordered
SKIP LOCKED SQL, unique lease tokens, expired claims, conditional writes,
transaction closure before network publication, successful recording, Redis
failures, uncertain acceptance/duplicate identity, database failure after XADD,
and bounded exponential jitter. Existing HTTP, evaluator, and submission tests
remain passing. No migration or database-model change was needed for dispatch.

Prepared tests in `tests/integration/test_dispatcher.py` require separate approval
and `LLM_EVAL_RUN_DISPATCHER_INTEGRATION=1`, the existing dedicated PostgreSQL
integration URL, and `LLM_EVAL_REDIS_INTEGRATION_PASSWORD` for **localhost port
56380 only**. They use random test streams/idempotency keys and clean up only
those records/keys. They never use FLUSHDB/FLUSHALL, the development Redis port,
or development jobs. Cases cover real XADD/recording without a checked-out SQL
connection, disjoint concurrent claims, retry recording, expired-token rejection,
response-loss duplicates, and database-failure duplicates. Task 8D.2 subsequently ran and verified them below.

## Verified dispatcher integration (Task 8D.2)

The six dispatcher integration tests passed against real PostgreSQL
`llm_eval_test` at `0002_outbox_execution` and authenticated isolated Redis on
`127.0.0.1:56380`. The complete enabled suite passed **394 tests, zero failures,
zero skips**: 352 database-independent cases plus 42 integration cases (15 HTTP,
12 persistence, nine outbox, and six dispatcher). Ruff lint/format (53 files),
dependency validation, and Git whitespace checks passed. These are local results,
not CI, throughput, or production outage/recovery guarantees.

### Verified behavior and test improvements

- New test jobs create one initial outbox event; a matching keyed replay creates
  no additional event. Real XADD publishes only the four documented identifiers.
  PostgreSQL records publication and releases the dispatcher token. A subsequent
  cycle claims nothing and does not append another confirmed event.
- Two dispatchers each claimed two of four events with disjoint IDs. A barrier
  held both claim transactions open simultaneously, exercising SKIP LOCKED under
  actual overlapping ownership rather than only sequential claims.
- At Redis publication entry, the SQLAlchemy pool had zero checked-out connections.
  A separate transaction acquired the outbox row with FOR UPDATE NOWAIT, released
  it, and then publication proceeded. No dispatcher database transaction or row
  lock was held during the network operation.
- An injected redis-py timeout exercised the real publisher error conversion and
  persisted a retry with the safe error code, released claim, and future due time.
  The test selected the jitter upper bound and verified a positive delay no greater
  than the initial two-second cap; an immediate cycle did not reclaim it.
- A test-expired lease was reclaimed with a new token. Old-token publication,
  deferral, and lease refresh all failed without overwriting the new owner.
- A real XADD followed by simulated response loss produced two stream entries
  carrying the same event identity after retry; PostgreSQL retained one logical
  event and recorded successful publication on the second attempt.
- A simulated database-recording failure after real XADD left the event unpublished
  and leased. After controlled lease expiration, retry succeeded, again producing
  duplicate transport entries without corrupting authoritative PostgreSQL state.

No dispatcher implementation defect or migration change was required. Existing
tests were strengthened to cover confirmed-event suppression, idempotent replay,
truly overlapping claims, lock availability, bounded retry timing, and stale-owner
refresh rejection. Test cleanup was also hardened to avoid deleting a stream if
an unexpected pre-existing namespace collision is detected before ownership.
Timeout, response-loss, and database-recording failures are injected at explicit
boundaries. Neither service was stopped; this is not a real outage or process-kill
recovery experiment.

### Reproducing the isolated run

Before another approved integration run, verify PostgreSQL and isolated test Redis
are healthy, the database has revision 0002 and empty application tables, and no
other process uses these test resources. Keep `.env.test` and `.redis.test.conf`
private, mode 0600, and Git-ignored. Test Redis uses its own project, volume,
password, and port; do not substitute development port 56379.

Supply credentials through a child environment without printing them or putting
them into command-line arguments:

```sh
.venv/bin/python - <<'PY'
import os
import re
import stat
import subprocess
from pathlib import Path
from dotenv import dotenv_values

for name in (".env.test", ".redis.test.conf"):
    assert stat.S_IMODE(Path(name).stat().st_mode) == 0o600
    subprocess.run(["git", "check-ignore", "-q", name], check=True)
match = re.fullmatch(r"requirepass ([a-f0-9]{64})\n",
                     Path(".redis.test.conf").read_text())
assert match, "Invalid private test Redis configuration"
env = os.environ.copy()
env.pop("LLM_EVAL_DATABASE_URL", None)
env["LLM_EVAL_INTEGRATION_DATABASE_URL"] = dotenv_values(
    ".env.test", interpolate=False
)["LLM_EVAL_DATABASE_URL"]
env["LLM_EVAL_REDIS_INTEGRATION_PASSWORD"] = match[1]
env["LLM_EVAL_RUN_DISPATCHER_INTEGRATION"] = "1"
subprocess.run([".venv/bin/python", "-m", "pytest", "-q"], env=env, check=True)
PY
```

For only the six dispatcher cases, add
`tests/integration/test_dispatcher.py` to the pytest arguments. Without explicit
opt-in, those cases skip. Tests construct random `llm-eval:test:dispatcher:<UUID>`
streams and test-owned job keys, invoke bounded cycles, and clean up only those
resources. There is no continuous dispatcher or worker process.

### Safety observations and remaining limitations

Read-only preflight fingerprints captured development PostgreSQL schema/data and
development Redis keys/values/expiry metadata without printing sensitive contents.
After the focused run and full suite, both fingerprints were unchanged. Test
cleanup left zero jobs, results, outbox events, attempts, and Redis keys. Test
schema fingerprints and existing container IDs/start times/restart counts also
remained unchanged. No development events were published and no unrelated records,
keys, volumes, or containers were deleted or reset.

The implementation still lacks a continuous supervised runner, alerting, published
message-loss reconciliation, admission backpressure, stream retention, consumer
workers, execution leases/recovery, and end-to-end asynchronous evaluation.
At-least-once publication requires future duplicate-safe workers. A Redis response
confirms acceptance, not durable execution or immunity to Redis storage loss.

## First Jaccard worker (Task 8E)

Task 8E implements a bounded `JaccardWorker.run_once()` operation. It does not start
a continuous worker or attach processing to FastAPI. No development job was
processed, no live worker cycle was executed, and no new migration or dependency
was needed. Existing HTTP and dispatcher behavior is preserved by the
DB-independent suite; live worker behavior awaits its separately approved tests.

### Responsibilities and execution flow

| Files | Responsibility |
| --- | --- |
| `worker/consumer.py` | Worker settings, bounded XREADGROUP consumption, strict identifier-only message parsing, explicit consumer-group creation, and safe XACK errors |
| `worker/service.py`, `worker/__init__.py` | One Jaccard-only processing cycle and outcome reporting; no process starts on import |
| `services/worker_jobs.py` | Authoritative event/generation validation and atomic job claim plus attempt creation |
| `persistence/executions.py` | Job row locking, event lookup, eligibility, and attempt start/finish SQL |
| `persistence/jobs.py`, `services/jobs.py` | Existing lifecycle operations extended with worker-token/lease fencing and transactional attempt finalization |
| `dispatch/publisher.py` | Shared explicit `build_redis_client()` factory preserving existing bounded publisher settings |
| `tests/test_worker.py` | Mocked consumer/database tests plus real local deterministic Jaccard scoring |
| `tests/integration/test_worker.py` | Eight prepared, gated PostgreSQL + isolated Redis cases; not executed yet |

A worker is an independent process that performs submitted work outside the API.
This increment provides its reusable processing operation, not a supervised runner:

1. A caller explicitly creates a bounded Redis client, session factory,
   WorkerJobService, RedisStreamConsumer, and JaccardWorker.
2. Explicit `ensure_group()` creates the dedicated consumer group with ID 0 and
   MKSTREAM, allowing existing backlog to be consumed. An existing group is safe.
   Construction/import alone creates no Redis group or connection.
3. `run_once()` reads at most one new delivery through XREADGROUP, validates it,
   then asks PostgreSQL to authorize execution.
4. The claim transaction locks the job row, validates the persisted outbox event,
   transitions an eligible queued job, records ownership, and inserts its attempt.
5. After commit/session closure, the existing EvaluationEngine and
   TokenOverlapEvaluator compute Jaccard relevance.
6. The existing JobService commits the completed state, result, and finished attempt
   atomically, requiring the current token/version and an unexpired lease.
7. Only after that durable outcome does the worker XACK the Redis delivery.

The default stream is `llm-eval:evaluations:v1` and dedicated group is
`llm-eval-jaccard-v1`. Independent workers use the **same group** and distinct
worker/consumer IDs so Redis distributes notifications. Separate groups each
receive their own copy of the stream. This first worker handles one delivery at a
time; it neither runs evaluators in HTTP handlers nor introduces concurrency
frameworks. Caller-owned clients/engines must be closed at process shutdown.

### Authoritative inputs, claims, and fencing

A Redis delivery must contain exactly event_id, job_id, delivery_generation, and
schema_version. Stream IDs and UUIDs are validated; generation is a positive
PostgreSQL INTEGER-range value and schema version is 1. Values are bounded; extra
prompt/model/configuration fields are rejected. Redis supplies identifiers only.

PostgreSQL must contain the matching outbox event ID, job ID, generation, schema
version, and event type. Its job generation must match before claiming. A matching
old event with a lower generation is obsolete; a future or mismatched event is not
authorized. The worker does not require `published_at` to be populated: XADD may
reach the worker before the dispatcher records publication, which is a valid race.

The job's saved request and evaluator snapshot are authoritative. Exact Jaccard
method/version with no model/pricing override is accepted; other snapshots,
including semantic selection, produce a sanitized unsupported-evaluator failure
without silently choosing Jaccard. Unsupported metrics similarly fail without
inference. Do not enable semantic submissions expecting this worker to execute
them. No semantic library/model is loaded or run by this implementation.

The job-row lock serializes competing claims. In the same short transaction,
queued becomes processing, state_version and attempt_count advance, a unique
claim token/worker ID and database-clock lease are stored, and one processing
attempt records the generation/token/start time. A due `next_attempt_at` is cleared
when leaving queued; this preserves the queued-only timestamp constraint without
implementing retry scheduling. Attempt heartbeat_at starts at its start time;
there is no heartbeat renewal yet.

Normal completion/failure checks status, state_version, claim token, lease
expiration, and absence of a result. It clears ownership, records database-clock
finish time, and finalizes the matching processing attempt in the same transaction.
A missing/stale attempt rolls back the entire outcome, including a result insert.
The old tokenless JobService completion/failure paths explicitly reject leased
worker-owned jobs; callers cannot bypass fencing by omitting a token.

No database session, transaction, row lock, or pooled connection remains open
during scoring. The default worker lease is 60 seconds (configurable 5–3600).
Settings bound XREADGROUP blocking to 1–1000 ms, default 500 ms. Use the shared
Redis client's finite timeouts and configure command timeout above the blocking
read interval. These are operational defaults, not measured deadline guarantees.

### Outcomes, duplicates, and acknowledgement ordering

| Condition | Behavior |
| --- | --- |
| New eligible Jaccard job | Claim and evaluate; atomically save result/attempt; then acknowledge |
| Already completed/failed, valid event | Verify result cardinality, then acknowledge without reevaluation |
| Valid superseded event generation | Acknowledge the durably obsolete notification without execution |
| Processing duplicate or not-yet-due job | Do not evaluate or acknowledge |
| Malformed/mismatched/missing event/job | Leave delivery pending; do not change job state |
| Unsupported evaluator/metric | Durably fail job and attempt with a fixed public error; then acknowledge |
| Scoring exception | Durably fail using a fixed public message; no raw exception persistence |
| Stale token/expired lease/state conflict | Do not finalize or acknowledge |
| Database operation/commit failure | Raise a sanitized WorkerDatabaseError and do not acknowledge |
| Redis acknowledgement failure | Preserve the committed outcome and report acknowledgement_failed |

Failed jobs receive no result row. Completed Jaccard results contain the actual
score, measured evaluator processing latency, and method/version metadata.
Faithfulness, token usage, and estimated cost remain null. No model/provider
measurements or queue latency are invented. Existing result validation continues
to reject unrequested scores or mismatched evaluator provenance.

Redis acknowledgement is not database persistence. A result can commit before
acknowledgement fails; later delivery must inspect durable state instead of running
Jaccard again. Redis ownership alone cannot authorize a second worker to finalize.
A successful XACK also does not delete stream history; retention is future work.

### Explicit limitations until Task 8F

There are **no automatic job retries, heartbeats, lease renewal, pending-message
reclaim, crash recovery, or continuous worker runner**. XREADGROUP reads new
messages (`>`), not the consumer's pending history. If a worker crashes after claim,
the job/attempt can remain processing after its lease expires. If acknowledgement
fails after commit, the completed delivery remains in the pending list. Malformed
or busy deliveries can also remain pending. Another call reading new messages does
not recover these entries. These cases require Task 8F; do not describe them as
self-healing or silently reset terminal jobs.

### Review and verification

Resumption preserved the unfinished local implementation and earlier outbox/Redis/
dispatcher changes. Review corrected one eligibility edge case: changing a due
queued job to processing must clear next_attempt_at, or the existing queued-only
CHECK would reject the claim. A regression assertion covers the update. Existing
terminal-state and dispatcher behavior remain covered by database-independent
tests. No database models or applied migrations were changed for Task 8E.

Worker unit coverage includes message validation, successful Jaccard scoring and
metadata, duplicates/unclaimable states, event/generation lookup, one claim/attempt,
unsupported snapshots/metrics, stale fencing, tokenless bypass rejection,
transaction closure during inference, attempt/result rollback, safe database
failures, group setup, and Redis acknowledgement failure. Integration verification
is deliberately pending; mocked tests and compiled SQL do not prove live worker
locking or transaction behavior.

The eight prepared integration cases require **separate approval**, the existing
isolated PostgreSQL test URL, test Redis credentials on port 56380, and explicit
`LLM_EVAL_RUN_WORKER_INTEGRATION=1`. They are skipped without the flag. They create
unique test streams/groups and idempotency keys and delete only their own resources.
They cover end-to-end Jaccard completion, duplicates, competing claims, unsupported
semantic snapshots without semantic inference, expired-token/tokenless rejection,
result-write rollback, acknowledgement failure, and unmatched events. They were subsequently strengthened and executed under Task 8E.2 below. Do not
reuse development jobs or dev Redis for these tests.

Final Task 8E verification: **397 database-independent tests passed; 50 integration
cases skipped**, comprising the 42 existing cases and eight prepared worker cases.
Ruff lint and formatting (60 files), dependency checks, and Git whitespace checks
passed. Worker/service imports also succeeded outside the repository with database
and Redis connection creation blocked. Pip's disabled-cache permission notice was
nonblocking. Those initial unit results did not verify live worker transactions/concurrency.
Task 8E.2 subsequently completed the approved isolated integration run below; no
production/development processing is claimed.

## Verified Jaccard worker integration (Task 8E.2)

The eight prepared worker cases passed on real PostgreSQL `llm_eval_test` at
`0002_outbox_execution` and authenticated isolated Redis at `127.0.0.1:56380`.
A ninth case now verifies the complete bounded HTTP-to-result flow. The final
integration-enabled suite passed **448 tests, zero failures, zero skips**:
397 database-independent cases plus 51 integration cases (15 HTTP, 12 persistence,
nine outbox, six dispatcher, and nine worker/end-to-end cases). Ruff lint/format
(60 files), dependency checks, and Git whitespace checks passed. Pip's disabled
cache-permission warning was nonblocking.

### Controlled end-to-end result

The test ran:

```text
POST /evaluations → committed PostgreSQL job/outbox → dispatch_once()
→ isolated Redis Stream → JaccardWorker.run_once()
→ committed PostgreSQL job/result/attempt → GET /evaluations/{job_id}
```

POST returned 202 with queued status; status retrieval showed queued and result
retrieval returned 202 before processing. Prompt `red blue` and response
`blue green` have token sets with intersection size 1 and union size 3.
Both the expected score and observed persisted relevance score were exactly
**0.3333333333333333**. After the bounded worker completed and acknowledged the
delivery, GET returned 200 with completed status, that score, and Jaccard
method/version metadata. A fresh database read matched the HTTP result.

A scoring guard permitted exactly one evaluation call during the worker phase;
HTTP submission/retrieval and dispatcher publication performed no scoring. Redis
messages contained exactly the four identifier fields, with no prompt, response,
evaluator configuration, or credentials. Semantic model loading and inference
were explicitly prohibited by fixture guards.

### Concurrency, transaction, and failure observations

- Before inference, a fresh database session observed a processing execution
  attempt and processing job. The dispatcher/worker pool had no checked-out
  connection, and another transaction immediately acquired the job row lock
  with FOR UPDATE NOWAIT. That transaction ended before Jaccard ran.
- Before XACK, fresh independent database reads saw completed job, stored result,
  and completed attempt. This checks commit visibility, not merely method order.
- Duplicate delivery did not rerun scoring or add another result/attempt.
- Barrier-synchronized competing claims produced one WorkerClaim and one busy
  decision. Competing finalizations using the winning claim produced exactly one
  successful finalizer and one LifecycleConflict, with one result and one attempt.
- Tokenless calls and a wrong token could not finalize the worker-owned job.
  Expiring the lease also prevented finalization; the job remained processing
  without a result, pending future Task 8F recovery.
- Unknown event IDs and mismatched delivery generations were neither claimed nor
  acknowledged. The corresponding job stayed queued.
- Unsupported semantic snapshots produced a sanitized failed outcome and no result,
  with no semantic inference or silent Jaccard fallback.
- An injected database write error after the completion transition rolled the
  transition/result finalization back. Job and attempt remained processing, no
  result appeared, and Redis retained its unacknowledged delivery.
- An injected redis-py XACK timeout was sanitized by the real consumer adapter.
  The committed completed result remained valid and the delivery stayed pending.

No worker implementation bug, schema modification, or migration correction was
needed. Tests were strengthened around transaction visibility, true finalization
competition, generation checks, duplicate cardinality, and transport/database error
boundaries. These faults are injected, not actual server outages or killed-process
recovery experiments. Automatic retries, heartbeats, lease renewal, pending-message
reclaim, and full crash recovery are still absent. Stuck processing jobs and
pending delivery recovery remain Task 8F work.

### Isolation and repeating the verified suite

Preflight verified healthy approved Compose services, exact test database/revision,
localhost Redis port 56380, private ignored mode-0600 credentials, and empty test
records/keys. Read-only development fingerprints were recorded without printing
row contents, key contents, or credentials. They matched after the focused and
full runs. Test cleanup left zero jobs, results, outbox events, attempts, and Redis
keys. Database schemas and existing container start times/restart counts were
unchanged. No continuous worker, development job processing, Redis flush, unrelated
record deletion, volume deletion, or container restart occurred.

Following the credential-safe Task 8D.2 subprocess instructions, additionally set
`env["LLM_EVAL_RUN_WORKER_INTEGRATION"] = "1"` before running pytest. Both dispatcher
and worker opt-in flags are required for the complete 448-case run with no skips.
To run just the nine worker/end-to-end cases, pass
`tests/integration/test_worker.py` to pytest. Use only the dedicated test database
and isolated Redis, and perform the same safe preflight before another approved
run. Test-owned random streams/groups and idempotency-key records are removed in
finally blocks, including when the HTTP response or worker finalization fails.

## Task 8F.1: worker heartbeats and bounded leases

A lease is a temporary right to finish an attempt, not a guarantee that its
worker is alive. A worker claim contains the job's state version, a unique
claim token, and an execution deadline. Claiming still increments the version
and creates an execution-attempt record in one transaction.

`WorkerJobService.heartbeat(claim, lease_seconds=60)` renews only a processing job
and processing attempt with the current token, unchanged state version, and an
unexpired lease. PostgreSQL's `clock_timestamp()` determines validity and renewal;
the worker's wall clock does not. The job lease and attempt's `heartbeat_at` change
in the same short transaction, using a new session per call. A failed check rolls
back both changes. A successful heartbeat does **not** increment `state_version`,
so completion can use the original claim. Terminal jobs cannot be renewed.

Heartbeat and finalization serialize on the job row, then the attempt row. A
heartbeat that wins the lock may finish before completion; one that follows
completion is rejected. Heartbeat SQL uses transaction-local one-second lock
and two-second statement timeouts to bound waits. No session or row lock spans
the evaluation itself; separate heartbeat transactions can briefly overlap it.

### Execution deadline and supervision

`WorkerJobService(..., execution_timeout_seconds=120)` sets the maximum attempt
duration (configurable from 5 to 3600 seconds). Its deadline is the PostgreSQL
start timestamp plus that duration. Both the initial lease and renewed leases
are capped at this deadline. Renewal also checks the persisted attempt start
against the service's configured limit, so a later caller-supplied deadline
cannot bypass it. Renewal cannot revive an expired lease. Completion and failure
retain their token, version, and live-lease checks.

`worker/heartbeat.py` supplies an explicit `HeartbeatController`, with default
10-second interval and 60-second renewal lease. Inject it with
`JaccardWorker(consumer, jobs, heartbeats=controller)`. The controller must share
the worker's job service, and its interval must be shorter than the initial
lease, renewal lease, and execution timeout.

The worker activates the controller for one claim and deactivates it before
acknowledgement, including on failure. An external bounded supervisor must call
`controller.tick()` while `worker.run_once()` executes in a separate execution
context. Each due tick performs at most one renewal; overlapping ticks are
serialized, the renewal count is finite, and lost claims or database errors stop
renewal. Construction starts no thread, scheduler, daemon, or database connection.
There is no automatic heartbeat loop or new executable worker process in this
milestone. Unit tests demonstrate concurrent supervision with an explicitly
joined test executor and event synchronization.

The deadline is carried by the immutable claim and checked against the persisted
attempt start; no deadline column or migration was added. A future restart-safe
recovery policy must define how per-attempt execution limits persist across
processes and configuration changes. Legacy claims without a deadline cannot
renew. Deadline enforcement fences database finalization; it does not forcibly
terminate hung evaluation code. Automatic retries, abandoned-job recovery,
pending-message reclaim, cancellation, and a production supervisor remain deferred.

### Heartbeat verification

Database-independent tests cover renewal transaction boundaries, rollback,
state-version preservation, token/status/lease SQL guards, database heartbeat
timestamps, deadline caps, invalid durations, and bounded supervision during
evaluation. Initially, eight PostgreSQL cases were prepared in
`tests/integration/test_heartbeat.py`, covering real renewal, stale/expired/terminal
claims, deadline enforcement, and heartbeat-versus-completion concurrency.
They were not executed during the initial database-independent implementation.

Initial Task 8F.1 verification: **422 passed, 59 integration tests skipped**, including
the eight newly prepared heartbeat cases. Ruff lint, formatting, dependency
compatibility, Git whitespace, and package imports from outside the repository
passed. No database or Redis integration run was performed during that initial step.

After a separately approved test-resource preflight, those cases additionally
require `LLM_EVAL_RUN_HEARTBEAT_INTEGRATION=1` and the existing private
`LLM_EVAL_INTEGRATION_DATABASE_URL` targeting only `llm_eval_test`. Do not use the
development database. The fixture creates random test-owned jobs and deletes only
those jobs on exit, with cascading cleanup of their outbox events and attempts.

### Task 8F.1 PostgreSQL verification

The original eight heartbeat integration cases passed against the dedicated
`llm_eval_test` database at revision `0002_outbox_execution`. Coverage was then
strengthened to ten cases: both completion and failure race against heartbeat
using separate sessions and a barrier, and an injected attempt-write error checks
that an already-executed job lease update rolls back with the attempt heartbeat.
All ten cases passed. No application implementation or migration correction was
needed.

Valid renewal extended the lease without changing the state version, and the
original claim could still complete. Wrong tokens, expired leases, terminal jobs,
and expired execution deadlines were rejected. Initial and renewed leases stayed
within the execution deadline, including when a caller supplied a later deadline.
Concurrent terminal transitions left matching terminal job/attempt states, with
one result for completion and none for failure. A heartbeat can succeed before
finalization or be rejected afterward; neither outcome reopens the terminal job.

After renewal, the SQLAlchemy pool had zero checked-out connections and an
independent transaction could lock both job and attempt rows using `FOR UPDATE
NOWAIT`. The full suite also retains its worker inference transaction-isolation
checks. These observations verify lock release, not an inference-duration or
production heartbeat scheduling guarantee. A production supervisor is still
absent: callers must explicitly tick the bounded controller from another execution
context while evaluation runs. No automatic heartbeat loop was added.

Preflight checked healthy approved localhost-only services, private ignored
mode-0600 credentials, empty test resources, and matching database metadata.
After each run, test-owned jobs/results/outbox events/attempts and isolated Redis
keys were gone. Read-only development PostgreSQL schema/data and Redis key
fingerprints matched their before-state; container states were unchanged.

Final verification passed **483 tests with zero failures or skips**, including
61 integration cases (ten heartbeat, nine worker/end-to-end, six dispatcher,
nine outbox, twelve persistence, and fifteen HTTP cases). Ruff lint, Ruff format
check, dependency compatibility, and Git whitespace checks passed. Enable all
three integration opt-ins (dispatcher, worker, and heartbeat) alongside the
private test database URL and isolated Redis password for this complete suite.

## Task 8F.2: bounded abandoned-job recovery

`RecoveryService(sessions).recover_once()` performs one PostgreSQL-only recovery
batch; it starts no loop or process. A crashed worker may leave a job processing
without sending another heartbeat. Recovery considers only worker-owned processing
jobs whose lease has expired according to PostgreSQL's `clock_timestamp()`. Jobs
with live leases, terminal jobs, and legacy processing jobs without a worker claim
are left alone. This milestone does not retry ordinary failed evaluations.

`persistence/recovery.py` selects at most `RecoverySettings.batch_size` jobs
(default 20, range 1–100), oldest expired lease first, using `FOR UPDATE SKIP LOCKED`.
Competing callers skip locked jobs. Each transition also checks the current token,
state version, attempt count, delivery generation, expired lease, and absence of a
result. The matching processing attempt must exist with the expected worker,
number, generation, and token. Its terminal outcome becomes `abandoned`, with
`worker_lease_expired` and a database-clock finish timestamp. Attempt history and
original submission timestamps are preserved.

### Retry transaction and backoff

There are at most **three execution attempts, including the original**. After an
expired first or second attempt, recovery:

1. Increments the job's state version and delivery generation.
2. Returns the job to `queued`, clearing start/finish/error fields and current
   claim token, worker ID, and lease; attempt count remains unchanged until claim.
3. Sets `next_attempt_at` from the database clock plus a jittered delay.
4. Inserts one identifier-only outbox event for the new generation, with its
   `available_at` exactly equal to `next_attempt_at`.

All changes, including attempt abandonment and the outbox event, commit in one
transaction. An error or inconsistent attempt rolls back the entire bounded
batch; no partial report is returned. A malformed record therefore requires
operator investigation rather than silently skipping/discarding it. No Redis I/O,
model execution, or sleeping takes place inside this transaction. Transaction-local
one-second lock and two-second statement timeouts bound individual waits/work;
these are not a total batch-duration guarantee.

Retry delay uses full jitter:

```text
delay ~ Uniform(0, min(cap, base * 2 ** (attempt_count - 1)))
```

Defaults are base 5 seconds and cap 300 seconds, so the two possible retry delays
are 0–5 and 0–10 seconds. Settings permit tuning the base/cap from 1–3600 seconds,
with base no greater than cap. A zero draw permits immediate eligibility. Recovery
never sleeps until the due time. The existing dispatcher later publishes due
outbox events, and worker claims independently check `next_attempt_at`. Dispatcher
publication retries remain a separate policy and do not consume execution attempts.

A new delivery generation represents a new execution opportunity, not just a
redelivery of an old notification. Old-generation messages cannot claim the new
attempt. Clearing the old token and incrementing the version also prevents stale
workers from heartbeating, completing, or failing the recovered job. Repeated
recovery finds the job queued/terminal, and the existing unique `(job_id,
delivery_generation)` constraint provides an additional duplicate-event guard.

### Exhaustion and remaining limitations

When the third attempt's lease expires, recovery abandons that attempt, marks the
job permanently failed, increments its state version, and clears current ownership.
The job stores the fixed public-safe `execution_attempts_exhausted` message; no
result row or further delivery event is created. The existing HTTP error allowlist
currently maps that new code to its generic sanitized evaluation-failed response.
The failed job and attempt history serve as a database-backed logical dead-letter
record. No Redis dead-letter stream or automatic replay is implemented.

This does not reclaim Redis pending entries, cancel hung inference, supervise
workers/heartbeats, or start a continuous recovery scheduler. Old pending messages
can remain in Redis even after a database retry is scheduled. A restarted worker's
execution-deadline policy still needs the previously documented persistence design.
No migration or schema change was needed. Historical queued jobs without an outbox
still require a separate explicit backfill; this operation does not schedule them.

### Recovery test scope

Database-independent tests exercise bounded selection SQL, PostgreSQL-clock expiry,
claim/version fencing, retry policy and delay bounds, state clearing, generation
increments, exhaustion, attempt matching, transaction rollback, repeated calls,
and retry event contents. Unit tests inspect `SKIP LOCKED` and conditional update
predicates; they do not establish actual PostgreSQL concurrency behavior.

Initially, seven PostgreSQL tests were prepared in `tests/integration/test_recovery.py` for
retry and stale-worker fencing, three-attempt exhaustion/history, competing
recoverers, outbox failure rollback, bounded batches/due times, submission replay,
and missing-attempt rollback. They were not executed during initial implementation. They
require the dedicated `llm_eval_test` database, the existing integration safety
preflight, and `LLM_EVAL_RUN_RECOVERY_INTEGRATION=1` in addition to the private test
connection setting. Fixtures delete only their randomly keyed test-owned jobs and
cascade their records. Never point these tests at `llm_eval_dev`.

Initial Task 8F.2 verification: **452 database-independent tests passed, 68 integration
tests skipped**, including the seven new recovery cases. Ruff lint, formatting,
dependency compatibility, Git whitespace, and recovery imports from outside the
repository passed. No PostgreSQL/Redis integration tests or recovery operations
against development resources were executed for this step; live recovery
concurrency and transaction behavior remain pending dedicated integration approval.

### Task 8F.2 PostgreSQL verification and test hardening

The recovery integration suite now has **19 passing PostgreSQL cases**. The
original competing-recoverer test now holds a real recovery transaction after its
writes but before commit, while a separate backend runs the competing call. That
call skips the locked job and commits no recovery; after release exactly one
transition and new-generation event exist. Distinct PostgreSQL backend IDs verify
that the transactions use separate connections.

Additional coordinated cases cover heartbeat, completion, and failure with either
recovery or the worker operation ahead. Recovery-held transactions block the
heartbeat row lock (observed using `pg_blocking_pids`). Terminal worker updates
can reject an already-expired committed lease immediately, without waiting for
recovery to commit. In either case, stale worker operations cannot overwrite the
recovered state. A worker-held valid heartbeat/terminal transaction is left alone
by recovery; its committed result/state remains authoritative. Event gates and
bounded waits coordinate the tests; short polling only observes PostgreSQL lock
state and does not decide correctness by sleeping for an assumed race duration.

Other cases verify:

- Whole-batch rollback after the first job/attempt/event has already changed and a
  later job fails. Independent reads after rollback match all original records.
- A genuine PostgreSQL `23505` violation of
  `uq_evaluation_outbox_job_generation`, with unchanged job/attempt/outbox data.
- Refusal to mutate an inconsistent processing job that already has a result.
- Exclusion of completed and failed jobs, and preservation of every field of an
  earlier abandoned attempt while later attempts heartbeat and are recovered.
- Existing retry delay, attempt exhaustion, stale-token, idempotency, bounded-batch,
  injected-error, and missing-attempt behavior.

No recovery implementation defect was exposed, so implementation files, retry
semantics, attempt limits, public contracts, and migrations were unchanged.

Verification used only `llm_eval_test` on localhost:55432 at revision
`0002_outbox_execution`. Credential metadata was checked without printing secrets;
preflight required the expected schema, empty application tables, and no other
sessions connected to this database. A session advisory guard was held throughout
each run. The guard coordinates cooperating test runners; the test database must
still be reserved from unrelated workers/runners. All test-owned rows were cleaned
up, schema/revision remained unchanged, and no sessions were left open. No Docker,
Redis, development database, or production resource was accessed by the runner.

Executed verification:

- Recovery unit cases: **30 passed**, included in **452 passing unit tests**.
- Recovery PostgreSQL cases: **19 passed**, zero failures/skips.
- Related PostgreSQL lifecycle cases: **46 passed** (12 persistence, 9 outbox,
  10 heartbeat, 15 HTTP), zero failures/skips.
- The unit-only run intentionally skipped all **80 integration cases**; 65 of
  those were executed successfully in the separate PostgreSQL runs above. The
  remaining 15 Redis-dependent dispatcher/worker cases were not rerun here.
- Ruff lint/formatting, dependency compatibility, Git whitespace, and recovery
  package imports from outside the repository passed.

This verifies the bounded recovery operation, not a continuously supervised
system. Batch-wide fail-closed behavior still means a malformed oldest record can
block progress until an operator investigates it. Batch size bounds row count,
not total transaction time. Redis pending-message reclaim, worker supervision,
forced cancellation, continuous scheduling, and Task 8F.3 remain unimplemented.

## Task 8F.3: Redis pending-message recovery and acknowledgement reconciliation

A consumer group's Pending Entries List (PEL) tracks messages delivered by
`XREADGROUP` but not yet acknowledged by `XACK`. Reading only `>` never revisits
those deliveries. A worker crash or failed acknowledgement can therefore leave
an entry pending even when PostgreSQL already has the correct terminal outcome.

`worker/pending.py` adds `PendingRecovery(worker).recover_once()`: one explicit,
finite scan using the existing Jaccard worker, consumer group, database service,
and bounded Redis client. It does not start a process, scheduler, daemon, or thread.
Reuse a controller instance across bounded invocations so its cursor and cooldown
remain effective. Defaults are 20 inspected entries (range 1–100), 60,000 ms minimum
idle time (range 1,000–3,600,000), and a five-second cooldown between completed
scans (range 1–3600 seconds). Concurrent calls on that instance return `busy`.

### Reclaim mechanism and database authority

This uses the supported **XPENDING + XCLAIM equivalent to XAUTOCLAIM** deliberately:

1. Enumerate at most the configured number of PEL entries using `XPENDING` range.
   Do not apply a server-side IDLE filter that might scan many recent entries to
   find enough idle matches. Check returned idle times locally instead.
2. Fetch each sufficiently idle entry using exact-ID `XRANGE` and validate its
   four-field identifier envelope. Missing/deleted and malformed entries are
   reported without fabricating payloads, acknowledging them, or executing work.
3. In a separate short PostgreSQL session, verify the persisted event/job/generation.
   A live processing lease returns `active`, so **no XCLAIM changes Redis ownership**.
   An expired processing lease returns `blocked`; Task 8F.2 must recover it first.
   Unknown/future events, inconsistent outcomes, and not-yet-due jobs remain pending.
4. Only queued/eligible, durably terminal, or durably superseded messages proceed
   to `XCLAIM`, which rechecks minimum idle time at Redis. A concurrent transport
   claimant can cause an empty response; this is reported as `claim_raced`.
5. Reclaimed messages enter `JaccardWorker.process_message()`, the same processing
   path as new `run_once()` deliveries. It validates the envelope and rechecks
   PostgreSQL through the existing atomic claim/version/token/lease fencing.
   Redis ownership alone never authorizes evaluation or finalization.

Blind `XAUTOCLAIM` would change ownership before checking PostgreSQL leases, making
it harder to avoid repeatedly stealing entries from healthy long-running workers.
The explicit precheck avoids that behavior. It cannot atomically coordinate both
stores: a PostgreSQL claim can start between precheck and XCLAIM, temporarily moving
Redis ownership once. The subsequent database claim then returns busy/conflict;
no duplicate execution or premature acknowledgement is authorized. Later scans
recognize the live database lease and leave Redis ownership alone.

Read/claim/completion database sessions end before Redis commands. Evaluation
retains its existing transaction separation. The batch bounds inspected messages
and work count, not a hard overall wall-clock deadline; database lock/pool waits
and existing evaluator execution remain subject to their existing behavior. Redis
network operations use the existing bounded socket/connect timeouts. This milestone
does not add forced cancellation or a new worker supervisor.

### Acknowledgement and failure handling

A completed or permanently failed job is acknowledged after verifying its durable
outcome and expected result cardinality; no scoring is repeated. An older delivery
generation is acknowledged only after its persisted event and the job's newer
committed generation establish supersession. Matching event validation does not
require `published_at`, because Redis acceptance can precede publication recording.

PostgreSQL inspection/claim/completion errors leave the delivery pending. A Redis
XACK failure cannot undo an already-committed result; a later scan can acknowledge
that terminal job without reevaluation. No prompts, responses, evaluator settings,
credentials, or raw exception text are added to Redis messages or recovery reports.

The cursor advances past every inspected PEL entry, including recent, active,
malformed, and missing entries, and wraps after reaching the end. A cooldown follows
successful or failed scans; polling during cooldown does not postpone eligibility
forever. This prevents a tight malformed-message retry loop within a reused
controller. Malformed/unmatched entries remain for operator investigation rather
than being silently discarded. Cursor/cooldown are per instance, not a distributed
rate limit or persistent quarantine. No automatic loop is implemented.

### Reconciliation boundaries

| Situation | Behavior |
| --- | --- |
| Redis publication accepted, PostgreSQL confirmation failed | The event still validates. Pending recovery may complete it; dispatcher retry can publish a duplicate of the same generation, handled by database fencing. |
| PostgreSQL completion committed, XACK failed | Pending recovery verifies terminal state and acknowledges without scoring. |
| Expired processing job recovered with a new generation | Task 8F.2 schedules the new event; old pending messages become safely superseded and can be acknowledged. |
| Job still has a live processing lease | Skip reclaim; Redis idle time is not proof that the database lease expired. |
| Published queued event has no Redis message | Not repaired by PEL scanning. A separate outbox audit/republish mechanism is required and deferred. |
| PEL entry exists but its stream payload was deleted | Report `missing_entry`; do not guess an envelope, acknowledge blindly, or create an execution attempt. |

No stream trimming, automatic Redis dead-letter stream, consumer deletion,
publication auditing, or stream restoration is introduced. Protect stream retention
and investigate malformed/missing entries separately. Continuous scheduling,
automatic heartbeat supervision, semantic workers, and forced cancellation remain
deferred; this is a bounded Jaccard recovery/reconciliation component.

### Verification and isolated integration preparation

Task 8F.3 database-independent verification: **498 passed, 90 integration tests
skipped**, including **46 new pending-message unit cases** and ten newly prepared
PostgreSQL/Redis cases. Tests cover reclaim, strict envelopes, terminal/superseded
acknowledgement, active leases, database/Redis errors, duplicate deliveries,
precheck/claim races, cursor/cooldown behavior, batch limits, and session separation.
Ruff lint/formatting, dependency compatibility, Git whitespace, and pending-worker
imports from outside the repository passed. No new dependency was required.

The ten prepared cases in `tests/integration/test_pending.py` exercise real PEL
reclaim, terminal acknowledgement reconciliation, active Redis-owner preservation,
Task 8F.2 generation supersession, malformed/deleted entries, database failure,
duplicates, acknowledgement failure, and publication-confirmation uncertainty.
They were not executed during the initial Task 8F.3 implementation; the verified run is recorded below.

A separately verified isolated run must opt into
`LLM_EVAL_RUN_PENDING_INTEGRATION=1`, provide the private
`LLM_EVAL_INTEGRATION_DATABASE_URL` for **llm_eval_test:55432**, and provide
`LLM_EVAL_REDIS_INTEGRATION_PASSWORD` for the isolated **localhost:56380** instance.
Fixtures use random test-owned stream/group/job keys, enforce the existing empty
migrated database safety checks, and delete only their owned records and stream.
Tests simulate idle time explicitly on test-owned entries using Redis XCLAIM's
IDLE option; they do not wait for real workers or run continuous processes. No
migration, live resource access, or development job processing occurred in this
implementation step.

### Task 8F.3 isolated integration verification

The original ten pending-recovery integration cases passed against real
PostgreSQL and isolated Redis. Coverage was expanded to **14 passing cases**:

- A permanently failed job's pending entry is acknowledged without evaluation or
  a result row.
- A batch-size-one scan advances past a malformed entry, processes later valid
  entries, and wraps its cursor while leaving the malformed entry pending.
- Two independent Redis clients/recovery controllers synchronize immediately
  before XCLAIM, after both database prechecks. Exactly one reclaims and evaluates;
  the other reports `claim_raced`. One attempt and one result are committed.
- A real PostgreSQL worker claim commits between the pending precheck and XCLAIM.
  The reclaimer's subsequent database check reports busy and neither evaluates
  nor acknowledges. A later scan protects that active lease and does not reclaim
  again; the authorized owner can still heartbeat.

No application defect was exposed, so no implementation or migration correction
was needed. One new test initially expected `active` after advancing its mocked
controller clock, but real XCLAIM had reset Redis idle time, correctly producing
`recent`. The test now explicitly ages only its own entry, preserving its current
Redis owner, before verifying the active-lease branch. Final tests all passed.

Preflight confirmed healthy approved Compose services, localhost-only ports,
`llm_eval_test` at `0002_outbox_execution`, isolated authenticated Redis at
127.0.0.1:56380, empty test tables/keys, private ignored mode-0600 credential files,
and no other test-database sessions or Redis clients. A PostgreSQL advisory guard
was held during testing; fixtures used random test-owned job and stream/group
names. Development fingerprints were collected read-only without printing row/key
contents or credentials. Cleanup verified zero test jobs/results/outbox/attempts,
zero Redis keys, no lingering connections, and unchanged schema/revision and
container states. Development PostgreSQL and Redis fingerprints matched afterward.

Final verification: **592 passed, zero failures or skips**, comprising 498 unit
cases and 94 integration cases (14 pending, 19 recovery, 10 heartbeat, 9 worker,
6 dispatcher, 9 outbox, 12 persistence, 15 HTTP). Ruff lint/formatting, dependency
compatibility, Git whitespace, and outside-repository imports passed. Database
and Redis outage branches use injected errors; services were not stopped.

This verifies Task 8F.3's bounded recovery/reconciliation scope. Published events
with missing Redis payloads still require a future outbox audit/republish policy.
Malformed/deleted entries remain operator-visible rather than silently discarded.
No continuous workers/recovery, automatic supervision, semantic workers, or Task
8F.4 work was introduced. No commits, pushes, migrations, or Notion changes occurred.

## Task 8F.4: controlled crash and failure-injection verification

`tests/support/crash_actor.py` is a test-only, one-shot actor, not a new application
worker command. The parent starts it with private test credentials in inherited
environment variables (never command-line arguments), sends a random test namespace
through stdin, and waits for a named readiness signal. The actor validates the
exact test database and Redis namespace, executes one dispatcher/worker operation,
and pauses at the chosen boundary. The parent either sends SIGKILL and verifies
the negative signal exit code, or explicitly resumes the actor to check stale
finalization. Pipes, subprocess waits, and database disconnect checks have bounded
timeouts; cleanup terminates any surviving test child in a finally block.

`tests/integration/test_crash_failures.py` adds **nine passing cases**, covering
**ten actual child-process SIGKILLs and one controlled stale-worker resumption per
run**. Seven cases each kill one child; the exhaustion case kills three successive
attempts; the resumption case exits normally. The evaluation hook pauses while the
real Jaccard scoring function is mid-tokenization, rather than pretending a job
completed or sleeping for an assumed evaluation duration.

### Verified failure boundaries

| Boundary | Fault type | Observed durable behavior |
| --- | --- | --- |
| Dispatcher claimed/refreshed event, before Redis publication | Actual child SIGKILL | Job remains queued without an attempt/result; event remains unpublished with its dispatcher lease. A competing dispatch cannot take the live lease. Explicit test-owned expiry permits recovery and publication. |
| Redis accepted XADD, before PostgreSQL publication confirmation | Actual child SIGKILL | Redis entry survives while outbox publication stays unconfirmed. After lease recovery, another publication produces an identical identifier envelope; one evaluation/result is committed. |
| Redis acceptance response lost, or PostgreSQL publication recording fails | Injected transport/database exception in existing integration cases | Event remains retryable; duplicate publication does not corrupt job state. |
| Competing dispatchers and expired dispatcher ownership | Coordinated open transactions / explicit test-owned expiry | Claims are disjoint; old tokens cannot refresh, defer, or confirm a newer claim. No event is discarded. |
| Worker received Redis delivery, before database claim | Actual child SIGKILL | Job stays queued with zero attempts/results and a pending message; pending recovery claims and completes it. |
| Worker claim committed, before evaluation | Actual child SIGKILL | Processing job/attempt survive, with no result. Expiry recovery abandons the attempt and schedules the next generation. |
| Worker inside actual Jaccard tokenization | Actual child SIGKILL | No partial result is fabricated. The processing lease/attempt is recovered through the normal PostgreSQL retry path. |
| Result INSERT and terminal updates executed, before transaction commit | Actual child SIGKILL with an open PostgreSQL transaction | PostgreSQL rolls back job/result/attempt finalization when the child disconnects. Independent reads show the prior processing state and no result. |
| Result committed, before Redis XACK | Actual child SIGKILL | Completed job/result/attempt survive; pending reconciliation acknowledges terminal state with zero reevaluation. |
| Redis XACK failure after completion | Injected Redis exception in existing worker/pending cases | Committed outcome remains valid; later pending recovery reconciles acknowledgement without scoring again. |
| PostgreSQL result-persistence write failure | Injected exception in existing worker integration case | Job transition, attempt outcome, and result persistence roll back; Redis delivery remains unacknowledged. |
| Duplicate delivery after worker termination | Real duplicate test-owned Redis entry | Terminal delivery is acknowledged without another evaluation, attempt, or result. |
| Old worker resumes after recovery and a newer attempt completes | Controlled subprocess resumption, not SIGKILL | Old worker returns `state_conflict`; the newer terminal state and all persisted records remain unchanged. |
| Three successive worker attempts terminate after claim | Three actual child SIGKILLs | Two retries are scheduled, then the job durably fails with three abandoned attempts, three total outbox generations, no result, and no fourth event. |

For crash tests, only test-owned lease fields are explicitly expired after process
termination; Redis IDLE is explicitly assigned to test-owned entries. No global
clock or production policy is changed, and no sleep interval is used to guess when
a crash boundary has been reached. Retry delay is injected as zero for these
bounded tests; normal configured backoff semantics remain unchanged.

The recovery assertions verify original submission timestamps, version/generation
increments, matching retry-event due times, preserved attempt history, and no
additional retry event from repeated recovery. Old pending messages are acknowledged
only as durably superseded (or terminal on exhaustion). They cannot claim the new
generation. Existing outbox/recovery tests additionally verify transaction rollback
on insertion failure, duplicate-generation constraints, and terminal immutability.
Scoring spies explicitly reject reevaluation of terminal or superseded messages.

### Results and isolation

Final executed checks:

- Focused crash suite: **9 passed, 0 failed, 0 skipped**.
- Related dispatcher/worker/PostgreSQL recovery/pending integration suite:
  **48 passed, 0 failed, 0 skipped**.
- Complete suite with every integration gate enabled: **601 passed, 0 failed,
  0 skipped** (498 database-independent cases and 103 integration cases).
- Ruff lint/formatting, dependency compatibility, Git whitespace, and imports from
  outside the repository passed.

Preflight verified healthy approved Compose services; exact `llm_eval_test`
identity and migration `0002_outbox_execution`; isolated authenticated Redis at
127.0.0.1:56380; empty test resources; protected ignored mode-0600 credentials;
and no other test-database sessions or Redis clients. A PostgreSQL advisory guard
was held during each suite. Safe development PostgreSQL/Redis fingerprints and
container start/restart states were recorded without displaying sensitive content.

Postflight after focused, related, and complete runs confirmed zero test-owned
jobs/results/outbox/attempts and Redis keys, no lingering connections, unchanged
schemas/revisions and container states, and identical development fingerprints.
Only random test-owned stream/group/job records were removed. No container,
PostgreSQL server, or Redis server was stopped or restarted. Server outage branches
are simulated exceptions; actual process termination refers specifically to the
one-shot test dispatcher/worker children, not database or Redis server crashes.

No application defect was exposed, so implementation files, migrations, API
contracts, retry policies, and evaluator support were unchanged. Missing-message
outbox reconciliation, automatic worker supervision, forced cancellation in the
application, and semantic workers remain outside this milestone. No continuous
process, development job processing, commit, push, PR, or Notion update occurred.

## Task 8F.5A: outbox reconciliation metadata (initial offline implementation)

This step adds storage metadata only. There is no `reconcile_once()` implementation,
Redis inspection, Redis ID capture, redelivery, or change to dispatcher publication
behavior. Migration `0003_outbox_reconciliation` follows `0002_outbox_execution`;
migrations 0001 and 0002 remain byte-for-byte unchanged. Read-only revision checks
initially confirmed both `llm_eval_dev` and `llm_eval_test` at **0002**. Migration
0003 had not yet been applied during that offline implementation step. The approved
live migration and verification results are recorded below.

### New outbox fields and semantics

| Field | Storage/default | Intended meaning when reconciliation is implemented |
| --- | --- | --- |
| `redis_message_id` | Nullable `VARCHAR(41)`, no default | Latest Redis XADD ID recorded with an ownership-checked publication confirmation. NULL means unknown, not proof that a notification is missing. |
| `next_reconciliation_at` | Nullable `TIMESTAMPTZ`, no default | Earliest eligible future inspection time. NULL leaves historical records unscheduled; a future explicitly enabled reconciler may use publication age as its fallback policy. |
| `reconciliation_failures` | Non-null `INTEGER DEFAULT 0` | Consecutive Redis-inspection failures, separate from dispatcher publication attempts. Future successful inspection resets it. |
| `redelivery_count` | Non-null `INTEGER DEFAULT 0` | Durably scheduled notification redeliveries of the same outbox event, separate from execution attempts and delivery generations. |

The existing UTC database-session policy applies: TIMESTAMPTZ represents an instant,
and future timestamps must be derived from PostgreSQL's clock. The new timestamp
CHECK permits NULL or a finite instant; it does not impose a published/unpublished
state relationship, so a future rearmed event may retain scheduling metadata.
Counters are checked as nonnegative; they use database-side defaults consistent
with the existing mappings, rather than fabricated Python-side initialization.
Future operations must handle INTEGER bounds rather than overflowing counters.

The named Redis ID CHECK accepts canonical ASCII `<milliseconds>-<sequence>` values
with unsigned 64-bit components. It rejects malformed IDs, leading-zero variants,
the `0-0` sentinel (not a real stream entry), and components above
18446744073709551615. A CASE guards numeric conversion so malformed input is never
blindly cast. NULL remains valid even for already-published events. IDs are evidence
about a notification, not execution authorization or a globally unique database key.

Named checks also enforce finite reconciliation timestamps and nonnegative
counters. A new partial index, `ix_evaluation_outbox_reconciliation_due`, indexes
`(next_reconciliation_at, id)` only for published rows with explicit due times.
Existing unpublished-due and published-age indexes are retained. Future fallback
queries for NULL due times can use the existing published-age index; the new index
does not silently schedule historical rows.

### Shared reservation fields

The existing all-or-none `(dispatch_token, dispatcher_id,
dispatch_lease_expires_at)` constraint already permits the required ownership
states without changing that CHECK:

| Publication state | Ownership fields | Meaning |
| --- | --- | --- |
| Unpublished | All NULL | Awaiting dispatcher claim. |
| Unpublished | All present | Dispatcher reservation. |
| Published | All NULL | Confirmed publication, unreserved. |
| Published | All present | Future reconciliation reservation. |

These leases are separate from evaluation-job worker claim tokens. Existing
dispatcher helpers operate only on unpublished rows. Future reconciliation helpers
must operate only on published rows and condition every write on the current
unique token, owner, live database-clock lease, and authoritative job/generation
state. Published-to-unpublished rearming must clear reconciliation ownership in
that same transaction; a new dispatcher claim receives a fresh token. Merely
keeping the previous token across that transition would be unsafe. No future
reservation helper or transition is implemented in this metadata-only step.

### Migration scope, compatibility, and review

The generated, manually authored migration upgrades by adding exactly four
columns, four named CHECK constraints, and one index on `evaluation_outbox`. It
contains no application-record INSERT/UPDATE/DELETE, event rearming, publication,
or changes to job/attempt/result tables. Existing records preserve their IDs,
generations, publication timestamps, leases, and other fields; new optional values
are NULL and new counters are zero. No Redis message IDs are inferred or backfilled.

Downgrade removes only the new index, CHECKs, and four columns, preserving original
outbox rows/constraints. It discards any metadata populated after a future upgrade;
it is not an application-data backup. Applying either direction requires separate
approval and normal PostgreSQL DDL locks. Neither direction was run on a server.

Offline upgrade and downgrade SQL were generated and inspected. Tests compare
column types/defaults, CHECK definitions, and the index against ORM metadata; the
full migration-chain DDL comparison also checks that earlier constraints remain
intact. AST checks permit only the approved upgrade/downgrade operations and
prior-migration hashes guard against accidental modification.

Before the approved live migration, the ORM described revision 0003 while both
databases remained at 0002; database-backed operations were deliberately held
until migration approval. The shared integration fixture now skips known
older revisions without writing data and requires 0003 before running ORM-backed
integration tests. This deliberate gate avoids undefined-column errors against
the still-unmigrated test database. Live PostgreSQL CHECK/default/index enforcement was pending at that initial
checkpoint; the approved verification below resolves that limitation.

Initial Task 8F.5A verification: **528 passed, 103 integration tests skipped**, including
30 new offline reconciliation-schema cases. Ruff lint/formatting, dependency
compatibility, Git whitespace, and isolated application/model imports passed.
Import verification prohibited engine construction and database connection.
Tests exercised extracted Redis ID regexp examples and inspected the guarded
numeric SQL bounds; they did not claim live PostgreSQL CHECK enforcement.
Offline SQL artifacts for review were written to
`/private/tmp/task8f5a-upgrade.sql` and `/private/tmp/task8f5a-downgrade.sql`.
No dependency installation, Redis operation, reconciliation execution, migration
application, record modification, commit, push, PR, or Notion update occurred.

### Task 8F.5A live migration and scoped safety verification

Both **llm_eval_test** and **llm_eval_dev** are now at Alembic revision
**0003_outbox_reconciliation**, with live schemas matching SQLAlchemy metadata,
including defaults, nullability, all four new named CHECKs, and the new partial
reconciliation index. Migrations 0001/0002 and dispatcher behavior were unchanged.
The test migration was not reapplied during the final verification continuation.

#### Historical evidence and the unrelated Kubernetes workload

The original historical `CONTAINER_STATES_CHANGED` cause remains **unknown**.
The user explicitly accepted that unresolved historical mismatch as a bounded risk;
no claim is made that it was harmless or retrospectively explained. Original global
baseline bytes, the later instrumented baseline, and failure evidence were preserved.

A subsequent, separately captured inventory mismatch was identified precisely:
container `ce0d1492e715…`, named `k8s_worker_demucs-worker-…_399`, belonged to the
local docker-desktop Kubernetes Deployment **demucs-worker**, namespace **default**,
via ReplicaSet `demucs-worker-6f9cbd6cc7`. Its image was `lab7-worker:v4`. Kubernetes
reported instance 399 exited with code 1 and instance 400 replaced it within the
same pod UID `95ce7585-73a6-49d3-acfd-e159c5587cba`. This explains that newer observed
addition; it does not prove the cause of the earlier historical mismatch.

Read-only inspection verified that this workload is outside both LLM evaluation
Compose projects. It has no published ports, project database/Redis endpoint
references, project volume mounts, or runtime-socket access. Its mounts belong to
its own Kubernetes pod, and its pod network namespace is separate from the
protected Compose networks (`hostNetwork: false`). No unrelated container, pod,
network, or volume was modified.

At the investigation sample, its replacement used approximately **35.11 MiB RAM
and 0.41% CPU**. The Docker VM had **10 CPUs**, approximately **7.75 GiB total RAM**,
and approximately **5.49 GiB available memory**. No meaningful resource contention
was observed at that sample. The workload's configured limits are 4 CPUs/6 GiB,
so these are point-in-time observations rather than guaranteed future headroom.

#### Refined monitoring policy

Following explicit authorization, the policy protects an exact allowlist:

| Protected service | Container ID prefix | Local binding |
| --- | --- | --- |
| llm-eval-dev-postgres-1 | `1200a1be9d19` | 127.0.0.1:55432 |
| llm-eval-dev-redis-1 | `5372745fed0d` | 127.0.0.1:56379 |
| llm-eval-redis-test-redis-1 | `a593bce229b5` | 127.0.0.1:56380 |

The policy retains full IDs, state/start/restart fields, images, Compose ownership,
network attachments, mounts/storage identities, ports, and resource limits.
Unexpected changes to any protected field stop the workflow. Health is observed
separately, and all protected services must remain healthy. Database identities,
revisions/schema, interfering sessions, Redis run IDs/data, credential protection,
and unexpected LLM workers are checked independently.

Global container changes remain recorded diagnostics. Existing unrelated workloads
are checked for storage/network/port/endpoint isolation. Additions from the
specifically reviewed demucs pod/image family are nonblocking only after those
checks and resource-headroom checks pass. New unreviewed owners still require
investigation; they are not automatically ignored. Pre/post-stage observations
require at least 1 GiB VM available memory and aggregate container CPU usage below
80% of allocated VM CPU capacity. This is scoped protection, not disabled safety
checking or continuous resource supervision.

The original baselines/failure evidence were not overwritten. A separate timestamped
policy and per-stage protected/global observations were saved in the private audit
bundle, together with the read-only Kubernetes ownership and resource investigation.

#### Migration, backup, and data preservation

The initial test upgrade preserved two known revision-0002 compatibility records:
one published event with an unknown Redis ID and one unpublished event. Existing
publication/lease/identity/generation fields were unchanged; new optional fields
were NULL and counters zero. Those test-owned records were then cleaned up.

Live rollback-only tests verified accepted canonical Redis IDs up to unsigned
64-bit maxima; rejection of malformed, sentinel, Unicode, newline, and overflowing
IDs; negative-counter rejection; nonfinite-timestamp rejection; NULL compatibility;
zero defaults; and finite UTC timestamp/positive-counter round trips.

Only after all test integration checks passed, the exact development target was
rechecked at revision 0002 and found idle. A fresh custom-format pg_dump archive
was created using the approved PostgreSQL container. Its table catalog and entire
archive SQL/data decoding were validated with pg_restore, and its SHA-256 recorded.
A restore procedure targeting a **new recovery database** was documented but not
executed. A private, Git-ignored copy of the backup, restore procedure, and audit
bundle is retained under `data/private-backups/migration-0003-20261126T003948.600983Z/`.
The archive is 20,627 bytes with SHA-256
`b470e4c381485ed1f7a9c172795584ed4be0d7fc4be879cb51939f491b6689d5`.
Backup files are mode 0600 in a private directory. Actual restore execution remains
an unperformed recovery drill.

Development migration 0003 then succeeded. Schema comparison and original-column
record fingerprints matched the pre-migration state. Development's four application
tables were empty before/after; no historical event was automatically rearmed or
published. Test-owned records and Redis keys were fully cleaned after each run,
with no lingering database sessions. Development Redis fingerprints and all protected
container identities/start/restart/storage/network/port fields remained unchanged.

#### Final executed checks

| Check | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Rollback-only reconciliation metadata constraints | 28 | 0 | 0 |
| All approved PostgreSQL/isolated Redis integrations | 131 | 0 | 0 |
| Complete suite (528 unit + 131 integration cases) | 659 | 0 | 0 |

Ruff lint/formatting, dependency compatibility, Git whitespace, and isolated
application/model/worker imports passed. Import checks prohibited database access.
No reconciliation execution, publication-behavior change, continuous process,
development job processing, unrelated infrastructure modification, commit, push,
PR, or Notion update was introduced.

## Task 8F.5B: PostgreSQL reconciliation reservations and fencing

`services/reconciliation.py` adds focused synchronous database operations:
`reserve_batch()`, `revalidate(reservation)`, `defer(reservation)`,
`release(reservation)`, and `rearm(reservation)`. `persistence/reconciliation.py`
contains their SQL predicates, lock ordering, detached reservation record, and
conditional outbox update. There is no Redis client, Redis inspection,
`reconcile_once()`, scheduler, publisher, or new HTTP endpoint in these modules.

### Eligibility and transaction boundaries

A candidate must be a sufficiently old **published** event for its job's **current
execution delivery generation**. The job must be queued with no worker ownership,
no result, a due `next_attempt_at` (or NULL), and fewer than the existing maximum
three execution attempts. The event's `available_at` and `next_reconciliation_at`
(or NULL fallback) must also be due. Active outbox leases exclude candidates;
expired reservations may be replaced with a fresh token. PostgreSQL's
`clock_timestamp()` determines publication age, due times, and lease validity.

Defaults in `ReconciliationSettings`:

| Setting | Default | Accepted bounds |
| --- | ---: | --- |
| Batch size | 10 | 1–100 |
| Minimum publication age | 300 seconds | 1–86400 seconds |
| Reservation lease | 30 seconds | 5–300 seconds |
| Successful-inspection/rearm cooldown | 60 seconds | 1–3600 seconds |
| Outage backoff base/cap | 5 / 300 seconds | 1–3600 seconds; base <= cap |

The reconciler ID is a required, nonblank server-side owner identifier. Construction
only stores settings/session factories; it does not create an engine or connect.

Reservation locks a bounded set of eligible **job rows first**, using
`FOR UPDATE OF evaluation_jobs SKIP LOCKED`, ordered by submission timestamp/ID.
For each locked job it then locks the matching outbox row with SKIP LOCKED. Contended
outbox rows are skipped rather than refilling the batch through an unbounded loop.
The entire bounded reservation batch commits before detached reservations return.
They contain only event/job identifiers, generation/schema version, job version,
publication snapshot, previous Redis ID, owner/token, and lease expiry—no prompt,
response, model configuration, ORM entity, or live session.

Every conditional operation uses a fresh session/short transaction and the same
job-before-outbox lock order. It verifies queued/current-generation/no-result job
state, the captured job version, event identity, publication timestamp, owner,
token, and live lease. The final outbox UPDATE rechecks publication/token/expiry
while the job/event locks are held. Busy, changed, expired, terminal, or stale
reservations return False without repairing records. SQL errors roll back and
propagate to the caller. Counter exhaustion raises a fixed `LifecycleConflict`
rather than overflowing or resetting data.

Transaction-local lock and statement timeouts are one and two seconds,
respectively. These bound individual SQL waits/work, not the entire batch's
wall-clock duration. No transaction contains a network call, evaluation, or sleep.
`revalidate()` is a point-in-time database check: it does **not** renew the lease or
guarantee that a later operation will succeed. Expired leases are never revived;
a later eligible reservation receives a new token. Terminal/ineligible records may
retain expired reservation metadata until a separately designed cleanup operation.

### Deferral, release, and rearming

`defer()` represents a future caller reporting a Redis inspection outage. It accepts
no raw exception text. It increments consecutive `reconciliation_failures`, records
`redis_inspection_failed`, schedules a database-clock retry, and clears all three
ownership fields atomically. With `f` existing failures, delay is sampled from:

```text
Uniform(1 second, min(cap, base * 2 ** min(f, 30)))
```

The one-second floor avoids tight loops, and the exponent is bounded even after
many failures. Invalid injected jitter causes rollback before any update.

`release()` represents a successfully inspected event that needs no redelivery.
It retains `published_at`, clears ownership, resets inspection failures/error code,
and schedules the configured cooldown. The service does not itself inspect Redis;
future orchestration is responsible for calling this only for an appropriate
inspection outcome.

`rearm()` conditionally updates the **same outbox row**, clearing `published_at` and
ownership, setting `available_at` to the database clock, incrementing
`redelivery_count` once, resetting inspection failures/error code, and setting a
future inspection cooldown. The previous Redis ID remains historical evidence.
It inserts no new event and changes no job fields, state version, generation,
execution attempt count, idempotency information, or original submission timestamp.
A repeat call using the same reservation fails after ownership was cleared.

Published/unpublished state separates ownership roles: unchanged dispatcher SQL
cannot claim a published reconciliation reservation. Rearming clears the old token
in the same UPDATE that makes the row unpublished. The dispatcher must then acquire
a fresh token; a copied old reconciliation token cannot confirm publication. Worker
claims remain authoritative and may start after a reservation commits. Any such
job/version change defeats subsequent reconciliation mutations.

No publication-ID capture or dispatcher behavior was changed. Even after a future
publication, publication-age and due-time conditions both apply, preventing a fresh
publication from immediately qualifying again because an older cooldown elapsed.

### Verification scope and remaining work

Database-independent tests cover candidate SQL, due/age thresholds, batch limits,
job-before-outbox SKIP LOCKED statements, token rotation, short session ownership,
conditional update guards, backoff/cooldown, counter bounds, rearming invariants,
stale/expired ownership, and rollback. An initial test-only membership assertion
was corrected; no database or Redis operations were performed to run these tests.

Opt-in tests in `tests/integration/test_reconciliation.py` cover actual
PostgreSQL reservation/rearm concurrency with held open transactions, dispatcher
handoff, stale/expired claims, worker/terminal-state races, due-time exclusions,
persistent backoff, batch limits, and rollback after an executed UPDATE. Fixtures
use only `llm_eval_test`, scope mutations to their random test-owned jobs, and
cascade cleanup of owned events/results. These tests perform no Redis publication
or schema changes. They additionally
require `LLM_EVAL_RUN_RECONCILIATION_INTEGRATION=1` after a separately approved safety
preflight. SQL/mocked unit checks do not establish live concurrency guarantees.

Redis observation/classification, publication message-ID recording, scheduling,
and the complete reconciliation workflow remain unimplemented. Reserving or
rearming eligible rows alone is not evidence that a notification is missing; the
future inspector must make that decision outside database transactions. No migration
or changes to the existing dispatcher/submission flow were needed for this step.

Task 8F.5B initial implementation verification: **582 database-independent tests passed, zero failed,
156 integration tests skipped**, including **54 new unit cases** and **25 prepared
reconciliation PostgreSQL cases**. The latter remain unexecuted. Ruff lint and
formatting, dependency compatibility, Git whitespace, and isolated imports with
engine construction/connection prohibited all passed. Migration 0003's SHA-256 is
unchanged. No live database/Redis operation, record mutation, dependency installation,
continuous process, commit, push, PR, or Notion update occurred in this step.


### Task 8F.5B PostgreSQL verification

After the isolated-resource preflight, the original **25 reconciliation integration
cases passed**. Eight additional cases brought the focused run to **33 passed**:

- Four coordinated transactions hold worker claim, completion, generation-change,
  or replacement-reservation writes open while a separate connection attempts an
  old rearm. Locked jobs are skipped, and committed changes fence old ownership.
- A separately locked outbox row is skipped without waiting; reservation succeeds
  after the lock is released.
- Two whole-batch faults occur after both reservation UPDATEs have executed. An
  injected database exception and a genuine PostgreSQL CHECK violation (negative
  reconciliation counter, SQLSTATE `23514`) each roll back both reservations.
  Full job, attempt, result, and outbox snapshots remain unchanged.
- A rearm transaction holds its job/event locks before commit. PostgreSQL's
  `pg_blocking_pids` confirms a competing worker claim waits on that transaction;
  a dispatcher cannot claim the uncommitted handoff. After commit, the worker can
  claim once, while old reconciliation ownership cannot rearm again.

Concurrency tests use transaction gates, separate connections, observed database
blocking, and bounded timeouts. Arbitrary sleeps are not the correctness condition.
The earlier cases also verify competing reconcilers, token replacement, expiry,
publication-age and due-time restrictions, terminal exclusions, cooldown/backoff,
conditional-write rollback, and same-event/same-generation redelivery.

Final verification: **746 tests passed, zero failed or skipped**, comprising
**582 database-independent tests and 164 integration tests**. This includes the
33 reconciliation cases and the existing dispatcher, worker, heartbeat, recovery,
pending-message, crash, API, persistence, and schema suites. Ruff lint and format
checks, `pip check`, `git diff --check`, and imports from outside the repository
with engine creation/network connections prohibited passed. Pip reported an
unwritable user cache and disabled it; dependency compatibility passed.

All writes used `llm_eval_test` at `0003_outbox_reconciliation`. Redis messages in
other integration suites were test-owned on isolated port 56380. Post-run checks
confirmed empty test tables/Redis, unchanged development schema/data and Redis
fingerprints, and unchanged protected container identities, state, start times,
restart counts, configuration, and storage. Historical safety evidence and the
protected-container policy were preserved. No implementation defect was exposed;
only integration tests and this documentation changed during verification.

These checks establish the tested transaction boundaries, not an exhaustive proof
of every possible interleaving. Redis inspection and `reconcile_once()` remain
unimplemented; no continuous process or development job was run, and no migration
or dispatcher behavior was changed.

### Task 8F.5C: bounded Redis inspection and reconciliation

`dispatch/inspection.py` provides `RedisStreamInspector`; it reads Redis without
publishing, acknowledging, deleting, reclaiming, or creating groups. The caller
supplies a timeout-bounded client from `build_redis_client` (decoded strings,
explicit connection/socket timeouts, no implicit network retry) and `WorkerSettings`
with the **same stream and group used by the workers**. No client or connection is
created at module import time.

The inspector uses `XINFO GROUPS` for group cursor metadata, an exact-ID `XRANGE`
with `COUNT 1`, and exact-ID `XPENDING` with count 1. It never scans stream entries
or the PEL. Group metadata is proportional to group count: deployments must keep
consumer-group cardinality controlled; more than 100 returned groups is treated
as uncertain. This response guard does not impose a server-side byte limit.

| Observation | Meaning | Database action |
| --- | --- | --- |
| Pending | The matching entry is in this group's PEL | Release ownership with cooldown; existing pending recovery handles it |
| Undelivered | Entry exists, is not pending, and its numeric ID exceeds the group cursor | Release with cooldown |
| Acknowledged or no longer pending | Entry exists, cursor has passed it, and it is not pending | Conditionally rearm |
| Missing | Exact recorded ID is absent from the stream | Conditionally rearm |
| Unknown ID | Published event has no recorded Redis ID, but the target group exists | Conditionally rearm without scanning; duplicates are possible |
| Missing group/stream | Group absent or Redis reports `NOGROUP`/`no such key` | Backoff; do not create a group |
| Unavailable | Redis timeout/connection error | Backoff |
| Uncertain | Malformed metadata/envelope, mismatched event, unexpected response/error | Backoff |

An empty PEL does **not** prove message loss. Redis IDs are compared numerically,
not lexicographically. Existing entries must contain the matching identifier-only
event envelope. No prompt, response, model configuration, credentials, or raw Redis
errors are returned by the inspector.

`dispatch/reconciliation.py` provides `OutboxReconciler(service, inspector)` and
an explicitly invoked `reconcile_once()`. One call reserves at most the configured
PostgreSQL batch (default 10, maximum 100), commits it, revalidates each reservation,
then inspects Redis with no database session or lock held. Each final database
operation independently rechecks job eligibility, version, generation, token, and
lease. A worker claiming/completing the job during observation therefore prevents
an unsafe rearm. A stale token or expired lease is counted as a lost reservation.
Database exceptions stop the call rather than guessing; remaining ownership leases
expire normally. No polling/refill loop, thread, or continuous process is started.

Actionable messages use the service's nonzero cooldown. Uncertain observations use
its persisted capped exponential backoff/jitter and failure counter. Rearming clears
old ownership atomically, increments only `redelivery_count`, and makes the **same**
event due for the existing dispatcher. It preserves the delivery generation, job
state/version, original submission time, idempotency fields, and execution-attempt
count. The reconciler does not publish to Redis or execute evaluations.

Redis observations are advisory and span multiple commands, so they can race with
workers or group changes. Duplicate-safe redelivery is intentional; this is not an
exactly-once delivery guarantee. The current dispatcher still does not store the
accepted Redis message ID, so newly confirmed publications normally take the
unknown-ID path. That can cause periodic redelivery until message-ID recording is
implemented separately; reconciliation does not silently change dispatcher behavior.
Missing groups need explicit worker/supervisor initialization. A future supervisor
must schedule bounded calls, manage client cleanup/shutdown, configure matching
stream/group names and timeouts, and back off after database failures. Continuous
supervision and semantic workers remain outside this task.

Database-independent tests use mocked transports/persistence; their races exercise
coordinator decisions, not real PostgreSQL concurrency. Nine additional opt-in
cases in `tests/integration/test_stream_reconciliation.py` are prepared for
`llm_eval_test` and isolated Redis on port 56380. They cover six real observation
states, a worker claim between inspection and finalization, and outage/malformed
response deferral. Fixtures use random test-owned stream/job names and cascade
cleanup. These cases have **not run** in Task 8F.5C and require separate approval
plus `LLM_EVAL_RUN_STREAM_RECONCILIATION_INTEGRATION=1`, the dedicated integration
URL, and the private test Redis password.

Task 8F.5C verification: **661 database-independent tests passed, zero failed,
173 integration cases skipped**, including **79 new unit tests** and **nine new
prepared integration cases**. Ruff lint/formatting, dependency compatibility,
whitespace, and outside-repository imports with engine creation/network access
prohibited passed. An initial test double lacked the `redelivery_count` field
required by the real service; the test double was corrected. No live database or
Redis operations, migration changes, model inference, or continuous processes
were used for this implementation verification.

### Task 8F.5D.1: live reconciliation verification

The original nine stream-reconciliation cases passed against real PostgreSQL
`llm_eval_test` at `0003_outbox_reconciliation` and isolated Redis on localhost
56380. Eight added cases increased the focused suite to **17 passing cases**:

- Completion, generation change, and replacement ownership are committed between
  inspection and finalization; the stale reservation cannot rearm the event.
- Concurrent cycles use an explicit inspection gate: while one owns a reservation,
  the other reserves nothing; only one redelivery is scheduled.
- An injected exception after the actual rearm UPDATE proves finalization rolls
  back while the already-committed reservation remains intact until lease expiry.
- Three bounded HTTP-to-worker workflows cover lost known-ID notifications,
  lost NULL-ID notifications, and NULL-ID duplicate redelivery. Each performs
  POST, dispatch, reconciliation, redispatch, bounded Jaccard execution, and GET.

The known-ID scenario records the observed ID explicitly in test-owned metadata;
this does not change dispatcher publication behavior. The NULL-ID scenarios use
its current behavior unchanged. Controlled eligibility setup ages creation,
availability, and publication timestamps together using PostgreSQL's clock, so
all timestamp constraints remain valid. An initial test setup aged publication
alone and was correctly rejected; that test setup was corrected. The attempt-count
assertion reads the stored job row rather than the public service record, which
does not expose that internal field. No application defect was identified.

The end-to-end score is **1/3** for `red blue` versus `blue green`. Every scenario
finishes with one persisted result, one execution-attempt record, and attempt_count
one. The duplicate scenario acknowledges both notifications but scores only once.
Scoring is guarded to run only in the worker and outside database transactions;
the final public GET returns HTTP 200 and the completed, persisted result. Redis
payloads contain only the four approved identifiers. Rearming preserves the event
ID, generation, job state/version, and idempotency data and clears prior ownership
before the dispatcher claims its fresh token.

Verification commands used the private instrumented runner to supply credentials
in process environment, never command arguments/output:

```sh
.venv/bin/python /private/tmp/task8f5d1-verify.py constraints
.venv/bin/python /private/tmp/task8f5d1-verify.py integration
.venv/bin/python /private/tmp/task8f5d1-verify.py full
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python -m pip check
git diff --check
```

Results: **17 focused cases passed**, **181 integration tests passed**, and
**842 total tests passed (661 database-independent + 181 integration)**, with zero
failures or skips in the final runs. Integration coverage includes the existing
dispatcher, worker, pending-message, recovery, and crash suites. Ruff, formatting,
dependency compatibility, whitespace, and outside-repository imports with engine
construction/network connections prohibited passed. Redis outage/malformed-response
and PostgreSQL-finalization faults in the new tests are injected faults, not actual
service shutdowns. The full suite retains the earlier real subprocess-crash tests.

Private credentials were permission/ignore checked. Before/after schema/data and
Redis fingerprints confirmed empty test tables/keys and unchanged development
resources. Protected container identities, state, start times, restart counts,
network/storage configuration, and health were checked using the preserved scoped
policy. Changes in the previously reviewed isolated Demucs Kubernetes workload
were diagnostic only, after isolation/resource checks; no unrelated resource was
modified. Historical evidence and baselines were preserved.

Remaining limitations are unchanged: the dispatcher does not persist accepted
Redis IDs yet; unknown-ID redelivery can therefore recur. Observations span multiple
Redis commands and can race; PostgreSQL fencing remains authoritative. Missing
groups need explicit initialization. No continuous reconciliation/supervision or
semantic worker was added, and migrations/public contracts were unchanged.

### Task 8F.5D.2: dispatcher records accepted Redis message IDs

The publisher now returns the actual `XADD` response as a validated string. ASCII
bytes are decoded without changing the numeric ID. The shared validator in
`dispatch/contracts.py` matches migration 0003: two canonical unsigned 64-bit decimal
components, no leading zeroes except `0`, and no `0-0`. Invalid responses are
uncertain publication failures; no synthetic ID is substituted.

The dispatcher passes that ID into `outbox.mark_published(session, claim, id)`.
One PostgreSQL UPDATE sets both `redis_message_id` and database-clock `published_at`
and clears dispatcher ownership. Its WHERE clause requires the event/job/schema
and delivery generation, current dispatcher token and owner, unpublished state,
and an unexpired lease. Stale owners cannot overwrite a newer confirmation. The
transaction commits before success is reported. Network publication remains outside
all database transactions; no Redis acknowledgement or deletion is performed.

Redis failures retain the existing bounded retry policy. If Redis accepts `XADD`
but PostgreSQL confirmation or commit fails, the message can already exist while
the event remains unconfirmed. The exception stops the cycle; lease expiry permits
another publisher to claim it. Republication can create a second ID for the same
event/generation. PostgreSQL worker claims/fencing still prevent duplicate execution;
recording an ID is not an exactly-once guarantee.

Rearming keeps the same event and generation and its previous Redis ID until a new
publication is confirmed. That confirmation replaces it with the newly accepted ID.
Reconciliation cooldown/backoff and ownership rules are unchanged. Known IDs allow
targeted entry/PEL/cursor inspection. Legacy published rows with NULL IDs remain
valid and continue using the bounded duplicate-safe unknown-ID path; there is no
backfill or historical republication. The preceding milestones' descriptions of
discarded publication IDs describe their historical behavior, now superseded here.

Verification: **685 database-independent tests passed, zero failed; 186 integration
cases skipped**. The focused dispatcher unit suite passed **68 cases**, including
24 added cases for normalized/invalid IDs, atomic confirmation SQL, and invalid
publisher responses. Five new PostgreSQL/Redis cases are prepared for actual-ID
persistence, repeated-publication avoidance, stale/expired ownership, atomic rollback
after an executed confirmation UPDATE, and legacy NULL compatibility. They have
not run in this task. Existing stream-reconciliation tests now explicitly clear
IDs when simulating legacy rows, and fault-injection wrappers preserve returned IDs.
Ruff lint/format, dependency, whitespace, migration-hash, and isolated-import checks
were run without live PostgreSQL or Redis operations. No dependencies or migrations
were changed, and no continuous dispatcher/worker was started.

### Task 8F.5D.2: PostgreSQL/Redis message-ID verification

The five prepared persistence cases have now run against real `llm_eval_test` at
revision `0003_outbox_reconciliation` and isolated Redis `127.0.0.1:56380`. They
verify exact accepted-ID persistence, atomic ID/timestamp rollback after an executed
confirmation UPDATE, expired/stale ownership fencing, legacy published NULL IDs,
and avoidance of repeated publication after confirmation.

Six additional integration cases strengthen the dispatcher/reconciliation suites:

- Three cases use real XADD acceptance and controlled returned-response wrappers
  for strings, ASCII bytes, and malformed IDs. Malformed acceptance is uncertain:
  Redis has the entry, but PostgreSQL schedules retry without recording a fake ID.
- A publication gate pauses an old dispatcher after actual acceptance, with no
  database connection held. Its lease is expired through scoped test setup; a
  competing dispatcher claims/publishes/confirms. Resuming the first cannot
  replace the newer ID or timestamp. The two entries carry the same event and
  generation, with no execution attempt created by publication.
- A new HTTP-to-worker scenario first defers an actionable known-ID notification,
  deletes only that test-owned entry, makes its cooldown due using PostgreSQL time,
  rearms, and redispatches. PostgreSQL records a new exact ID on the same event and
  generation. One bounded Jaccard execution produces **1/3**, one attempt, and one
  result, retrievable through HTTP GET with completed status. Older duplicate
  entries are also exercised by the existing duplicate scenario and do not trigger
  another evaluation/result. All end-to-end variants now assert the latest ID.
- A targeted-inspection case uses the actual dispatcher-recorded ID to observe
  undelivered, pending, and then missing states without substituting synthetic IDs.

The initial focused run exposed a test-wrapper defect: `return original(envelope)`
made the intended response-loss exception unreachable. Removing that early return
restored real acceptance followed by injected response loss, and the corrected
retry test passed. No production implementation defect was found. Redis malformed
responses and PostgreSQL exceptions are controlled injections; services were not
stopped to simulate these faults. Concurrency uses explicit gates and bounded
waits, not arbitrary sleeps. No implementation or migration changes were needed
for this verification.

The instrumented runner uses the preserved protected-container policy and private
credentials passed only in the subprocess environment:

```sh
.venv/bin/python /private/tmp/task8f5d2-verify.py constraints
.venv/bin/python /private/tmp/task8f5d2-verify.py integration
.venv/bin/python /private/tmp/task8f5d2-verify.py full
```

Final results: **34 focused dispatcher/reconciliation integration cases passed**,
**192 integration tests passed**, and **877 total tests passed** (685 database-
independent plus 192 integration), with **zero failed or skipped** in the final
runs. The integration run includes related worker, pending-message, recovery,
crash, persistence, API, and constraint suites. Ruff lint/format, dependency
compatibility, whitespace, isolated imports with engine/network calls prohibited,
and all three migration-hash checks passed. Pip disabled its unwritable cache;
dependency checking still succeeded.

Post-run fingerprints confirmed complete test-owned record/key cleanup, unchanged
development PostgreSQL schema/data and Redis state, and no lingering test database
sessions. Protected service identities, state/start/restart fields, storage/network
configuration, and health matched the preserved policy. Diagnostic changes in the
previously reviewed unrelated Kubernetes workload were isolated and did not modify
protected resources. Historical baselines/evidence were retained.

Publication is still at least once: acceptance can precede failed database
confirmation, and known-ID observations span multiple commands. Legacy NULL IDs
remain supported without automatic backfill. PostgreSQL claims and fencing remain
the execution authority. This task did not start continuous processes, process
production/development jobs, change migrations, or add semantic execution.

### Task 8G.2A: runtime configuration and validation entry points

`runtime/config.py` defines typed dispatcher, worker, and maintenance roles using
`RuntimeSettings`. Settings use the separate `LLM_EVAL_RUNTIME_` prefix, load no
implicit dotenv file, and are instantiated explicitly. Ordinary FastAPI variables
cannot enable this runtime. Runtime processing is disabled by default, semantic
execution is rejected, and this increment contains **no processing loop**.

The future four-service boundary is API, dispatcher, worker (including pending
recovery), and maintenance (PostgreSQL recovery plus outbox reconciliation).
FastAPI behavior is unchanged. Compose wiring, managed scoring children, continuous
heartbeat scheduling, and automatic processing are deferred.

The package exposes three console commands after editable installation:

```sh
.venv/bin/python -m pip install --no-index --no-cache-dir --no-build-isolation --no-deps -e .
.venv/bin/llm-eval-dispatcher --help
.venv/bin/llm-eval-worker --help
.venv/bin/llm-eval-maintenance --help
.venv/bin/python -m llm_eval.runtime.cli worker --help
```

Each requires one explicit action:

- `--check-config`: validate configuration without constructing clients or engines.
  A valid disabled configuration passes; this does not grant processing permission.
- `--validate-only`: require enablement/authorization, then perform read-only target
  checks and exit. It never dispatches, consumes, creates streams/groups, or alters
  records. Missing groups cause failure, not automatic initialization.

Both modes exit after validation. Errors return code 2 with a fixed safe message;
URLs, passwords, SQL, and raw dependency errors are not printed. Help works without
configuration or connections. `runtime/cli.py` contains only these entry points;
there is no command that starts a continuous runtime in this milestone.

All settings below use the `LLM_EVAL_RUNTIME_` prefix:

| Setting | Requirement |
| --- | --- |
| `ENABLED` | Defaults to `false`; explicit `true` required for resource validation |
| `ENVIRONMENT` | Explicit `isolated_test` or `development`; no production option |
| `AUTHORIZATION` | Defaults to `none`; must match the selected environment |
| `DATABASE_URL` | Private `postgresql+psycopg` URL; exact host `127.0.0.1`, port 55432, no query overrides |
| `EXPECTED_REVISION` | Must be `0003_outbox_reconciliation` |
| `REDIS_HOST` | Must be `127.0.0.1` |
| `REDIS_PORT` | 56380 for isolated tests; 56379 for development |
| `REDIS_PASSWORD` | Required private credential; hidden from representation |
| `EXPECTED_REDIS_RUN_ID` | Required 40-character lowercase hexadecimal ID from a trusted, separately verified instance |
| `STREAM` / `GROUP` | Must match the environment's allowed namespaces and an existing group |
| `SEMANTIC_ENABLED` | Defaults to `false`; `true` is rejected |
| `WAIT_SECONDS` | Finite 0.05–30 seconds; default 0.5, for future bounded waits |

For isolated tests, authorization is `isolated-test-only`, the database name must
be `llm_eval_test`, the stream must be `llm-eval:test:runtime:<suffix>`, and the group
must be `runtime-test-<suffix>`. A test namespace does not isolate database work:
the entire test database must remain dedicated when future processing is approved.

Development requires `development-explicitly-approved`, database `llm_eval_dev`,
stream `llm-eval:evaluations:v1`, and group `llm-eval-jaccard-v1`. This setting records
an operator's explicit authorization; it is not a substitute for obtaining the
user's approval and reviewing the backlog. Ordinary API startup and credentials
alone do not authorize runtime activation. No development processing was approved
or performed for this increment.

Store actual credentials outside source control; do not pass URLs/passwords as
command arguments or paste them into logs. Runtime settings do not automatically
reuse `LLM_EVAL_DATABASE_URL` or `.env.test`. If an operator later explicitly loads
a private environment file, it must use the runtime-prefixed names above. Hostnames
such as `localhost` or Compose service aliases are deliberately not accepted yet;
container-network configuration needs a separately reviewed validation policy.

`runtime/validation.py` uses a single-connection pool with PostgreSQL read-only
transactions, bounded connect/SQL timeouts, hidden parameters, and UTC. It checks
`current_database()`, PostgreSQL's internal port 5432, major version 17, and the exact
Alembic revision. It closes the database connection before Redis PING, server run-ID,
and existing consumer-group/cursor inspection. Redis clients have explicit timeouts
and no hidden retries. Clients/engines are closed on success and failure. No session
is held during Redis operations. Group metadata above 100 entries is rejected; this
is a response guard, not a server-side size limit. A Redis restart changes its run
ID and requires fresh identity verification/configuration; it is not silently trusted.

`runtime/control.py` supplies a role/hostname/random-UUID process identity, suitable
for future worker consumer names and lease ownership. The group remains shared
among worker replicas; identities are not new groups. It also provides `StopToken`
and a main-thread-only signal context that requests stop on SIGINT/SIGTERM and
restores prior handlers on exit. `wait()` is interruptible and bounded to 30 seconds.
No thread, daemon, child process, or polling loop is created by these primitives.

Verification: **749 database-independent tests passed, zero failed; 192 integration
tests skipped**, including **64 new runtime cases**. Tests use mocked resource
responses, not live databases/Redis. They cover defaults/authorization, environment
matching, observed database/revision/Redis/group mismatches, safe errors/cleanup,
environment loading, console help/import safety, identities, signals, and waits.
Initial CLI tests found an entry-function naming mismatch and module-help routing
issue; both were corrected. Ruff lint/formatting, dependency, whitespace, installed
entry-point help, and outside-repository imports with engine/network calls forbidden
passed. The editable package was refreshed offline to register console scripts;
requirements and dependency lockfiles did not change. Live resource validation and
continuous processing remain unverified and unimplemented respectively.


### Task 8G.2B: dispatcher and maintenance runtime loops

`runtime/loops.py` adds thin stop-aware loops; bounded dispatcher, PostgreSQL recovery,
and reconciliation business rules are reused unchanged. `runtime/runner.py` owns
explicit process-local resources and wiring. `runtime/config.py` adds polling,
batch, and outage-backoff settings. `runtime/cli.py` adds an explicit `--run` mode
only to dispatcher and maintenance; worker execution is still unavailable.

No action is implied by configuration or ordinary API startup. Starting processing
requires **all** of: an explicit `--run` action, `ENABLED=true`, environment selection,
matching authorization, and successful read-only resource validation. The existing
`LLM_EVAL_RUNTIME_` prefix, strict localhost/database/Redis matching, expected revision,
expected Redis run ID, and preexisting stream/group requirements remain in force.
`--help` and `--check-config` never open connections. `--validate-only` remains read
only. No stream/group is created by runtime startup.

The environment authorization declaration does not itself grant permission to run
development jobs: a separately reviewed backlog and explicit operator/user approval
are required before configuring development authorization and invoking `--run`.
Outbox/recovery queries span their target database; a separate Redis stream alone
cannot isolate PostgreSQL work. All live processing tests remain gated for the
exclusive dedicated test database and isolated Redis, never the development targets.

The dispatcher invokes `dispatch_once()` repeatedly. A successful batch with
publications uses the active pause; idle or zero-publication outcomes use the idle
pause. Both are positive, preventing an empty queue or publication failure report
from causing a tight loop. Claimed events, publication tokens, transaction ownership,
publication confirmation/IDs, and at-least-once semantics are unchanged.

Maintenance owns exactly two non-daemon threads: one for `recover_once()` and one
for `reconcile_once()`. Each has its own completion-relative cadence and outage
counter, and never overlaps another invocation of itself. A slow or temporarily
unavailable Redis inspection therefore does not stall PostgreSQL lease recovery.
Each invocation creates/closes its own sessions through existing services. The
threads share the thread-safe engine pool and stop signal, never SQLAlchemy sessions.
There is no generic scheduler, plugin framework, executor pool, or restart manager.

All settings below use the `LLM_EVAL_RUNTIME_` prefix:

| Setting | Default | Bounds |
| --- | --- | --- |
| `DISPATCHER_BATCH_SIZE` | 10 | 1–100 |
| `RECOVERY_BATCH_SIZE` | 20 | 1–100 |
| `RECONCILIATION_BATCH_SIZE` | 10 | 1–100 |
| `WAIT_SECONDS` (dispatcher idle) | 0.5 | 0.05–30 seconds |
| `DISPATCHER_ACTIVE_WAIT_SECONDS` | 0.05 | 0.05–30 seconds |
| `RECOVERY_INTERVAL_SECONDS` | 5 | 0.05–30 seconds |
| `RECONCILIATION_INTERVAL_SECONDS` | 15 | 0.05–30 seconds |
| `OUTAGE_BACKOFF_BASE_SECONDS` | 1 | 0.05–30 seconds |
| `OUTAGE_BACKOFF_CAP_SECONDS` | 30 | base through 30 seconds |

Loop-level outage backoff uses capped exponential growth with equal jitter between
half the cap for that failure count and the cap, with a 0.05-second minimum. A
successful operation resets that loop's counter. SQL connection/pool availability,
selected retryable PostgreSQL SQLSTATEs, and Redis connection/timeout/loading errors
are transient. Authentication, integrity, programming, identity-mismatch, and unknown
errors are fatal rather than falsely labelled temporary outages. A fatal maintenance
operation requests shutdown of its sibling and returns a fixed safe error. Existing
per-event publication retry and reconciliation deferral remain persisted in the
database; they are separate from this process-level backoff. No wait holds a service
transaction or session.

Startup validates both PostgreSQL and Redis identities before processing. Therefore
maintenance initially refuses to start if Redis cannot be verified; isolation of
Redis outages from lease recovery applies **after successful startup**. Dispatcher
and reconciliation cycles also check the expected Redis run ID before their bounded
operation. A replaced/restarted instance fails closed until separately verified and
configured; connection outages use transient backoff instead.

The runner creates a fresh ownership identity per process launch. Dispatcher uses
a one-connection pool; maintenance uses two connections, with zero overflow and a
three-second pool timeout. Connections have a three-second connect timeout and
server-side statement/lock timeouts. Redis retains explicit connect/socket timeouts
and no implicit retries. The engine and each Redis client are constructed explicitly
and disposed/closed on exit, including error paths and partial startup failures.
The API's existing engine/session configuration is unchanged.

SIGINT/SIGTERM request stop through the existing signal context. Waits use the stop
event and wake promptly. A pre-stopped loop performs no operation; once an in-flight
operation returns, the loop does not schedule another after shutdown. Both
maintenance threads are joined before resources are disposed. Shutdown allows an
already-started bounded batch to finish; it does **not** forcibly cancel SQL, network
calls, or threads. Per-call timeouts do not promise a fixed total batch shutdown
time, particularly during network failures. Hard cancellation and Compose grace
period verification remain later runtime work. Semantic execution and scoring child
processes are not part of this increment.

Verification commands:

```sh
.venv/bin/python -m pytest tests/test_runtime.py tests/test_runtime_loops.py -q
.venv/bin/python -m pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python -m pip check
git diff --check
```

Results: **130 focused runtime tests passed**; **815 database-independent tests
passed, zero failed; 195 integration cases skipped**. This adds 66 loop unit cases,
including coordinated maintenance independence, shutdown during real event waits,
backoff/reset, authorization, narrow error classification, configuration/batch
bounds, resource cleanup, and session-free waits around the actual dispatcher with
mocked persistence. A configuration test caught strict integer batch fields rejecting
environment strings; canonical positive decimal parsing was added while preserving
bounds and bool/malformed-value rejection. Ruff lint/format, dependency, whitespace,
and outside-repository imports/CLI help with engine, network, and thread startup
prohibited passed.

Three gated cases in `tests/integration/test_runtime_loops.py` prepare bounded live
verification of dispatch, joined maintenance schedules, and process-local entry-point
cleanup. They require `LLM_EVAL_RUN_RUNTIME_LOOPS_INTEGRATION=1` plus dedicated test
credentials and explicit separate approval. They have **not run**. They create only
random test-owned streams/groups/records and clean them up through isolated fixtures.
No continuous process, real job processing, container operation, schema migration,
new dependency, commit, push, PR, or Notion update occurred during this implementation.


### Task 8G.2B: isolated runtime-loop verification

The three prepared runtime cases passed against `llm_eval_test` at
`0003_outbox_reconciliation` and isolated Redis on `127.0.0.1:56380`. Seven additional
cases brought the focused runtime integration suite to **10 passing cases**:

- Three test jobs are published across three bounded batch-size-one dispatcher
  iterations, each with persisted Redis IDs and no execution attempts.
- Idle and outage-backoff waits use real stop events. Explicit coordination confirms
  the loop has entered a 30-second wait; shutdown interrupts it and no second
  operation runs. No database session remains checked out during those waits.
- Two injected-outage scenarios (PostgreSQL and Redis) surround real publications.
  Deterministic upper-bound jitter records waits `1, 2, 0.05, 1` seconds, proving
  exponential growth and reset after success without wall-clock sleeps.
- Reconciliation is blocked at its Redis boundary while a separate maintenance
  thread performs actual expired-lease recovery. The attempt becomes abandoned,
  the job returns to queued generation 2, and exactly one retry event is created.
  Independent connections acquire the inspected job/event locks with NOWAIT while
  the inspection remains blocked, confirming it holds no database locks.
- Shutdown during actual dispatcher publication drains the already-claimed
  batch-size-one operation and leaves the second job unpublished. The runtime's
  named PostgreSQL session and Redis client disappear, and its engine is disposed.

Every loop is test-owned and explicitly stopped; coordinator threads are joined.
Fixture teardown asserts that neither maintenance thread remains alive, then removes
only the random test-owned stream/group and cascades only test-owned database rows.
No development jobs were processed and no infrastructure was stopped or restarted.

The original maintenance test used an unvalidated model copy with the role as a
string; it was corrected to use the enum, eliminating the serialization warning.
No runtime implementation defect was found. Outages were injected exceptions,
not actual service outages. Shutdown used explicit StopToken requests (the same
mechanism used by the signal handlers), not new OS-signal/subprocess termination
scenarios; signal behavior remains covered by the runtime unit tests and existing
process crash tests remain part of the full suite.

Verification used the private instrumented safety runner:

```sh
.venv/bin/python /private/tmp/task8g2b-verify.py constraints
.venv/bin/python /private/tmp/task8g2b-verify.py integration
.venv/bin/python /private/tmp/task8g2b-verify.py full
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python -m pip check
git diff --check
```

Results: **10 focused runtime integration tests passed**, **202 integration tests
passed**, and **1,017 total tests passed** (815 database-independent plus 202
integration), with **zero failures or skips** in the final runs. Related dispatcher,
lease recovery, pending recovery, reconciliation, API, and crash suites were included.
Ruff lint/format, dependency, whitespace, isolated imports/CLI help with database,
network, and thread startup forbidden, and all three migration-hash checks passed.

Before/after database schema/data and Redis fingerprints matched. Dedicated test
records/keys were removed, no lingering database sessions remained, and development
PostgreSQL/Redis stayed unchanged. Protected container identities, state, start time,
restart count, health, network, and storage remained consistent with the preserved
policy. Changes in the previously reviewed isolated Kubernetes workload were recorded
as diagnostics after resource/isolation checks. No background processing CLI was
left running.

Remaining limitations: startup still requires successful identity validation of both
services and an existing group; maintenance's independent outage handling applies
after that gate. Stop requests interrupt waits but do not forcibly cancel an active
SQL/Redis operation or bounded batch; maintenance joins its threads before closing
resources. SQL/network timeouts are not a hard whole-batch shutdown deadline. No
scoring child, worker runtime loop, Compose application service, development runtime
activation, schema change, commit, push, PR, or Notion update was added by this step.


### Task 8G.3: supervised Jaccard worker runtime

The worker CLI now accepts the same explicit `--run` mode as dispatcher and
maintenance. Enablement, environment authorization, exact target matching, expected
revision/run ID, and preexisting consumer-group validation still run before resources
or processing are started. No implicit group creation, model download, or inference
occurs during imports, help, validation-only commands, or ordinary API startup.
Development processing requires separate explicit approval; configuration alone is
not approval. This milestone has not run a continuous worker or real persisted job.

The parent uses the existing `JaccardWorker` claim/complete/fail/ack path. An optional
scoring callback supplies supervision without duplicating lifecycle business rules;
bounded callers without the callback retain in-process Jaccard behavior. The runtime
builds a unique worker/consumer identity, the configured shared group, one parent
engine/client, and one HeartbeatController. No database session crosses a process
boundary and there is at most one active scoring child per worker replica.

Execution flow:

1. Redis provides only the existing identifier envelope. PostgreSQL validates the
   event/generation, claims the job, and creates its execution attempt.
2. The parent activates the existing heartbeat controller and reads its remaining
   lease/execution budget using PostgreSQL's clock in a short, lock-free session.
   The deadline is capped by persisted `started_at` plus server execution settings;
   a caller-supplied later deadline cannot extend it. A monotonic sample taken
   **before** that query conservatively accounts for database round-trip time.
3. `worker/supervision.py` creates private temporary input/output files and starts
   a non-daemon child using explicit multiprocessing `spawn`. Spawn arguments are
   only small local file-path strings, never job IDs, tokens, engines, sessions,
   Redis clients, or arbitrarily selected executable/model configurations.
4. `worker/scoring_child.py` validates input, runs only the fixed Jaccard engine,
   and atomically publishes its JSON result. It strips known application/service
   credential environment variables before evaluator execution. Spawn is resource
   isolation, not an OS security sandbox; bootstrap still inherits the process
   environment. It opens no database/Redis connection.
5. The parent waits on the process exit handle with bounded polling. While scoring
   runs in the child, the parent ticks heartbeats in separate short transactions.
   Renewed leases get a fresh database-clock budget check. Loss of ownership,
   heartbeat database uncertainty, expired budgets, or drain expiry discards output
   and cancels scoring. No database lock is held during child execution.
6. After child exit, the parent performs another ownership/budget check, validates
   score ranges and exact Jaccard provenance, then calls the existing token/version/
   lease-fenced completion transaction. Only a committed outcome permits XACK.
   The stored processing latency is measured by the evaluator inside the child;
   it excludes spawn, IPC, heartbeat, database, and queue time.

Local IPC uses private files rather than multiprocessing queues or a potentially
partial pipe read. The directory is mode 0700, input/output files are 0600, input
reads are capped at 2 MiB, and result reads/writes at 4096 bytes. A completed result
is exposed through atomic rename, and read only after the child exits. Temporary
files are removed after the child is joined. Invalid/missing/oversized output,
nonzero exit, or evaluator error takes the existing sanitized evaluation-failure
path. Child errors never publish raw prompts or tracebacks as evaluation errors.

Ownership/deadline/shutdown cancellation takes a different path: it does not mark
the job failed or acknowledge the delivery. The parent deactivates heartbeats and
leaves the processing lease/PEL entry for existing maintenance/pending recovery.
The existing maximum-three-attempt policy is unchanged. A database exception is
carried only in parent-side diagnostic state for the existing narrow transient-error
classification; public messages remain fixed. Unknown/programming failures stop the
runtime rather than being retried as infrastructure outages.

On cancellation the parent terminates, joins with a bound, escalates to kill if
needed, joins again, and closes process handles. Failure to reap is fatal to the
runtime. Late results are discarded. A SIGINT/SIGTERM stop records its first monotonic
request time, stops further claims, and lets an already-active child drain within
its remaining lease/execution/drain budgets. Idle/backoff waits remain interruptible.
A stop received while a Redis read returns leaves that delivery pending without a
new job claim.

The worker loop alternates one new-message operation and one bounded PEL-recovery
operation, with stop checks between them. Runtime PEL batches are fixed at one entry
per turn; existing cursor progression and five-second scan cooldown remain in use.
Both paths share the same bounded worker and scoring supervisor, so recovered work
cannot introduce concurrent inference. Redis identity is checked each cycle; changed
identity is fatal, while recognized transient connectivity failures use the existing
capped jittered backoff. Authentication and integrity/programming failures are not
classified as temporary outages. Success resets the loop's outage counter.

New settings use the `LLM_EVAL_RUNTIME_` prefix:

| Setting | Default | Bounds |
| --- | --- | --- |
| `WORKER_LEASE_SECONDS` | 60 | 5–3600 |
| `WORKER_EXECUTION_SECONDS` | 120 | 5–3600 |
| `WORKER_HEARTBEAT_SECONDS` | 10 | 1–300; shorter than lease and execution budget |
| `WORKER_POLL_SECONDS` | 0.1 | 0.01–0.25 |
| `WORKER_DRAIN_SECONDS` | 20 | 0–30 |
| `WORKER_TERMINATION_SECONDS` | 2 | 0.05–5 per terminate/kill join |

`WAIT_SECONDS` and outage backoff settings remain shared with the other runtime
roles. Parent SQL calls retain bounded connect/pool/statement/lock settings. Deadline
and drain detection can take a poll or bounded database call; termination/reaping
adds its configured grace periods. These are not hard real-time OS guarantees.
A parent killed with SIGKILL cannot run cleanup: Docker/container lifecycle cleanup
and parent-death orphan protection are not implemented yet, so abrupt parent death
may leave a child/private temporary files requiring external cleanup. PostgreSQL
fencing still prevents that scoring child from persisting any result itself.

Changes are concentrated in the scoring target/supervisor and safe errors module,
worker runtime wiring/settings, the worker's optional callback/stop hooks, heartbeat
diagnostic state, stop-aware pending recovery, and the lock-free database budget
query. No migration, public HTTP contract, retry policy, or evaluator formula changed.

Verification: **864 database-independent tests passed, zero failed; 206 integration
cases skipped**. The supervised-worker file has **49 passing cases**, including
actual bounded spawn execution, a child that ignores SIGTERM and is killed/reaped,
evaluator error sanitization, private bounded IPC, deterministic heartbeat/lease/
deadline/ownership/drain tests, late-result rejection, result-before-ack ordering,
duplicate suppression, fair new/PEL turns, transient retry/reset, and authorization.
Existing tests that expected worker `--run` to remain unavailable were updated to
require authorization instead. New tests caught and corrected a missing loop jitter
argument and a test-only attempt to pickle a patched local process method; the real
kill test now observes the child through a parent-only proxy. Tests have no live
database/Redis access and perform no semantic inference.

Four opt-in cases in `tests/integration/test_supervised_worker.py` are prepared for
real scoring/persistence (including duplicate delivery), a child gate released by a
committed PostgreSQL heartbeat, and cancellation preserving pending/processing state.
They require `LLM_EVAL_RUN_SUPERVISED_WORKER_INTEGRATION=1`, isolated test credentials,
and separately approved safety preflight. They have **not run** in this milestone.

Ruff lint/format, dependency compatibility, Git whitespace, and outside-repository
imports/help with database, network, thread, and child startup prohibited passed.
No continuous process, live job processing, container operation, schema change,
semantic worker, commit, push, PR, or Notion update was performed.


### Task 8G.3: isolated supervised-worker verification

The four prepared cases passed after registering their reused fixture dependency
in the focused test module. Ten additional cases and stronger assertions brought
the supervised-worker integration suite to **14 passing cases**, using only
`llm_eval_test` at revision `0003_outbox_reconciliation` and Redis `127.0.0.1:56380`.

Verified boundaries:

| Scenario | Observed durable/transport outcome |
| --- | --- |
| Normal and duplicate deliveries | One committed result and attempt; duplicate is terminal without reevaluation |
| Slow child awaiting heartbeat | PostgreSQL lease extends, heartbeat timestamp advances, and state_version stays unchanged |
| Locks during active child | Parent pool has no checked-out session; a separate connection obtains job/outbox NOWAIT locks |
| Ownership lost during scoring | Heartbeat is rejected; child is terminated/reaped; newer terminal state is preserved |
| Five-second execution deadline | Child is terminated; no result is persisted and message remains pending |
| SIGTERM ignored by child | Parent escalates to SIGKILL; recorded exit is `-SIGKILL`, then child is joined/closed |
| Result written during deadline cancellation | The late valid output file is discarded; no result row is committed |
| Shutdown drain succeeds or expires | Actual worker loop handles only its current child, then exits; second published job remains queued with zero attempts |
| Injected result-persistence failure | Real result INSERT rolls back with the job transition; processing/pending state remains recoverable |
| Injected heartbeat database failure | Scoring cancels without unsafe completion or acknowledgement |
| Injected Redis acknowledgement failure | Committed result survives; terminal redelivery is acknowledged without another evaluation |
| Child validation/evaluation error | Sanitized failed job, no measurements/result row, no child stderr disclosure |
| Public HTTP retrieval | Completed response returns expected Jaccard `1/3`, with unsupported measurements NULL |

The public HTTP case observes the database after child exit but before parent
finalization: status is still processing and no result exists. Its XACK hook then
checks completed status and exactly one result **before** acknowledgement. This
confirms child output alone cannot finalize a job. A private reference-context
marker and prompt text are absent from Redis envelopes, captured logs, and public
responses.

A parent-only process proxy records actual spawn/termination behavior without
adding unpicklable attributes to spawned process objects. Tests verify private IPC
directory mode 0700 and file modes 0600, path strings as the only child arguments,
IPC locations outside the repository, cleanup after success/errors/cancellation,
and no additional active child processes after each probe. All captured engines
have no checked-out connections after exit. Only test support gates were added;
the production evaluator, runtime, database schema, and retry rules were unchanged.
The actual worker-loop shutdown tests queue a second notification before starting,
so the absence of a second claim is not merely a one-call wrapper artifact.

Synchronization uses child readiness files, committed-heartbeat release files,
PostgreSQL state/lock observations, and bounded process waits. The execution-deadline
cases wait for the real configured budget rather than using arbitrary sleeps as a
correctness condition. Service outages are injected failures against real
PostgreSQL/Redis integration paths, not container restarts. SIGTERM/SIGKILL were sent
only to owned scoring children by the supervisor; no unrelated process was changed.

**Abrupt parent death remains a limitation.** Parent SIGKILL cannot execute joins
or private-file cleanup. A new parent-SIGKILL-with-live-child probe was deliberately
not run on the host: this setup cannot guarantee reaping an orphaned grandchild.
The existing subprocess-crash suite still ran, but it does not establish orphan
safety for the new scoring-child architecture. Before development activation,
verify a bounded mitigation in a dedicated disposable container/process namespace:
use an init/reaper, stop the entire owned container process tree with a finite grace
period followed by forced termination, verify all descendant PIDs are gone, then
remove only that run's private IPC directory. Container containment and the planned
cleanup policy must be tested before claiming this guarantee; no Compose application
service or parent-death mechanism was implemented here. PostgreSQL fencing protects
state correctness even if an orphan can still waste resources.

Safety verification preserved original evidence and the protected-container policy.
One repeated preflight stopped because the original temporary baseline file was
missing; its disappearance cause is **unknown**. Two preserved audit copies matched
its recorded SHA-256 byte-for-byte. The missing path was restored exclusively from
those exact bytes, with a separate restoration record, then the full preflight was
repeated. No baseline values or comparison rules were refreshed or relaxed.

Verification commands used the private instrumented runner:

```sh
.venv/bin/python /private/tmp/task8g3-verify.py constraints
.venv/bin/python /private/tmp/task8g3-verify.py integration
.venv/bin/python /private/tmp/task8g3-verify.py full
.venv/bin/python -m pytest tests/test_supervised_worker.py -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python -m pip check
git diff --check
```

Final results: **49 supervised-worker unit cases passed**, **14 focused supervised-
worker integration cases passed**, **216 integration tests passed**, and **1,080
total tests passed** (864 database-independent + 216 integration), with **zero failed
or skipped** in the final runs. Related dispatcher, worker, heartbeat, recovery,
reconciliation, API, and crash tests were included. Ruff lint/format, dependency,
whitespace, outside-repository imports/CLI help with engine/network/thread/child
startup prohibited, and all migration-hash checks passed.

All owned test jobs/outbox/attempt/result records and Redis streams/groups were
removed. No test-owned worker/scoring child or persistent processing CLI remains;
private IPC directories were removed. Before/after test and development database
schema/data and Redis fingerprints matched. Protected container identities, start/
restart/state/health, storage, and networking matched the preserved policy. Diagnostic
changes in the previously reviewed isolated Kubernetes workload remained nonblocking
after isolation/resource checks. No development jobs, persistent development worker,
schema migration, Compose application service, semantic worker, commit, push, PR,
or Notion update was introduced.
