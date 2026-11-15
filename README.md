# Scalable LLM Evaluation and Observability Service

A graduate-level Data Center Scale Computing project by Vishva Bhupathi and
Abhinaya Allu. The goal is a distributed service for evaluating LLM responses
and measuring operational performance.

Current scope: Python packaging, a FastAPI application factory, a liveness
endpoint, API documentation, provisional contracts, an internal token-overlap
baseline engine, an optional sentence-embedding evaluator, and automated tests.
Internal PostgreSQL persistence services are implemented below. Job APIs, Redis
workers, application containers, and CI remain future work.

## Installation

Use Python 3.12. From the repository root:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
```

The lock includes runtime and development dependencies with exact versions and
artifact hashes. The editable installation makes `llm_eval` importable while
reflecting source edits. Existing health and evaluation components need no database
configuration or external services.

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

Tests use FastAPI TestClient to send in-process requests, with no running server,
paid APIs, database, or model downloads. They cover the health response, docs,
OpenAPI contract, and independent factory instances.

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

`src/llm_eval/schemas/evaluation.py` defines data models only. No evaluation
submission, status, or result endpoints exist, and these models are not exposed
in the running application's OpenAPI document. `/health`, `/docs`, and
`/openapi.json` remain the implemented endpoints. Contract unit tests live in
`tests/test_evaluation_schemas.py`.

The proposed lifecycle is submission → queued → processing → completed or failed.
A job may fail before processing starts. Future submission code must generate
unique UUID job identifiers; validating a UUID cannot guarantee uniqueness.
There is no queue, persistence, retry policy, or transition engine yet. The internal
baseline below runs independently of these proposed job contracts.

| Model | Proposed responsibility |
| --- | --- |
| `EvaluationRequest` | Required `prompt`, `response`, and explicit `metrics`; optional `reference_context`. |
| `EvaluationJobResponse` | A queued acknowledgement with `job_id` and `submitted_at`. |
| `EvaluationStatusResponse` | Current state, submission/start/finish times, optional public error. |
| `EvaluationResultResponse` | Completed or failed outcome, independently optional scores and measurements, evaluator provenance. |

Assumptions to review before implementing the asynchronous API:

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
  Failed results may contain partial measurements. `processing_latency_ms` is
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

These contracts may change before the job API is implemented. They are a design
foundation, not evidence that evaluations can be submitted or executed.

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
The fixture may apply the reviewed migration **only to the dedicated test database**
when explicitly opted in. Provisioning that database is a separate step.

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
