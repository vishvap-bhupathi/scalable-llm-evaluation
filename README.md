# Scalable LLM Evaluation and Observability Service

A graduate-level Data Center Scale Computing project by Vishva Bhupathi and
Abhinaya Allu. The goal is a distributed service for evaluating LLM responses
and measuring operational performance.

Current scope: Python packaging, a FastAPI application factory, a liveness
endpoint, API documentation, provisional contracts, an internal token-overlap
baseline engine, an optional sentence-embedding evaluator, and automated tests.
Job APIs, PostgreSQL, Redis workers, Docker, and CI are future work.

## Installation

Use Python 3.12. From the repository root:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
```

The lock includes runtime and development dependencies with exact versions and
artifact hashes. The editable installation makes `llm_eval` importable while
reflecting source edits. No environment variables or external services are needed.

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
- Error information is optional and allowed only for failed jobs. Future service
  code must sanitize public error messages; schema validation does not redact
  secrets. Error codes use lowercase identifiers.
- Token usage refers to evaluation work, not automatically the original LLM
  generation. Input/output counts may independently be unknown. Estimated cost
  is in USD. Metadata can identify evaluator name/version, model, and pricing
  version; missing provenance remains unknown. Pricing and accounting methods
  are not implemented.
- Unknown fields are rejected to catch client spelling mistakes. UUIDs and enums
  validate values, but no cross-record check links results to requested metrics
  yet. Those checks belong with future job storage/execution.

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

[Repository](https://github.com/vishvap-bhupathi/scalable-llm-evaluation) ·
[Notion Project HQ](https://app.notion.com/p/419b8643ca7c80f1a301c34c023dfe66)
