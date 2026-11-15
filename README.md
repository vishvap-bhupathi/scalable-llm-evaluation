# Scalable LLM Evaluation and Observability Service

A graduate-level Data Center Scale Computing project by Vishva Bhupathi and
Abhinaya Allu. The goal is a distributed service for evaluating LLM responses
and measuring operational performance.

Current scope: Python packaging, a FastAPI application factory, a liveness
endpoint, API documentation, and automated tests. Evaluation execution, job APIs,
PostgreSQL, Redis workers, Docker, and CI are future work.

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
There is no queue, persistence, evaluator, retry policy, or transition engine yet.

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
  versions are not defined yet. Relevance and faithfulness are independently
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

[Repository](https://github.com/vishvap-bhupathi/scalable-llm-evaluation) ·
[Notion Project HQ](https://app.notion.com/p/419b8643ca7c80f1a301c34c023dfe66)
