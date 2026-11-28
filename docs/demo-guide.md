# Five-minute demonstration

Use the isolated Compose demo only. Keep PostgreSQL on 55432, test Redis on
56380, and the API on 18000. Development processing remains unauthorized.
Complete the [initial setup](../README.md#quick-start-isolated-local-demo) before
presenting; do not regenerate settings while demonstration records exist.

## 0:00–0:45 — Explain the architecture

“This service separates HTTP requests from evaluation execution. FastAPI commits
a job and an outbox event together in PostgreSQL. A dispatcher publishes an
identifier-only Redis Streams notification. A worker claims the job in PostgreSQL,
evaluates it in a scoring child process, and commits the result before
acknowledging Redis. Maintenance handles abandoned jobs and missing notifications.”

Show the architecture diagram in the README. Point out the four application
services: API, dispatcher, worker, and maintenance. PostgreSQL is authoritative;
Redis transports notifications.

## 0:45–1:15 — Show Docker startup

With the image and private `.env.demo` already prepared:

```sh
docker compose -f compose.demo.yaml up -d --no-build api dispatcher worker maintenance
docker compose -f compose.demo.yaml ps
```

Show all four healthy services and the localhost-only API port. One worker is
sufficient. A fresh build, when needed, is:

```sh
docker compose -f compose.demo.yaml build api
```

Do not display `.env.demo`, resolved Compose environment output, or container
inspection output containing credentials.

## 1:15–2:15 — Submit through Swagger UI

Open <http://127.0.0.1:18000/docs>. Expand `POST /evaluations`, select **Try it out**,
and enter:

```json
{
  "prompt": "alpha beta",
  "response": "beta gamma",
  "metrics": ["relevance"],
  "evaluator": "jaccard"
}
```

Set `Idempotency-Key` to a new presentation-specific value. Execute and show HTTP
202, the persisted job ID, and the Location header. Explain that 202 acknowledges
durable acceptance; it does not claim evaluation has finished.

## 2:15–3:00 — Retrieve the automatic result

Copy the job ID into `GET /evaluations/{job_id}/status`, then
`GET /evaluations/{job_id}`. Pending results return 202. Once complete, show HTTP
200, `status: "completed"`, evaluator method/version, and:

```json
{"relevance_score": 0.3333333333333333}
```

There is one shared token (`beta`) and three unique tokens (`alpha`, `beta`,
`gamma`), giving Jaccard similarity 1/3. The worker may finish before the first
poll; do not imply every lifecycle state was observed. Nothing manually invokes
`dispatch_once()` or `run_once()`. Missing provider measurements remain null.

## 3:00–4:00 — Explain reliability

Resubmit the identical body with the same key: the API returns the same job and
its current persisted status. Change the response while retaining that key:
expect HTTP 409. Optional repeatable HTTP verification:

```sh
.venv/bin/python scripts/demo_smoke.py
```

Explain these verified mechanisms without disrupting the live presentation:

- Atomic job/outbox creation prevents a committed submission from losing its
  initial delivery intent.
- At-least-once delivery permits duplicates; database claims, versions, tokens,
  and leases prevent competing workers from finalizing the same attempt.
- Heartbeats renew ownership while the child scores. Deadlines bound evaluation;
  Docker init and container teardown add process cleanup protection.
- Expired attempts are recovered, with at most three execution attempts.
  Notification redelivery alone does not consume an attempt.
- Redis acknowledgement follows durable completion. Reconciliation repairs
  missing notifications; it does not reopen terminal jobs.

The prior complete suite passed 1,087 tests, including 216 integration tests.
Do not simulate outages or kill infrastructure during this five-minute demo.

## 4:00–5:00 — Present measured scaling and limitations

Show the [recorded experiment](benchmark-results.md), not a fresh benchmark:

| Workers | Completed | Throughput | Median / p95 latency |
|---|---:|---:|---:|
| 1 | 60/60 | 0.883 jobs/s | 12.86 / 14.51 s |
| 3 | 60/60 | 2.134 jobs/s | 5.31 / 7.05 s |

“Three workers delivered 2.42× throughput in this small local experiment with
12 clients. Latency includes submission, queueing, process startup, and polling.
This is not a production capacity estimate.”

Close with the current scope: Jaccard is a lexical baseline, not semantic or
factual evaluation. Semantic workers, authentication, tenant isolation, and
production monitoring remain future work. Development processing is disabled.

After the presentation, stop only application services if desired:

```sh
docker compose -f compose.demo.yaml down
```

Do not delete volumes. Manually submitted Swagger jobs are not covered by the
synthetic-run cleanup manifests; preserve them unless cleanup is separately
reviewed. Do not run integration tests concurrently with the demo.
