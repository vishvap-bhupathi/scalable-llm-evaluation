# Recorded local scaling experiment

This reviewed summary records the existing experiment; no benchmark was rerun
for the portfolio review. Raw local manifests remain Git-ignored under
`data/demo-results/`; no credentials, raw job records, or local backups are
published here.

Platform: Apple Silicon, Docker Desktop, Python 3.12 application image.
Each run submitted 60 synthetic Jaccard jobs through the HTTP API with 12 clients.
Each input used prompt `alpha beta`, response `beta gamma`, and relevance only;
the expected score was 1/3. Idempotency keys were unique for each job.

The load script measures POST-to-terminal-GET latency with 100ms polling and no
warmup. Throughput is completed jobs divided by whole-run elapsed time. The
median uses the observed samples; p95 uses the nearest-rank method. A failed
or timed-out count also includes incorrect results/HTTP failures in the script.

## one-worker

- Recorded timestamp (UTC): `2026-11-28T21:46:39.921216+00:00`.
- Completed: 60/60; failed or timed out: 0.
- Elapsed time: 67.955110 seconds.
- Throughput: 0.882935814 jobs/second.
- Median latency: 12.856959 seconds.
- p95 latency: 14.505156 seconds.
- Local manifest basename: `demo-ed3027f49dd84e8e8dd95df3d5a0af36.json`.
- Manifest SHA-256: `4c6d25993b55b3419dd74d2625aeec6c6e2ac8e745d851c6d8404ad3a19d7bba`.

## three-workers

- Recorded timestamp (UTC): `2026-11-28T21:57:34.481730+00:00`.
- Completed: 60/60; failed or timed out: 0.
- Elapsed time: 28.110639 seconds.
- Throughput: 2.134423208 jobs/second.
- Median latency: 5.314927 seconds.
- p95 latency: 7.046566 seconds.
- Local manifest basename: `demo-dfb88deaeb8e4abc9481b1cd4caacd49.json`.
- Manifest SHA-256: `e55f22a09dc4c475e96cabdb735952a91a00a188a1f58abeea3544bb2a748356`.

## Interpretation and reproduction

Observed throughput ratio: **2.4174×**, reported as **2.42×**.
Both runs completed all 60 jobs. These are one local run per configuration,
not repeated trials or a statistically validated capacity claim. Docker CPU
limits, polling, queue waiting, database/Redis overhead, and spawning a scoring
child for every job all contribute to these measurements. Evaluator-only
`processing_latency_ms` is a different measurement.

Resource observations were individual Docker stats samples: one worker used
48.73% CPU / 98.92 MiB; the three workers sampled 50.55–61.60% CPU and
75.72–100.10 MiB each. These are not peak/average measurements, and 100% CPU
means one core in Docker's reporting.

See the [README scaling commands](../README.md#reproducible-scaling-experiment)
and `scripts/load_demo.py` to reproduce on isolated resources. New results will
vary. Do not run during another test session, and do not activate development
processing to reproduce the experiment. No claim about semantic relevance or
LLM response quality follows from these throughput measurements.
