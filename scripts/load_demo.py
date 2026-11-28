"""Small HTTP load experiment for the isolated Compose demo, not a quality benchmark."""

import argparse
import json
import math
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx

BASE = "http://127.0.0.1:18000"
PAYLOAD = {
    "prompt": "alpha beta",
    "response": "beta gamma",
    "metrics": ["relevance"],
    "evaluator": "jaccard",
}


def evaluate(client: httpx.Client, key: str, timeout: float) -> dict:
    started = time.monotonic()
    job_id = None
    try:
        submitted = client.post(
            f"{BASE}/evaluations", json=PAYLOAD, headers={"Idempotency-Key": key}
        )
        submitted.raise_for_status()
        if submitted.status_code != 202:
            raise ValueError("unexpected acknowledgement")
        job_id = submitted.json()["job_id"]
        while time.monotonic() - started < timeout:
            response = client.get(f"{BASE}/evaluations/{job_id}")
            response.raise_for_status()
            result = response.json()
            if response.status_code == 200:
                good = result["status"] == "completed" and math.isclose(
                    result["relevance_score"], 1 / 3, abs_tol=1e-9
                )
                return {
                    "job_id": job_id,
                    "idempotency_key": key,
                    "completed": good,
                    "latency_seconds": time.monotonic() - started,
                }
            time.sleep(0.1)
        raise TimeoutError("demo completion timeout")
    except (httpx.HTTPError, ValueError, KeyError, TimeoutError):
        return {"job_id": job_id, "idempotency_key": key, "completed": False}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=30)
    parser.add_argument("--clients", type=int, default=12)
    parser.add_argument(
        "--label", choices=["one-worker", "three-workers"], required=True
    )
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 1000 or not 1 <= args.clients <= 32:
        parser.error("jobs must be 1..1000 and clients 1..32")
    if not 1 <= args.timeout <= 300:
        parser.error("timeout must be 1..300 seconds")
    run_id = "demo-" + uuid4().hex
    with httpx.Client(timeout=10, trust_env=False) as client:
        client.get(BASE + "/health").raise_for_status()
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=args.clients) as pool:
            records = list(
                pool.map(
                    lambda index: evaluate(client, f"{run_id}-{index}", args.timeout),
                    range(args.jobs),
                )
            )
        elapsed = time.monotonic() - started
    latencies = sorted(r["latency_seconds"] for r in records if r["completed"])
    result = {
        "label": args.label,
        "time_utc": datetime.now(UTC).isoformat(),
        "jobs": args.jobs,
        "clients": args.clients,
        "completed": len(latencies),
        "failed_or_timed_out": args.jobs - len(latencies),
        "elapsed_seconds": elapsed,
        "throughput_jobs_per_second": len(latencies) / elapsed,
        "latency_p50_seconds": statistics.median(latencies) if latencies else None,
        "latency_p95_seconds": latencies[math.ceil(len(latencies) * 0.95) - 1]
        if latencies
        else None,
        "methodology": "client-observed POST-to-terminal GET, 100ms polling, no warmup",
        "records": records,
    }
    directory = Path(__file__).resolve().parents[1] / "data" / "demo-results"
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / f"{run_id}.json"
    destination.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k != "records"}, indent=2))
    print(f"Record manifest: {destination}")
    if len(latencies) != args.jobs:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
