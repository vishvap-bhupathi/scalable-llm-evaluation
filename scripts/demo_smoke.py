"""Verify Swagger endpoints and duplicate-safe automatic processing over HTTP."""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import httpx
from load_demo import BASE, PAYLOAD


def main() -> None:
    key = "demo-smoke-" + uuid4().hex
    with httpx.Client(timeout=10, trust_env=False) as client:
        for path in ("/health", "/docs", "/openapi.json"):
            assert client.get(BASE + path).status_code == 200
        paths = client.get(BASE + "/openapi.json").json()["paths"]
        assert all(
            path in paths
            for path in (
                "/evaluations",
                "/evaluations/{job_id}",
                "/evaluations/{job_id}/status",
            )
        )

        def submit(_: int) -> str:
            response = client.post(
                BASE + "/evaluations",
                json=PAYLOAD,
                headers={"Idempotency-Key": key},
            )
            assert response.status_code == 202
            body = response.json()
            assert response.headers["Location"] == (
                f"/evaluations/{body['job_id']}/status"
            )
            return body["job_id"]

        with ThreadPoolExecutor(max_workers=4) as pool:
            ids = list(pool.map(submit, range(4)))
        assert len(set(ids)) == 1
        job_id = ids[0]
        directory = Path(__file__).resolve().parents[1] / "data/demo-results"
        directory.mkdir(parents=True, exist_ok=True)
        manifest = directory / f"{key}.json"
        manifest.write_text(
            json.dumps({"records": [{"job_id": job_id, "idempotency_key": key}]})
        )
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            response = client.get(f"{BASE}/evaluations/{job_id}")
            if response.status_code == 200:
                break
            assert response.status_code == 202
            time.sleep(0.1)
        assert response.status_code == 200
        result = response.json()
        assert result["status"] == "completed"
        assert abs(result["relevance_score"] - 1 / 3) < 1e-9
        assert result["faithfulness_score"] is None
        replay = client.post(
            BASE + "/evaluations", json=PAYLOAD, headers={"Idempotency-Key": key}
        )
        assert replay.status_code == 202
        assert replay.json()["status"] == "completed"
        conflict = client.post(
            BASE + "/evaluations",
            json=PAYLOAD | {"response": "different"},
            headers={"Idempotency-Key": key},
        )
        assert conflict.status_code == 409
        print("Swagger/docs and all routes: available.")
        print("Four concurrent matching POSTs: one job; terminal replay: completed.")
        print("Conflicting replay: HTTP 409.")
        print(json.dumps(result, indent=2))
        print(f"Record manifest: {manifest}")


if __name__ == "__main__":
    main()
