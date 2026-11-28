"""Explicit cleanup of manifest-owned synthetic data after demo containers stop."""

import argparse
import json
import subprocess
from uuid import UUID

from dotenv import dotenv_values
from prepare_demo import GROUP, ROOT, STREAM, private_file
from redis import Redis
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url


def cleanup() -> None:
    running = subprocess.check_output(
        [
            "docker",
            "ps",
            "-q",
            "--filter",
            "label=com.docker.compose.project=llm-eval-demo",
        ],
        text=True,
    )
    if running.strip():
        raise ValueError("stop demo applications before cleanup")
    raw = dotenv_values(private_file(".env.test"), interpolate=False)[
        "LLM_EVAL_DATABASE_URL"
    ]
    url = make_url(raw)
    if (
        url.drivername != "postgresql+psycopg"
        or url.host != "127.0.0.1"
        or url.port != 55432
        or url.database != "llm_eval_test"
        or url.query
    ):
        raise ValueError("isolated database required")
    demo = dotenv_values(private_file(".env.demo"), interpolate=False)
    if (
        demo["LLM_EVAL_RUNTIME_STREAM"] != STREAM
        or demo["LLM_EVAL_RUNTIME_GROUP"] != GROUP
        or demo["LLM_EVAL_RUNTIME_REDIS_PORT"] != "56380"
        or demo["LLM_EVAL_RUNTIME_AUTHORIZATION"] != "isolated-test-only"
    ):
        raise ValueError("isolated demo configuration required")
    owned = {}
    for manifest in (ROOT / "data/demo-results").glob("demo-*.json"):
        for record in json.loads(manifest.read_text())["records"]:
            if record.get("job_id"):
                key = record["idempotency_key"]
                if not key.startswith("demo-"):
                    raise ValueError("unexpected ownership manifest")
                owned[str(UUID(record["job_id"]))] = key
    client = Redis(
        host="127.0.0.1",
        port=56380,
        password=demo["LLM_EVAL_RUNTIME_REDIS_PASSWORD"],
        decode_responses=True,
        socket_timeout=3,
        socket_connect_timeout=2,
    )
    engine = create_engine(
        raw, hide_parameters=True, connect_args={"connect_timeout": 3}
    )
    try:
        if (
            client.info("server")["run_id"]
            != demo["LLM_EVAL_RUNTIME_EXPECTED_REDIS_RUN_ID"]
        ):
            raise ValueError("Redis identity changed")
        if client.exists(STREAM):
            groups = client.xinfo_groups(STREAM)
            if len(groups) != 1 or groups[0]["name"] != GROUP or groups[0]["pending"]:
                raise ValueError("unknown group or pending work")
            if any(
                fields.get("job_id") not in owned for _, fields in client.xrange(STREAM)
            ):
                raise ValueError("unowned stream messages")
        with engine.begin() as connection:
            actual = connection.execute(text("SELECT current_database()")).scalar_one()
            if actual != "llm_eval_test":
                raise ValueError("database identity mismatch")
            sessions = connection.execute(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname=current_database() AND pid<>pg_backend_pid()"
                )
            ).scalar_one()
            if sessions:
                raise ValueError("other test sessions are active")
            rows = connection.execute(
                text("SELECT id::text, idempotency_key, status FROM evaluation_jobs")
            ).all()
            if any(
                job_id not in owned
                or key != owned[job_id]
                or status not in {"completed", "failed"}
                for job_id, key, status in rows
            ):
                raise ValueError("unowned or nonterminal records; refusing cleanup")
            for job_id, key in owned.items():
                connection.execute(
                    text(
                        "DELETE FROM evaluation_jobs "
                        "WHERE id=:id AND idempotency_key=:key"
                    ),
                    {"id": UUID(job_id), "key": key},
                )
        client.delete(STREAM)
        print(
            f"Removed {len(rows)} manifest-owned test jobs and the designated stream."
        )
        print("Development resources and unrelated data were not touched.")
    finally:
        engine.dispose()
        client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--remove-test-owned-records", action="store_true", required=True
    )
    parser.parse_args()
    try:
        cleanup()
    except Exception:
        raise SystemExit("Cleanup refused or failed; secrets suppressed.") from None


if __name__ == "__main__":
    main()
