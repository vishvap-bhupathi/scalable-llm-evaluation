"""Explicitly initialize an empty, isolated demo fixture; never development data."""

import argparse
import os
import stat
import subprocess
from pathlib import Path

from dotenv import dotenv_values
from pydantic import SecretStr
from redis import Redis
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from llm_eval.runtime.config import REVISION, RuntimeSettings
from llm_eval.runtime.validation import validate_resources

ROOT = Path(__file__).resolve().parents[1]
STREAM = "llm-eval:test:runtime:compose-demo"
GROUP = "runtime-test-compose-demo"


def private_file(name: str) -> Path:
    path = ROOT / name
    if (
        not path.is_file()
        or path.is_symlink()
        or stat.S_IMODE(path.stat().st_mode) != 0o600
        or path.stat().st_uid != os.getuid()
        or subprocess.run(
            ["git", "check-ignore", "-q", name], cwd=ROOT, check=False
        ).returncode
    ):
        raise ValueError("Private configuration must be owner-only and Git-ignored.")
    return path


def prepare() -> None:
    raw = dotenv_values(private_file(".env.test"), interpolate=False).get(
        "LLM_EVAL_DATABASE_URL"
    )
    if not raw:
        raise ValueError("Test database setting is missing.")
    url = make_url(raw)
    if (
        url.host != "127.0.0.1"
        or url.port != 55432
        or url.database != "llm_eval_test"
        or url.drivername != "postgresql+psycopg"
        or url.query
    ):
        raise ValueError("Only the dedicated localhost test database is allowed.")
    password_lines = private_file(".redis.test.conf").read_text().splitlines()
    passwords = [
        line.split()[1] for line in password_lines if line.startswith("requirepass ")
    ]
    if len(passwords) != 1 or not passwords[0].isalnum():
        raise ValueError("Expected one generated alphanumeric test Redis password.")
    client = Redis(
        host="127.0.0.1",
        port=56380,
        password=passwords[0],
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    )
    engine = create_engine(
        raw,
        hide_parameters=True,
        connect_args={
            "connect_timeout": 3,
            "options": "-c default_transaction_read_only=on",
        },
    )
    try:
        with engine.connect() as connection:
            if connection.scalar(text("SELECT current_database()")) != "llm_eval_test":
                raise ValueError("Database identity mismatch.")
            if (
                connection.scalar(text("SELECT version_num FROM alembic_version"))
                != REVISION
            ):
                raise ValueError("Database migration mismatch.")
            for table in (
                "evaluation_jobs",
                "evaluation_results",
                "evaluation_outbox",
                "evaluation_attempts",
            ):
                if connection.scalar(text(f"SELECT count(*) FROM {table}")):
                    raise ValueError(
                        "Test database is not empty; do not schedule historical jobs."
                    )
        client.ping()
        run_id = client.info("server")["run_id"]
        # Validate every target and authorization before the first write.
        settings = RuntimeSettings(
            role="worker",
            enabled=True,
            environment="isolated_test",
            authorization="isolated-test-only",
            database_url=SecretStr(raw),
            redis_port=56380,
            redis_password=SecretStr(passwords[0]),
            expected_redis_run_id=run_id,
            stream=STREAM,
            group=GROUP,
        )
        if client.exists(STREAM):
            groups = client.xinfo_groups(STREAM)
            if (
                client.xlen(STREAM)
                or len(groups) != 1
                or groups[0]["name"] != GROUP
                or groups[0]["pending"]
            ):
                raise ValueError(
                    "Existing demo stream is not the designated empty fixture."
                )
        else:
            client.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
        validate_resources(settings)
        docker_url = url.set(host="host.docker.internal").render_as_string(
            hide_password=False
        )
        values = {
            "LLM_EVAL_DATABASE_URL": docker_url,
            "LLM_EVAL_SEMANTIC_ENABLED": "false",
            "LLM_EVAL_RUNTIME_ENABLED": "true",
            "LLM_EVAL_RUNTIME_ENVIRONMENT": "isolated_test",
            "LLM_EVAL_RUNTIME_AUTHORIZATION": "isolated-test-only",
            "LLM_EVAL_RUNTIME_NETWORK_CONTEXT": "docker_host",
            "LLM_EVAL_RUNTIME_DATABASE_URL": docker_url,
            "LLM_EVAL_RUNTIME_REDIS_HOST": "host.docker.internal",
            "LLM_EVAL_RUNTIME_REDIS_PORT": "56380",
            "LLM_EVAL_RUNTIME_REDIS_PASSWORD": passwords[0],
            "LLM_EVAL_RUNTIME_EXPECTED_REDIS_RUN_ID": run_id,
            "LLM_EVAL_RUNTIME_STREAM": STREAM,
            "LLM_EVAL_RUNTIME_GROUP": GROUP,
            "LLM_EVAL_RUNTIME_SEMANTIC_ENABLED": "false",
            "LLM_EVAL_RUNTIME_WORKER_DRAIN_SECONDS": "10",
        }
        path = ROOT / ".env.demo"
        if path.exists():
            private_file(".env.demo")
        # Dollar expansion is disabled by Compose's raw env-file format.
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as file:
            file.write("".join(f"{key}={value}\n" for key, value in values.items()))
        print("Prepared owner-only .env.demo and the reusable empty test stream/group.")
        print(
            "No evaluation jobs were created. Development resources were not accessed."
        )
    finally:
        client.close()
        engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--initialize-test-fixture", action="store_true", required=True)
    parser.parse_args()
    try:
        prepare()
    except Exception:
        raise SystemExit(
            "Demo preparation failed; check isolated targets and private settings. "
            "Secrets suppressed."
        ) from None


if __name__ == "__main__":
    main()
