"""Configuration tests require neither PostgreSQL nor Docker."""

import importlib
from pathlib import Path

import psycopg
import pytest
import sqlalchemy
from pydantic import SecretStr, ValidationError
from sqlalchemy.engine import make_url

from llm_eval.config import DatabaseSettings

URL = "postgresql+psycopg://test_user:test_password@127.0.0.1:55432/unit_test_db"


@pytest.fixture(autouse=True)
def clear_database_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)


def test_explicit_valid_url() -> None:
    settings = DatabaseSettings(database_url=URL)
    assert isinstance(settings.database_url, SecretStr)
    assert settings.database_url.get_secret_value() == URL


def test_database_url_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", URL)
    assert DatabaseSettings().database_url.get_secret_value() == URL


def test_explicit_value_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "invalid")
    assert DatabaseSettings(database_url=URL).database_url.get_secret_value() == URL


def test_missing_configuration() -> None:
    with pytest.raises(ValidationError):
        DatabaseSettings()


def test_unprefixed_environment_is_not_used(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", URL)
    with pytest.raises(ValidationError):
        DatabaseSettings()


@pytest.mark.parametrize(
    "url",
    [
        "",
        " ",
        "not-a-url",
        "sqlite:///local.db",
        "postgresql://user:password@localhost/db",
        "postgresql+asyncpg://user:password@localhost/db",
        "postgresql+psycopg://user:password@localhost",
        "postgresql+psycopg://user:password@/db",
        "postgresql+psycopg://localhost/db",
        "postgresql+psycopg://user@localhost/db",
        "postgresql+psycopg://user:password@localhost:abc/db",
        "postgresql+psycopg://user:password@localhost:0/db",
        "postgresql+psycopg://user:password@localhost:65536/db",
    ],
)
def test_invalid_configuration(url: str) -> None:
    with pytest.raises(ValidationError):
        DatabaseSettings(database_url=url)


def test_invalid_environment_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "sqlite:///wrong.db")
    with pytest.raises(ValidationError):
        DatabaseSettings()


def test_secret_representations_are_masked() -> None:
    settings = DatabaseSettings(database_url=URL)
    for rendered in (
        str(settings),
        repr(settings),
        settings.model_dump_json(),
        str(settings.model_dump()),
    ):
        assert URL not in rendered
        assert "test_password" not in rendered


def test_validation_error_text_hides_secret() -> None:
    invalid = "postgresql+asyncpg://user:private_password@localhost/db"
    with pytest.raises(ValidationError) as caught:
        DatabaseSettings(database_url=invalid)
    assert invalid not in str(caught.value)
    assert "private_password" not in str(caught.value)


def test_percent_encoded_password_and_default_port() -> None:
    raw = "postgresql+psycopg://user:p%40ss%2Fword@localhost/db"
    settings = DatabaseSettings(database_url=raw)
    url = make_url(settings.database_url.get_secret_value())
    assert url.password == "p@ss/word"
    assert url.port is None


def test_dotenv_loading_is_explicit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(f"LLM_EVAL_DATABASE_URL={URL}\n")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValidationError):
        DatabaseSettings()
    assert DatabaseSettings(_env_file=env_file).database_url.get_secret_value() == URL
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", URL.replace("unit_test_db", "override"))
    settings = DatabaseSettings(_env_file=env_file)
    assert settings.database_url.get_secret_value().endswith("/override")


def test_import_and_settings_do_not_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected(*args: object, **kwargs: object) -> None:
        pytest.fail("configuration must not create an engine or connect")

    monkeypatch.setattr(sqlalchemy, "create_engine", unexpected)
    monkeypatch.setattr(psycopg, "connect", unexpected)
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "invalid")
    import llm_eval.config as config

    importlib.reload(config)
    config.DatabaseSettings(database_url=URL)
    from llm_eval.main import create_app

    assert create_app().title
