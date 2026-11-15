"""Explicit database configuration without import-time settings or connections."""

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


class DatabaseSettings(BaseSettings):
    """Validate a secret connection URL without creating an engine/connection."""

    model_config = SettingsConfigDict(
        env_prefix="LLM_EVAL_",
        env_file=None,
        extra="forbid",
        hide_input_in_errors=True,
    )

    database_url: SecretStr = Field(repr=False)

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        raw = value.get_secret_value()
        try:
            url = make_url(raw)
        except (ArgumentError, ValueError):
            raise ValueError("database URL could not be parsed") from None
        if url.drivername != "postgresql+psycopg":
            raise ValueError("database URL must use postgresql+psycopg")
        if not all(
            part and part.strip()
            for part in (url.host, url.database, url.username, url.password)
        ):
            raise ValueError("database URL requires host, database, user, and password")
        if url.port is not None and not 1 <= url.port <= 65535:
            raise ValueError("database URL port must be between 1 and 65535")
        return value


class ApplicationSettings(BaseSettings):
    """Optional database wiring and an independent semantic capability flag."""

    model_config = SettingsConfigDict(
        env_prefix="LLM_EVAL_", env_file=None, extra="forbid", hide_input_in_errors=True
    )
    database_url: SecretStr | None = Field(default=None, repr=False)
    semantic_enabled: bool = False

    @field_validator("database_url")
    @classmethod
    def validate_optional_url(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None:
            DatabaseSettings(database_url=value)
        return value
