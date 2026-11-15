"""Explicit synchronous engine/session construction; no global connections."""

from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker

from llm_eval.config import DatabaseSettings


def build_engine(settings: DatabaseSettings) -> Engine:
    """Construct a pool; first database I/O occurs when a session needs it."""
    return create_engine(
        settings.database_url.get_secret_value(),
        echo=False,
        hide_parameters=True,
        isolation_level="READ COMMITTED",
        pool_size=5,
        max_overflow=0,
        pool_pre_ping=True,
        connect_args={"options": "-c timezone=UTC", "connect_timeout": 10},
    )


def build_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(engine, expire_on_commit=False)
