"""
common.py

Shared startup helpers for every process built from this image (the API and the
kafka relay): config loading and DB backend selection.

Config comes from environment variables (compose's env_file), falling back to a
local .env file in the working directory for runs outside docker. Names are
case-insensitive: DB_BACKEND -> db_backend, etc.
"""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict

from influx.db_connectors.base_db import BaseDB
from influx.db_connectors.sql_db import SQLDB


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # .env also holds vars for other tools (CONTAINER_ENV, ...)
    )

    ### Database
    # Required: no default, so a missing/typo'd value fails loudly at startup.
    db_backend: Literal["sqlite", "postgres"]
    database_url: str = "sqlite:////code/data/app.db"  # on the db_data volume

    ### Kafka relay
    kafka_bootstrap_servers: str = "kafka-broker:29092"
    kafka_client_id: str = "db_kafka_relay"
    relay_poll_interval_s: float = 1.0
    relay_batch_size: int = 100
    relay_flush_timeout_s: float = 30.0


    ### Kafka consumer
    kafka_group_id: str = "influx_db_backend"


@lru_cache
def get_settings() -> Settings:
    """Load settings once per process."""
    return Settings()  # type: ignore[call-arg]  # required fields come from env


def setup_db(settings: Settings | None = None) -> BaseDB:
    """Build the DB backend named by DB_BACKEND, connected to DATABASE_URL."""
    settings = settings or get_settings()

    match settings.db_backend:
        case "sqlite" | "postgres":
            # Same SQLAlchemy implementation; DATABASE_URL picks the dialect.
            return SQLDB(settings.database_url)
        case _:
            raise KeyError(f"Bad Key defined for DB backend! {settings.db_backend!r}")
