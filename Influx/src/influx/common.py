"""
common.py

Shared startup helpers for every process built from this image (the consumer, the
API and the kafka relay): config loading and DB backend selection.

Config comes from environment variables (compose's env_file), falling back to a
local .env file in the working directory for runs outside docker. Names are
case-insensitive: DB_BACKEND -> db_backend, etc.
"""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from influx.db_connectors.base_db import BaseDB
from influx.db_connectors.influx_db import InfluxDB


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # .env also holds vars for other tools (CONTAINER_ENV, ...)
    )

    ### Database
    db_backend: Literal["influx"] = "influx"
    influx_url: str = "http://influxdb2:8086"
    # Org and bucket names are case-sensitive.
    influx_org: str = "testOrg"
    influx_bucket: str = "Data"
    # The token is read from the docker secret, unless INFLUX_TOKEN is set directly.
    influx_token: SecretStr | None = None
    influx_token_file: Path = Path("/run/secrets/influxdb2-admin-token")

    ### Kafka relay
    kafka_bootstrap_servers: str = "kafka-broker:29092"
    kafka_client_id: str = "db_kafka_relay"
    relay_poll_interval_s: float = 1.0
    relay_batch_size: int = 100
    relay_flush_timeout_s: float = 30.0


    ### Kafka consumer
    kafka_group_id: str = "influx_db_backend"
    kafka_topics: list[str] = ["systems.data"]
    consumer_poll_timeout_s: float = 1.0
    consumer_retry_backoff_s: float = 5.0  # wait after a failed write before retrying it
    deadletter_topic: str = "deadletters"  # invalid messages are copied here
    deadletter_timeout_s: float = 10.0  # max wait for kafka to confirm a dead letter

    ### User DB API (db/), to check that systems exist
    user_db_url: str = "http://db_api:80"
    user_db_timeout_s: float = 5.0
    system_cache_ttl_s: float = 60.0 * 60  # time between checks; systems are *mostly* stagnant once known


@lru_cache
def get_settings() -> Settings:
    """Load settings once per process."""
    return Settings()


def influx_token(settings: Settings) -> str:
    """The InfluxDB API token. Raises if it is missing or empty."""
    if settings.influx_token is not None:
        token = settings.influx_token.get_secret_value()
    else:
        token = settings.influx_token_file.read_text(encoding="utf-8")
    token = token.strip().strip('"')
    if not token:
        raise ValueError("The InfluxDB token is empty")
    return token


def setup_db(settings: Settings | None = None) -> BaseDB:
    """Build the DB backend named by DB_BACKEND, connected to INFLUX_URL."""
    settings = settings or get_settings()

    match settings.db_backend:
        case "influx":
            return InfluxDB(
                url=settings.influx_url,
                token=influx_token(settings),
                org=settings.influx_org,
                bucket=settings.influx_bucket,
            )
        case _:
            raise KeyError(f"Bad Key defined for DB backend! {settings.db_backend!r}")
