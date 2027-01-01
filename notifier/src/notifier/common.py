"""
common.py

Shared startup helpers for every process built from this image (the consumer, and
later the dispatcher/sender): config loading and DB backend selection.

Config comes from environment variables (compose's env_file), falling back to a
local .env file in the working directory for runs outside docker. Names are
case-insensitive: DB_BACKEND -> db_backend, etc. List values are JSON:
    KAFKA_TOPICS = ["^alerts\\..*", "users.userChanged"]
"""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict

from notifier.db_connectors.base_db import BaseDB
from notifier.db_connectors.sql_db import SQLDB


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # .env also holds vars for other tools (CONTAINER_ENV, ...)
    )

    ### Database
    # Required: no default, so a missing/typo'd value fails loudly at startup.
    db_backend: Literal["sqlite", "postgres"]
    database_url: str = "sqlite:////code/data/notifier.db"

    ### Kafka consumer
    kafka_bootstrap_servers: str = "kafka-broker:29092"
    kafka_group_id: str = "notifier"
    # Entries starting with ^ are regex subscriptions: new matching topics are picked
    # up as they are created, so alerts.<channel> topics need no config change.
    kafka_topics: list[str] = [r"^alerts\..*", r"^users\..*"]
    consumer_batch_size: int = 100
    consumer_poll_timeout_s: float = 1.0
    consumer_retry_backoff_s: float = 5.0  # wait after a failed batch before re-reading it

    ### Dispatcher (inbox -> deliveries)
    dispatch_batch_size: int = 100
    dispatch_poll_interval_s: float = 1.0  # wait when the inbox has no pending alerts
    dispatch_retry_backoff_s: float = 5.0  # wait after a failed batch before retrying it

    ### User DB API (who to alert for a system)
    user_db_url: str = "http://db_api:80"
    user_db_timeout_s: float = 5.0
    recipient_cache_ttl_s: float = 60.0  # changed recipients take up to this long to apply

    ### Senders (deliveries -> providers), run on a thread pool inside the dispatcher
    sender_workers: int = 4  # threads; keep below the DB pool size (5 + 10 overflow)
    sender_claim_interval_s: float = 1.0  # wait when nothing is due or all workers are busy
    sender_lease_s: float = 60.0  # a claim expires after this; keep well above timeouts
    sender_max_attempts: int = 5  # after this many failed attempts: FAILURE_PERMANENT
    sender_backoff_base_s: float = 10.0  # first retry after ~this; doubles each attempt
    sender_backoff_max_s: float = 600.0
    webhook_timeout_s: float = 10.0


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
