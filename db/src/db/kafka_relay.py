"""
kafka_relay.py

Outbox relay: polls the outbox for unpublished events, produces them onto kafka,
and marks them published only once kafka confirms delivery.

Run as its own process/container:  python -m db.kafka_relay

Each batch runs inside one DB session. Events kafka rejects (or doesn't confirm
before the flush timeout) stay unpublished and are retried next poll, so delivery is
at-least-once: consumers should dedupe on the message key (the outbox id).
"""

import asyncio
import json
import os
import signal
from datetime import datetime

from confluent_kafka import KafkaError, Message, Producer

from db.db_connectors.base_db import BaseDB
from db.db_connectors.sqlite_db import SQLiteDB
from db.models import EventSchema

# todo: have the conf load from env instead
conf = {
    "bootstrap.servers": "host1:9092,host2:9092",
    "client.id": "db_kafka_relay",
    "acks": "all",
    "retries": 5,
    "retry.backoff.ms": 1000,
}

POLL_INTERVAL_S: float = 1.0
BATCH_SIZE: int = 100
FLUSH_TIMEOUT_S: float = 30.0


def setup_db() -> BaseDB:
    """
    Quick helper to process the ENV and get the backend to user.
    ENv vals:
    "sqlite": use sqlite
    other: raise KeyError
    """
    ENV_DB_BACKEND: str = (os.getenv("DB_BACKEND") or "").strip().lower()

    match ENV_DB_BACKEND:
        case "sqlite":
            # sqlite DB load here.
            return SQLiteDB()
        case _:
            raise KeyError(f"Bad Key defined for DB backend! {ENV_DB_BACKEND!r}")


async def relay_batch(db: BaseDB, producer: Producer) -> int:
    """Publish one batch of pending outbox events. Returns how many were published."""
    with db.session() as session:
        events: list[EventSchema] = await db.get_outbox_events(
            session, pending=True, limit=BATCH_SIZE
        )
        if not events:
            return 0

        delivered: set[int] = set()

        def on_delivery(err: KafkaError | None, msg: Message, event_id: int) -> None:
            if err is not None:
                print(f"Failed to deliver outbox event {event_id}: {err}")
            else:
                delivered.add(event_id)

        for event in events:
            producer.produce(
                topic=event.event_type,
                key=str(event.id),
                value=json.dumps(event.payload, default=str),
                # bind event.id now; a bare lambda would capture the loop variable.
                on_delivery=lambda err, msg, event_id=event.id: on_delivery(
                    err, msg, event_id
                ),
            )

        # Wait for kafka's delivery reports. Anything not in `delivered` afterwards
        # stays pending and is retried next poll.
        producer.flush(FLUSH_TIMEOUT_S)

        now = datetime.now()
        for event in events:
            if event.id in delivered:
                event.published_ts = now
                await db.update_outbox_event(session, event)

        session.commit()
        return len(delivered)


async def main() -> None:
    db: BaseDB = setup_db()
    producer = Producer(conf)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows dev boxes; the container is Linux.
            pass

    while not stop.is_set():
        try:
            published = await relay_batch(db, producer)

        except Exception as e:  #noqa: BLE001 # keep the relay alive; the batch is retried next poll.
            print(f"Relay batch failed: {e!r}")
            published = 0

        if published == 0:
            # Nothing to do (or an error); wait before polling again.
            try:
                await asyncio.wait_for(stop.wait(), timeout=POLL_INTERVAL_S)
            except TimeoutError:
                pass

    producer.flush(FLUSH_TIMEOUT_S)


if __name__ == "__main__":
    asyncio.run(main())
