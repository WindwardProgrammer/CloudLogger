"""
kafka_relay.py

Outbox relay: polls the outbox for unpublished events, produces them onto kafka,
and marks them published only once kafka confirms delivery.

Run as its own process/container:  python -m db.kafka_relay

Each batch runs inside one DB session. Events kafka rejects (or doesn't confirm
before the flush timeout) stay unpublished and are retried next poll, so delivery is
at-least-once: consumers should dedupe on the "source" header plus the message key (the
outbox id). The key alone is not enough: every service counts its ids from 1.
"""

import asyncio
import json
import signal
from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer

from db.common import Settings, get_settings, setup_db
from db.db_connectors.base_db import BaseDB
from db.models import EventSchema


# Names this service to consumers. Changing it makes old events look new to them.
SOURCE = "db"


def producer_conf(settings: Settings) -> dict:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": settings.kafka_client_id,
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 1000,
    }


async def relay_batch(
    db: BaseDB, producer: Producer, batch_size: int, flush_timeout_s: float
) -> int:
    """Publish one batch of pending outbox events. Returns how many were published."""
    with db.session() as session:
        events: list[EventSchema] = await db.get_outbox_events(
            session, pending=True, limit=batch_size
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
                headers={"source": SOURCE},
                # bind event.id now; a bare lambda would capture the loop variable.
                on_delivery=lambda err, msg, event_id=event.id: on_delivery(
                    err, msg, event_id
                ),
            )

        # Wait for kafka's delivery reports. Anything not in `delivered` afterwards
        # stays pending and is retried next poll.
        producer.flush(flush_timeout_s)

        now = datetime.now(UTC)
        for event in events:
            if event.id in delivered:
                event.published_ts = now
                await db.update_outbox_event(session, event)

        session.commit()
        return len(delivered)


async def main() -> None:
    settings = get_settings()
    db: BaseDB = setup_db(settings)
    producer = Producer(producer_conf(settings))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows dev boxes; the container is Linux.
            pass

    while not stop.is_set():
        try:
            published = await relay_batch(
                db, producer, settings.relay_batch_size, settings.relay_flush_timeout_s
            )

        except Exception as e:  #noqa: BLE001 # keep the relay alive; the batch is retried next poll.
            print(f"Relay batch failed: {e!r}")
            published = 0

        if published == 0:
            # Nothing to do (or an error); wait before polling again.
            try:
                await asyncio.wait_for(stop.wait(), timeout=settings.relay_poll_interval_s)
            except TimeoutError:
                pass

    producer.flush(settings.relay_flush_timeout_s)


if __name__ == "__main__":
    asyncio.run(main())
