
"""
consumer.py

Inbox consumer: pulls new events from kafka and loads them onto the server for processing.

Run as its own process/container:  python -m notifier.consumer

Per message: store it in the inbox (one DB transaction), then commit its offset.
- Stored or already stored (redelivery): commit.
- Invalid (bad JSON, no key, ...): logged and committed; it would never succeed.
- DB error: not committed; the consumer rewinds to the message and retries it.
A crash between the DB commit and the offset commit just means kafka redelivers the
message, and the inbox's unique (source, source_id) drops the repeat.
"""

import asyncio
import json
import signal

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)
from pydantic import ValidationError

from notifier.common import Settings, get_settings, setup_db
from notifier.db_connectors.base_db import BaseDB
from notifier.models import UNKNOWN_SOURCE, InboxSchema


def consumer_conf(settings: Settings) -> dict:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }


def rewind_to(consumer: Consumer, message: Message) -> None:
    """Make `message` the next one the consumer returns.

    After poll(), the client's position is already past the message. Without a rewind,
    a message that failed would be skipped, and the next commit would make it permanent.
    """
    topic, partition, offset = message.topic(), message.partition(), message.offset()
    # Typed as optional because error events may lack them; data messages always have them.
    if topic is None or partition is None or offset is None:
        raise ValueError(f"Cannot rewind to a message without a position: {message!r}")
    consumer.seek(TopicPartition(topic, partition, offset))


def message_source(message: Message) -> str:
    """The service that sent the message, from its "source" header.
    Raises UnicodeDecodeError if the header isn't text."""
    for name, value in message.headers() or []:
        if name == "source" and value is not None:
            return value.decode("utf-8") if isinstance(value, bytes) else value
    return UNKNOWN_SOURCE


async def process_message(db: BaseDB, message: Message) -> bool:
    """Store one kafka message in the inbox.

    The relay sends the outbox id as the message key, the event type as the topic,
    only the event payload (JSON) as the value, and its own name in the "source" header;
    the id is NOT inside the payload.

    Returns False for a message that can't be turned into an InboxSchema (missing key
    or topic, non-JSON value, non-numeric key, malformed source). Returns True once the event is in the
    inbox, including when an earlier delivery of it is already there.
    Database errors are not caught: they propagate to the caller.
    """
    topic = message.topic()
    key = message.key()
    if topic is None or key is None:
        print(f"Received message without topic/key: topic={topic!r} key={key!r}")
        return False

    raw = message.value()
    try:
        # A None payload is valid: the relay sends json.dumps(None) == "null" for events
        # without one, and a message with no value at all means the same thing.
        payload = json.loads(raw) if raw is not None else None
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        print(f"Received non-JSON payload on {topic} key={key!r}: {e}")
        return False
    if payload is not None and not isinstance(payload, dict):
        print(f"Received payload that is not a JSON object on {topic} key={key!r}: {payload!r}")
        return False

    try:
        # The key is the outbox id as text ("42"); pydantic converts it to int.
        event = InboxSchema.model_validate(
            {
                "source": message_source(message),
                "source_id": key.decode("utf-8"),
                "event_type": topic,
                "payload": payload,
            }
        )
    except (UnicodeDecodeError, ValidationError) as e:
        print(f"Failed to validate message on {topic} key={key!r}: {e}")
        return False

    if event.source == UNKNOWN_SOURCE:
        # Two services that both do this can lose events: equal ids look like repeats.
        print(f"Message on {topic} key={key!r} has no source header")

    with db.session() as session:
        stored = await db.add_new_inbox_event(session, event)
        session.commit()

    if stored:
        print(f"Stored event in inbox: {event.source} {event.source_id} : {event.event_type}")
    else:
        print(f"Skipped redelivered event: {event.source} {event.source_id} : {event.event_type}")
    return True


async def main() -> None:
    settings = get_settings()
    db: BaseDB = setup_db(settings)
    consumer = Consumer(consumer_conf(settings))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows dev boxes; the container is Linux.
            pass


    try:
        consumer.subscribe(settings.kafka_topics)

        while not stop.is_set():
            try:
                # poll() itself waits up to the timeout for a message, so no extra sleep is needed.
                # It runs in a thread because it blocks: on the event loop it would keep the
                # SIGTERM handler from ever running, and docker would have to kill us.
                message = await asyncio.to_thread(
                    consumer.poll, timeout=settings.consumer_poll_timeout_s
                )

            except Exception as e:  #noqa: BLE001 # keep the consumer alive; poll again.
                print(f"Kafka poll failed: {e!r}")
                message = None

            if message is None:
                continue  # nothing arrived within the timeout

            else:
                err = message.error()
                if err is not None:
                    # Client notices (partition EOF, unknown topic, ...), not data: log and
                    # keep consuming. Raising here would take the whole consumer down.
                    if err.code() != KafkaError._PARTITION_EOF:
                        print(f"Kafka consumer error: {err}")

                else:
                    try:
                        valid = await process_message(db, message)
                    except Exception as e:  # noqa: BLE001 # DB down etc.: retry this message.
                        print(
                            f"Inbox write failed, retrying in "
                            f"{settings.consumer_retry_backoff_s}s: {e!r}"
                        )
                        rewind_to(consumer, message)
                        try:
                            await asyncio.wait_for(
                                stop.wait(), timeout=settings.consumer_retry_backoff_s
                            )
                        except TimeoutError:
                            pass
                        continue

                    if not valid:
                        # Invalid messages will never succeed, and retrying would block
                        # the partition, so they are committed past like the rest.
                        # TODO: publish to the DeadLetters topic here first.
                        print(
                            f"Committing past invalid message: {message.topic()} "
                            f"partition {message.partition()} offset {message.offset()}"
                        )

                    # Commit only this message, and wait for kafka to confirm it. If the
                    # commit fails (e.g. a rebalance), the message is redelivered and the
                    # inbox's unique constraint drops the repeat.
                    try:
                        consumer.commit(message=message, asynchronous=False)
                    except KafkaException as e:
                        print(f"Offset commit failed (message will be redelivered): {e!r}")

    finally:
        consumer.close()


if __name__ == "__main__":
    asyncio.run(main())
