
"""
consumer.py

Inbox consumer: pulls system data from kafka (systems.data) and stores each message as
an event in the InfluxDB inbox bucket, for main.py to validate and process.

Run as its own process/container:  python -m influx.consumer

Per message: store it in the inbox, then commit its offset.
- Stored: commit.
- Invalid (bad JSON, no key, refused by the DB, ...): logged and committed; it would
  never succeed.
- DB error: not committed; the consumer rewinds to the message and retries it.
A crash between the DB write and the offset commit just means kafka redelivers the
message, and storing it again overwrites the same point (see influx_db.py).
"""

import asyncio
import signal

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)
from pydantic import ValidationError

from influx.common import Settings, get_settings, setup_db
from influx.db_connectors.base_db import BaseDB, EventRejectedError
from influx.models import InboxSchema, SystemDataMessage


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


async def process_message(db: BaseDB, message: Message) -> bool:
    """Store one kafka message in the inbox.

    The topic is the event type, the key is the system id, and the value is a
    SystemDataMessage as JSON. The key repeats; dedup_id is what identifies a message.

    Returns False for a message that can never be stored: no topic or key, a value that
    isn't a SystemDataMessage, or an event the database refuses.
    Returns True once the event is in the inbox.
    Other database errors are not caught: they propagate to the caller.
    """
    topic, raw_key, raw = message.topic(), message.key(), message.value()
    if topic is None or not raw_key or raw is None:
        print(f"Received message without topic/key/value: topic={topic!r} key={raw_key!r}")
        return False

    try:
        key = raw_key.decode("utf-8")
        data_message = SystemDataMessage.model_validate_json(raw)
    except (UnicodeDecodeError, ValidationError) as e:
        print(f"Failed to validate message on {topic} key={raw_key!r}: {e}")
        return False

    event = InboxSchema(
        id=data_message.dedup_id,
        key=key,
        created_ts=data_message.received_ts,
        event_type=topic,
        payload=data_message.data,
    )

    try:
        with db.session() as session:
            await db.add_new_inbox_event(session, event)
    except EventRejectedError as e:
        print(f"Database refused message on {topic} key={key!r}: {e}")
        return False

    print(f"Stored event in inbox: {event.id} : {event.event_type} : {event.key}")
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
                    # commit fails (e.g. a rebalance), the message is redelivered and
                    # overwrites the same inbox point.
                    try:
                        consumer.commit(message=message, asynchronous=False)
                    except KafkaException as e:
                        print(f"Offset commit failed (message will be redelivered): {e!r}")

    finally:
        consumer.close()


if __name__ == "__main__":
    asyncio.run(main())
