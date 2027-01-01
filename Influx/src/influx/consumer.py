
"""
consumer.py
Run as its own process/container:  python -m influx.consumer

Database consumer for Influx.

Tasks: 
    systems.data: Reads, validates each message, and writes
it to InfluxDB.



Per message:
- VALID: written to the Data bucket, then its offset is committed. If the system's fault
  code changed, an alert is sent to alerts.system in between (see legacy_system_hook.py).
- INVALID (bad JSON, a reading that isn't a number, a system that isn't in the user DB,
  refused by InfluxDB, ...): copied to the deadletters topic, then committed.
- InfluxDB, user DB or kafka error: not committed; the consumer rewinds and retries the message.
A crash before the commit means kafka redelivers the message. A valid one overwrites the
same point (see influx_db.py); an invalid one can end up in deadletters twice.
"""

import asyncio
import signal

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from pydantic import ValidationError

from influx.common import Settings, get_settings, setup_db
from influx.db_connectors.base_db import BaseDB, ReadingRejectedError
from influx.legacy_system_hook import legacy_system_check_fault
from influx.models import SystemDataMessage, SystemReading
from influx.system_registry import SystemRegistry

MAX_REASON_LENGTH = 1000


class InvalidMessageError(Exception):
    """The message can never be stored. See desc for why."""


def consumer_conf(settings: Settings) -> dict:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }


def producer_conf(settings: Settings) -> dict:
    """For the dead letters and fault alerts."""
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": f"{settings.kafka_group_id}_deadletters",
        "acks": "all",
        "message.timeout.ms": int(settings.deadletter_timeout_s * 1000),
        # The broker's limit, above the 1,000,000 default that systems.data is produced
        # with: leaves room for our headers on a message of the maximum size.
        "message.max.bytes": 1048588,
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


def validate(message: Message) -> SystemReading:
    """The reading in a systems.data message. Raises InvalidMessageError, with the reason,
    if it is INVALID; the rules are on SystemDataMessage in models.py."""
    key, value = message.key(), message.value()
    if not key:
        raise InvalidMessageError("no message key (system id)")
    if value is None:
        raise InvalidMessageError("no message value")
    try:
        return SystemReading(
            system_id=key.decode("utf-8"),
            message=SystemDataMessage.model_validate_json(value),
        )
    except UnicodeDecodeError as e:
        raise InvalidMessageError("message key is not UTF-8") from e
    except ValidationError as e:
        problems = (
            f"{'.'.join(map(str, p['loc'])) or 'message'}: {p['msg']}"
            for p in e.errors(include_url=False)
        )
        raise InvalidMessageError("; ".join(problems)) from e


def send_to_deadletters(
    producer: Producer, message: Message, reason: str, settings: Settings
) -> None:
    """Copy a message to the deadletters topic and wait until kafka confirms it.

    The key and value are kept byte for byte, so the message can be replayed. The reason
    and where it came from go in the headers. Raises if kafka doesn't confirm in time.
    """
    results: list[KafkaError | None] = []
    producer.produce(
        settings.deadletter_topic,
        key=message.key(),
        value=message.value(),
        headers={
            "reason": reason[:MAX_REASON_LENGTH].encode("utf-8", "replace"),
            "source_topic": str(message.topic()),
            "source_partition": str(message.partition()),
            "source_offset": str(message.offset()),
        },
        on_delivery=lambda err, _: results.append(err),
    )
    # Kafka gives up on the message after deadletter_timeout_s and reports that, so wait a
    # little longer than that for the report.
    producer.flush(settings.deadletter_timeout_s + 5)
    if not results:
        raise RuntimeError("kafka did not confirm the dead letter in time")
    if results[0] is not None:
        raise KafkaException(results[0])


async def process_message(
    db: BaseDB,
    registry: SystemRegistry,
    producer: Producer,
    message: Message,
    settings: Settings,
    fault_codes: dict[str, float],
) -> bool:
    """Store a VALID message, or send an INVALID one to deadletters.

    fault_codes is the last fault code of each system; pass the same dict every time.

    Returns whether it was valid. Either way the message is safely stored somewhere, and
    its offset can be committed. Database, user DB and kafka errors propagate: retry the
    message.
    """
    try:
        reading = validate(message)
        if not await registry.exists(reading.system_id):
            raise InvalidMessageError(f"unknown system {reading.system_id!r}")
        await db.write_reading(reading)
        # In a thread: it blocks while kafka confirms the alert.
        await asyncio.to_thread(
            legacy_system_check_fault,
            producer,
            reading,
            fault_codes,
            settings.deadletter_timeout_s,
        )
    except (InvalidMessageError, ReadingRejectedError) as e:
        print(
            f"INVALID message, sending to {settings.deadletter_topic}: {message.topic()} "
            f"partition {message.partition()} offset {message.offset()} "
            f"key={message.key()!r}: {str(e)[:MAX_REASON_LENGTH]}"
        )
        # In a thread: it blocks, and would hold up the SIGTERM handler.
        await asyncio.to_thread(send_to_deadletters, producer, message, str(e), settings)
        return False

    print(
        f"Stored {reading.message.dedup_id} from {reading.system_id}: "
        f"{len(reading.message.data)} readings"
    )
    return True


async def main() -> None:
    settings = get_settings()
    db: BaseDB = setup_db(settings)
    consumer = Consumer(consumer_conf(settings))
    producer = Producer(producer_conf(settings))
    registry = SystemRegistry(
        settings.user_db_url, settings.system_cache_ttl_s, settings.user_db_timeout_s
    )

    fault_codes: dict[str, float] = {}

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
                        await process_message(
                            db, registry, producer, message, settings, fault_codes
                        )
                    except Exception as e:  # noqa: BLE001 # DB down etc.: retry this message.
                        print(
                            f"Processing failed, retrying in "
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

                    # Commit only this message, and wait for kafka to confirm it. If the
                    # commit fails (e.g. a rebalance), the message is redelivered and
                    # processed again (see the top of this file).
                    try:
                        consumer.commit(message=message, asynchronous=False)
                    except KafkaException as e:
                        print(f"Offset commit failed (message will be redelivered): {e!r}")

    finally:
        consumer.close()
        await registry.close()


if __name__ == "__main__":
    asyncio.run(main())
