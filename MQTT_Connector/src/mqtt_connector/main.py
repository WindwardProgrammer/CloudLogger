"""
main.py

MQTT listener: subscribes to systems/<system_id>/data on mosquitto, turns each
message into an outbox event, and hands it to the writer thread (outbox_writer.py),
which stores it and then acks it. The kafka relay publishes the outbox to kafka.

Run as its own process/container:  python -m mqtt_connector.main

Threads:
- paho's network thread (loop_start): runs the callbacks below. They must stay fast
  and must not raise: blocking here stalls keepalives, and an exception ends the loop.
- the writer thread: batches the buffer into the outbox, then acks.
- the main thread: waits for SIGTERM/SIGINT, then shuts down in order.

Delivery: QoS 1, a persistent session (fixed client id, clean_session=False) and
manual acks. A message is acked only after it is committed (or found invalid), so
nothing that was acked can be lost.
"""

import json
import signal
import threading
from dataclasses import dataclass
from queue import Full, Queue

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
from pydantic import ValidationError

from mqtt_connector.common import Settings, get_settings, setup_db
from mqtt_connector.models import EventSchema, SystemDataSchema
from mqtt_connector.outbox_writer import OutboxWriter, PendingMessage

DATA_EVENT_TYPE = "systems.data"  # the kafka topic data events are published to
QOS = 1  # at-least-once: the broker resends until we ack
MAX_DATA_DEPTH = 32  # nesting allowed in a payload; sensor data is normally flat


@dataclass
class ListenerContext:
    """paho's userdata: what the callbacks need."""

    buffer: Queue[PendingMessage]
    stop: threading.Event
    topic: str  # subscription, e.g. systems/+/data



def check_storable(value: object, depth: int = 0) -> None:
    """Raise ValueError if a parsed JSON value can't be stored in the outbox.

    json.loads accepts NUL, unpaired surrogates and very deep nesting, but they make the
    outbox write fail. The writer retries a failed batch forever, so one would block
    every message behind it.
    NaN and infinity are let through: SystemDataSchema stores them as null, and the
    consumer's data validation deals with them.
    """
    if depth > MAX_DATA_DEPTH:
        raise ValueError(f"nested more than {MAX_DATA_DEPTH} levels deep")
    if isinstance(value, str) and any(c == "\0" or "\ud800" <= c <= "\udfff" for c in value):
        raise ValueError(f"NUL or unpaired surrogate in string {value[:50]!r}")
    if isinstance(value, dict):
        for key, item in value.items():
            check_storable(key, depth + 1)
            check_storable(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            check_storable(item, depth + 1)


def parse_data_message(topic: str, system_id: str, payload: bytes | bytearray) -> EventSchema | None:
    """The outbox event for one MQTT message, or None if it is invalid.

    topic:   systems/<system_id>/data
    payload: a JSON object of sensor_name: value, e.g. {"sensor_1": 100.0, "sensor_switch": 0}
    """

    try:
        data = json.loads(payload)
    except ValueError as e:  # JSONDecodeError, or bytes that aren't UTF-8/16/32
        print(f"Invalid JSON on {topic}: {e}; payload={payload[:200]!r}")
        return None
    except RecursionError:
        print(f"JSON nested too deeply on {topic}; payload={payload[:200]!r}")
        return None

    try:
        check_storable(data)
    except ValueError as e:
        print(f"Unstorable data on {topic}: {e}; payload={payload[:200]!r}")
        return None

    try:
        return EventSchema(
            id=None,  # assigned by the DB on insert
            event_type=DATA_EVENT_TYPE,
            key=system_id,  # kafka key: keeps each system's data in order on one partition
            payload=SystemDataSchema(data=data),
        )
    except ValidationError as e:  # e.g. a JSON list or number instead of an object
        print(f"Invalid data on {topic}: {e}")
        return None


def mqtt_on_connect(client: mqtt.Client, userdata: ListenerContext, flags, reason_code, properties):
    if reason_code.is_failure:
        # loop_start() keeps retrying the connection with backoff.
        print(f"Failed to connect: {reason_code}. Retrying.")
        return
    # Subscribe on every (re)connect. With a persistent session the broker usually
    # still has it, but this also covers a broker restart that lost session state.
    print(f"Connected (session present: {flags.session_present}); subscribing to {userdata.topic}")
    client.subscribe(userdata.topic, qos=QOS)


def mqtt_on_disconnect(client: mqtt.Client, userdata: ListenerContext, flags, reason_code, properties):
    if not userdata.stop.is_set():
        print(f"Disconnected: {reason_code}. Reconnecting.")


def mqtt_on_message(client: mqtt.Client, userdata: ListenerContext, msg: mqtt.MQTTMessage):
    """
    On message handler.
    parse out the system id and the leaf command from the topic: Should be systems/<sys_id>/<command>
    Valid commands: Data
    """

    parts = msg.topic.split("/")

    event: EventSchema | None = None
    try:
        if len(parts) < 3 or parts[0] != "systems" or parts[2] != "data" or not parts[1]:
            print(f"Ignoring message on unexpected topic {msg.topic!r}")
            event = None

        elif parts[2] == "data":
            event = parse_data_message(msg.topic, parts[1], msg.payload)
        else:
            print(f"topic {msg.topic!r} parsed but no handler assigned for leaf {parts[2]}!")
            event = None

        if event is None:
            # It can never become valid; ack it so the broker stops resending it.
            # TODO: publish to a dead-letter topic first.
            client.ack(msg.mid, msg.qos)
            return

        pending = PendingMessage(event=event, mid=msg.mid, qos=msg.qos)
        while True:
            try:
                # Blocks while the buffer is full (the writer is behind or the DB is
                # down). That stalls this thread on purpose: the broker then holds
                # new messages for us instead of us holding them in memory.
                userdata.buffer.put(pending, timeout=1.0)
                return
            except Full:
                if userdata.stop.is_set():
                    return  # shutting down; unacked, so the broker resends it later
    except Exception as e:  # noqa: BLE001 # an exception here would end paho's loop
        print(f"Unexpected error handling message on {msg.topic}: {e!r}")


def build_client(settings: Settings, context: ListenerContext) -> mqtt.Client:
    client = mqtt.Client(
        CallbackAPIVersion.VERSION2,  # the callback signatures above are version 2
        client_id=settings.mqtt_client_id,
        clean_session=False,  # persistent session: queued/unacked messages survive restarts
        userdata=context,
        manual_ack=True,  # the writer acks after the commit; without this ack() does nothing
    )
    client.on_connect = mqtt_on_connect
    client.on_disconnect = mqtt_on_disconnect
    client.on_message = mqtt_on_message
    return client


def main() -> None:
    print("Starting...")
    settings = get_settings()
    db = setup_db(settings)

    stop = threading.Event()
    context = ListenerContext(
        buffer=Queue(maxsize=settings.mqtt_max_buffer_size),
        stop=stop,
        topic=settings.mqtt_topic,
    )
    client = build_client(settings, context)
    writer = OutboxWriter(db, client, context.buffer, settings, stop)

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    writer.start()
    # connect_async + loop_start: if the broker isn't up yet, keep retrying instead of
    # raising at startup.
    client.connect_async(
        settings.mqtt_broker_addr, settings.mqtt_broker_port, keepalive=settings.mqtt_keepalive
    )
    e = client.loop_start()
    print(f"loop start response: {e!r}")
    try:
        while not stop.wait(1.0):
            pass
    finally:
        stop.set()
        print("Shutting down: draining the buffer")
        client.unsubscribe(settings.mqtt_topic)  # stop new messages arriving
        # The writer drains and acks what's buffered. The network loop must still be
        # running for those acks to reach the broker, so disconnect only afterwards.
        writer.join(timeout=settings.writer_shutdown_timeout_s)
        if writer.is_alive():
            print("Writer did not finish draining; unacked messages will be resent")
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
