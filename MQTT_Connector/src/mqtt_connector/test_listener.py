"""
test_listener.py

Tests for the MQTT side: message parsing, the paho callbacks (with a fake client),
the client's delivery options, and the outbox writer thread on SQLite.
No broker is needed.
"""

import asyncio
import json
import threading
from collections.abc import Iterator
from queue import Queue
from types import SimpleNamespace
from uuid import UUID

import pytest

from mqtt_connector.common import Settings
from mqtt_connector.db_connectors.sql_db import SQLDB, sqlBase
from mqtt_connector.kafka_relay import message_value
from mqtt_connector.main import (
    DATA_EVENT_TYPE,
    ListenerContext,
    build_client,
    mqtt_on_connect,
    mqtt_on_message,
    parse_data_message,
)
from mqtt_connector.models import EventSchema, SystemDataSchema
from mqtt_connector.outbox_writer import OutboxWriter, PendingMessage, write_events

SETTINGS = Settings(
    _env_file=None,  # type: ignore[call-arg]
    db_backend="sqlite",
    writer_batch_size=3,
    writer_flush_interval_s=0.05,
    writer_retry_backoff_s=0.01,
)
VALID = b'{"sensor_1": 100.0, "sensor_switch": 0}'


### Fakes


class FakeClient:
    """Records what the callbacks and the writer do to paho's client."""

    def __init__(self):
        self.acks: list[tuple[int, int]] = []
        self.subscriptions: list[tuple[str, int]] = []
        self._lock = threading.Lock()

    def ack(self, mid: int, qos: int) -> None:
        with self._lock:
            self.acks.append((mid, qos))

    def subscribe(self, topic: str, qos: int = 0) -> None:
        self.subscriptions.append((topic, qos))


def message(topic: str = "systems/123/data", payload: bytes = VALID, mid: int = 1, qos: int = 1):
    """Stand-in for paho's MQTTMessage: only the attributes the callback reads."""
    return SimpleNamespace(topic=topic, payload=payload, mid=mid, qos=qos)


def context(maxsize: int = 10) -> ListenerContext:
    return ListenerContext(buffer=Queue(maxsize=maxsize), stop=threading.Event(), topic="systems/+/data")


def make_pending(mid: int, system_id: str = "123") -> PendingMessage:
    event = parse_data_message(f"systems/{system_id}/data", system_id, VALID)
    assert event is not None
    return PendingMessage(event=event, mid=mid, qos=1)


@pytest.fixture
def db(tmp_path) -> Iterator[SQLDB]:
    database = SQLDB(f"sqlite:///{tmp_path / 'test.db'}")
    sqlBase.metadata.create_all(database.engine)
    yield database
    database.engine.dispose()


async def outbox(db: SQLDB) -> list[EventSchema]:
    with db.session() as session:
        return await db.get_outbox_events(session, pending=False)


### parse_data_message


class TestParseDataMessage:
    def test_valid_message(self):
        event = parse_data_message("systems/123/data", "123", VALID)
        assert event is not None
        assert event.id is None  # assigned by the DB later
        assert event.event_type == DATA_EVENT_TYPE == "systems.data"
        assert event.key == "123"  # the system id: the kafka key
        assert event.payload is not None
        assert event.payload.data == {"sensor_1": 100.0, "sensor_switch": 0}
        assert isinstance(event.payload.dedup_id, UUID)

    def test_each_message_gets_its_own_dedup_id(self):
        first = parse_data_message("systems/1/data", "1", VALID)
        second = parse_data_message("systems/1/data", "1", VALID)
        assert first is not None and second is not None
        assert first.payload is not None and second.payload is not None
        assert first.payload.dedup_id != second.payload.dedup_id

    @pytest.mark.parametrize(
        "payload",
        [
            b"not json",
            b'{"sensor_1", 100.0, "sensor_switch", 0}',  # commas instead of colons
            b"[1, 2]",  # JSON, but not an object
            b"42",
            b"null",
            b"\xff\xfe\xfa",  # not UTF-8
            b"",
        ],
    )
    def test_rejects_invalid_payloads(self, payload: bytes):
        assert parse_data_message("systems/123/data", "123", payload) is None

    @pytest.mark.parametrize(
        "payload",
        [
            b'{"a": "x\\u0000"}',
            b'{"a\\u0000": 1}',  # in a sensor name
            b'{"a": "\\ud800"}',  # unpaired surrogate
            b'{"a": ' + b"[" * 50 + b"]" * 50 + b"}",
            b'{"a": ' + b"[" * 200_000 + b"]" * 200_000 + b"}",  # too deep for json.loads
        ],
        ids=lambda p: p[:24].decode(),
    )
    def test_rejects_values_the_outbox_cannot_store(self, payload: bytes):
        assert parse_data_message("systems/123/data", "123", payload) is None

    def test_accepts_ordinary_strings_and_nesting(self):
        payload = b'{"a": "21\\u00b0C \\ud83d\\ude00", "b": {"c": [1, null, true, -2.5]}}'
        event = parse_data_message("systems/123/data", "123", payload)
        assert event is not None and event.payload is not None
        assert event.payload.data == {"a": "21°C 😀", "b": {"c": [1, None, True, -2.5]}}


### Callbacks


class TestOnConnect:
    def test_subscribes_on_success(self):
        client = FakeClient()
        ok = SimpleNamespace(is_failure=False)
        mqtt_on_connect(client, context(), SimpleNamespace(session_present=False), ok, None)  # type: ignore[arg-type]
        assert client.subscriptions == [("systems/+/data", 1)]

    def test_no_subscribe_on_failure(self):
        client = FakeClient()
        refused = SimpleNamespace(is_failure=True)
        mqtt_on_connect(client, context(), SimpleNamespace(session_present=False), refused, None)  # type: ignore[arg-type]
        assert client.subscriptions == []


class TestOnMessage:
    def test_valid_message_is_buffered_not_acked(self):
        client, ctx = FakeClient(), context()
        mqtt_on_message(client, ctx, message(mid=7))  # type: ignore[arg-type]
        assert client.acks == []  # the writer acks after the commit
        pending = ctx.buffer.get_nowait()
        assert pending.mid == 7 and pending.qos == 1
        assert pending.event.key == "123"

    @pytest.mark.parametrize("payload", [b"not json", b'{"a": "\\u0000"}'])
    def test_invalid_message_is_acked_and_dropped(self, payload: bytes):
        client, ctx = FakeClient(), context()
        mqtt_on_message(client, ctx, message(payload=payload, mid=8))  # type: ignore[arg-type]
        assert client.acks == [(8, 1)]
        assert ctx.buffer.empty()

    @pytest.mark.parametrize(
        "topic",
        [
            "/systems/123/data",  # leading slash: an empty first level
            "systems/123",
            "systems//data",  # empty system id
            "systems/123/status",
            "other/123/data",
        ],
    )
    def test_unexpected_topic_is_acked_and_dropped(self, topic: str):
        client, ctx = FakeClient(), context()
        mqtt_on_message(client, ctx, message(topic=topic, mid=9))  # type: ignore[arg-type]
        assert client.acks == [(9, 1)]
        assert ctx.buffer.empty()

    def test_full_buffer_during_shutdown_returns_without_ack(self):
        client, ctx = FakeClient(), context(maxsize=1)
        ctx.buffer.put(make_pending(1))
        ctx.stop.set()
        mqtt_on_message(client, ctx, message(mid=2))  # type: ignore[arg-type]  # must not hang
        assert client.acks == []  # left for the broker to resend
        assert ctx.buffer.qsize() == 1

    def test_full_buffer_blocks_until_space(self):
        client, ctx = FakeClient(), context(maxsize=1)
        ctx.buffer.put(make_pending(1))
        done = threading.Event()
        thread = threading.Thread(
            target=lambda: (mqtt_on_message(client, ctx, message(mid=2)), done.set())  # type: ignore[arg-type]
        )
        thread.start()
        assert not done.wait(0.2)  # blocked: backpressure
        ctx.buffer.get_nowait()  # the writer frees a slot
        assert done.wait(2)
        assert ctx.buffer.get_nowait().mid == 2

    def test_unexpected_error_does_not_escape(self, monkeypatch):
        def boom(*_):
            raise RuntimeError("bug")

        monkeypatch.setattr("mqtt_connector.main.parse_data_message", boom)
        mqtt_on_message(FakeClient(), context(), message())  # type: ignore[arg-type]  # no raise


class TestBuildClient:
    def test_delivery_options(self):
        client = build_client(SETTINGS, context())
        # Private attributes, but these three settings are what make acks meaningful.
        assert client._manual_ack is True
        assert client._clean_session is False
        assert client._client_id == SETTINGS.mqtt_client_id.encode()


### Writer


class TestWriter:
    @pytest.mark.asyncio
    async def test_write_events(self, db: SQLDB):
        events = [make_pending(i, system_id=str(i)).event for i in (1, 2)]
        await write_events(db, events)
        stored = await outbox(db)
        assert [(e.id, e.key) for e in stored] == [(1, "1"), (2, "2")]

    @pytest.mark.asyncio
    async def test_writes_then_acks_everything(self, db: SQLDB):
        client, buffer, stop = FakeClient(), Queue(), threading.Event()
        for mid in range(1, 8):  # 7 messages, batches of 3
            buffer.put(make_pending(mid))
        stop.set()  # drain what's there, then exit
        writer = OutboxWriter(db, client, buffer, SETTINGS, stop)
        writer.start()
        writer.join(timeout=5)
        assert not writer.is_alive()
        assert len(await outbox(db)) == 7
        assert client.acks == [(mid, 1) for mid in range(1, 8)]
        assert writer.written == 7

    def test_batches_respect_size(self, db: SQLDB):
        buffer: Queue[PendingMessage] = Queue()
        for mid in range(1, 6):
            buffer.put(make_pending(mid))
        writer = OutboxWriter(db, FakeClient(), buffer, SETTINGS, threading.Event())
        assert [m.mid for m in writer.take_batch()] == [1, 2, 3]
        assert [m.mid for m in writer.take_batch()] == [4, 5]
        assert writer.take_batch() == []  # empty after the flush interval

    # write_and_ack runs asyncio.run itself (it lives on a thread with no event loop),
    # so the tests that call it directly must be plain, non-async tests.
    def test_failed_write_is_retried_and_acked_once(self, db: SQLDB, monkeypatch):
        calls = 0
        real_add = db.add_new_outbox_event

        async def flaky_add(session, event):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("DB went away")
            return await real_add(session, event)

        monkeypatch.setattr(db, "add_new_outbox_event", flaky_add)
        client = FakeClient()
        writer = OutboxWriter(db, client, Queue(), SETTINGS, threading.Event())
        assert writer.write_and_ack([make_pending(1), make_pending(2)]) is True
        assert len(asyncio.run(outbox(db))) == 2  # the whole batch, written once
        assert client.acks == [(1, 1), (2, 1)]

    def test_failure_during_shutdown_leaves_batch_unacked(self, db: SQLDB, monkeypatch):
        async def always_fail(session, event):
            raise RuntimeError("DB down")

        monkeypatch.setattr(db, "add_new_outbox_event", always_fail)
        client, stop = FakeClient(), threading.Event()
        stop.set()
        writer = OutboxWriter(db, client, Queue(), SETTINGS, stop)
        assert writer.write_and_ack([make_pending(1)]) is False
        assert client.acks == []  # the broker resends it on the next connection
        assert asyncio.run(outbox(db)) == []

    @pytest.mark.asyncio
    async def test_end_to_end_message_to_outbox(self, db: SQLDB):
        """on_message -> buffer -> writer -> outbox -> ack."""
        client, ctx = FakeClient(), context()
        for mid, system in ((1, "123"), (2, "456")):
            mqtt_on_message(client, ctx, message(topic=f"systems/{system}/data", mid=mid))  # type: ignore[arg-type]
        mqtt_on_message(client, ctx, message(payload=b"[]", mid=3))  # type: ignore[arg-type]  # invalid
        ctx.stop.set()
        writer = OutboxWriter(db, client, ctx.buffer, SETTINGS, ctx.stop)
        writer.start()
        writer.join(timeout=5)
        stored = await outbox(db)
        assert [(e.key, e.event_type) for e in stored] == [("123", "systems.data"), ("456", "systems.data")]
        assert sorted(client.acks) == [(1, 1), (2, 1), (3, 1)]

    @pytest.mark.asyncio
    async def test_non_finite_readings_become_null(self, db: SQLDB):
        """One bad reading must not cost the good ones in the same message."""
        payload = b'{"ok": 1.5, "a": NaN, "b": -Infinity, "c": 1e999, "d": [NaN]}'
        event = parse_data_message("systems/123/data", "123", payload)
        assert event is not None
        await write_events(db, [event])
        [stored] = await outbox(db)
        expected = {"ok": 1.5, "a": None, "b": None, "c": None, "d": [None]}
        assert stored.payload is not None
        assert stored.payload.data == expected
        assert json.loads(message_value(stored))["data"] == expected  # as sent to kafka

    def test_payload_round_trips_from_schema(self):
        data = SystemDataSchema(data={"a": 1})
        assert SystemDataSchema.model_validate(data.model_dump(mode="json")) == data
