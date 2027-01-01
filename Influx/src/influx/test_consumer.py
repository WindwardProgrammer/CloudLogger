"""
test_consumer.py

Tests for the consumer: validation, the InfluxDB write and dead letters. No kafka or
InfluxDB needed: messages and the producer are fakes, and writes are recorded.
"""

import json
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException
from influxdb_client.rest import ApiException

from influx.common import Settings, influx_token, setup_db
from influx.consumer import InvalidMessageError, process_message, validate
from influx.db_connectors.influx_db import InfluxDB

DEDUP_ID = "12345678-1234-4234-8234-123456789abc"
SETTINGS = Settings(_env_file=None)  # type: ignore[call-arg]


class FakeMessage:
    def __init__(self, value: bytes | None, key: bytes | None = b"sys-001"):
        self._key, self._value = key, value

    def topic(self):
        return "systems.data"

    def partition(self):
        return 0

    def offset(self):
        return 42

    def key(self):
        return self._key

    def value(self):
        return self._value


class FakeProducer:
    """Queues on produce, reports `error` (None = delivered) on flush."""

    def __init__(self, error: KafkaError | None = None, reports: bool = True):
        self.error, self.reports = error, reports
        self.sent: list[SimpleNamespace] = []

    def produce(self, topic, key, value, headers, on_delivery):
        self.sent.append(SimpleNamespace(topic=topic, key=key, value=value, headers=headers))
        self._on_delivery = on_delivery

    def flush(self, timeout):
        if self.reports:
            self._on_delivery(self.error, None)


class FakeRegistry:
    def __init__(self, known: bool = True, error: Exception | None = None):
        self.known, self.error = known, error

    async def exists(self, system_id: str) -> bool:
        if self.error is not None:
            raise self.error
        return self.known


def make_db(monkeypatch, error: Exception | None = None) -> tuple[InfluxDB, list[dict]]:
    """A database that records its writes, or fails them with `error`."""
    db = InfluxDB(url="http://unused", token="t", org="testOrg", bucket="Data")
    writes: list[dict] = []

    def write(**kwargs):
        if error is not None:
            raise error
        writes.append(kwargs)

    monkeypatch.setattr(db.write_api, "write", write)
    return db, writes


def make_value(**overrides) -> bytes:
    """A message value as MQTT_Connector's kafka relay sends it."""
    value = {
        "dedup_id": DEDUP_ID,
        "data": {"sensor_1": 100.5},
        "received_ts": "2026-01-03T12:00:00.000001Z",
    }
    return json.dumps(value | overrides).encode()


### Validation


def test_readings_become_floats():
    data = {"int": 20, "float": 20.5, "switch": True, "text": "20.5", "a b,c=d": -1}
    reading = validate(FakeMessage(make_value(data=data)))  # type: ignore[arg-type]
    assert reading.system_id == "sys-001"
    assert reading.message.data == {
        "int": 20.0, "float": 20.5, "switch": 1.0, "text": 20.5, "a b,c=d": -1.0
    }
    assert all(type(v) is float for v in reading.message.data.values())


def test_missing_readings_are_dropped():
    data = {"ok": 1.0, "null": None, "nan": float("nan"), "inf": float("inf")}
    reading = validate(FakeMessage(make_value(data=data)))  # type: ignore[arg-type]
    assert reading.message.data == {"ok": 1.0}


@pytest.mark.parametrize(
    "message, reason",
    [
        (FakeMessage(make_value(), key=None), "key"),
        (FakeMessage(make_value(), key=b""), "key"),
        (FakeMessage(make_value(), key=b"\xff"), "UTF-8"),
        (FakeMessage(make_value(), key=b"sys\\"), "system_id"),
        (FakeMessage(None), "value"),
        (FakeMessage(b"null"), "message"),
        (FakeMessage(b"not json"), "JSON"),
        (FakeMessage(b"\xff"), "JSON"),
        (FakeMessage(make_value(dedup_id="nope")), "dedup_id"),
        (FakeMessage(make_value(received_ts=None)), "received_ts"),
        (FakeMessage(make_value(data=[1, 2])), "data"),
        (FakeMessage(make_value(data={})), "no sensor"),
        (FakeMessage(make_value(data={"a": None})), "no sensor"),
        (FakeMessage(make_value(data={"a": 1, "b": "broken"})), "data.b"),
        (FakeMessage(make_value(data={"a": 1, "b": {"c": 1}})), "data.b"),
        (FakeMessage(make_value(data={"": 1})), "name"),
        (FakeMessage(make_value(data={"time": 1})), "name"),
        (FakeMessage(make_value(data={"a\\": 1})), "name"),
        (FakeMessage(make_value(data={"a\nb": 1})), "name"),
    ],
)
def test_invalid(message, reason):
    with pytest.raises(InvalidMessageError, match=reason):
        validate(message)


### Valid -> InfluxDB


@pytest.mark.asyncio
async def test_valid_is_written(monkeypatch):
    db, writes = make_db(monkeypatch)
    producer = FakeProducer()
    message = FakeMessage(make_value(data={"sensor_1": 100, "sensor_bad": None}))
    assert await process_message(db, FakeRegistry(), producer, message, SETTINGS, {}) is True  # type: ignore[arg-type]

    [write] = writes
    assert (write["bucket"], write["org"]) == ("Data", "testOrg")
    point = write["record"]
    assert point._name == "system_data"
    assert point._tags == {"system_id": "sys-001"}
    assert point._fields == {"sensor_1": 100.0}
    assert producer.sent == []


@pytest.mark.asyncio
async def test_point_identity(monkeypatch):
    """A redelivery hits the same point; another message at the same instant doesn't."""
    db, writes = make_db(monkeypatch)
    other = make_value(dedup_id="12345678-1234-4234-8234-123456789abd")
    for value in (make_value(), make_value(), other):
        await process_message(db, FakeRegistry(), FakeProducer(), FakeMessage(value), SETTINGS, {})  # type: ignore[arg-type]
    first, again, different = (w["record"].to_line_protocol() for w in writes)
    assert first == again
    assert first.rsplit(" ", 1)[1] != different.rsplit(" ", 1)[1]


### Invalid -> deadletters


@pytest.mark.asyncio
async def test_invalid_goes_to_deadletters(monkeypatch):
    db, writes = make_db(monkeypatch)
    producer = FakeProducer()
    message = FakeMessage(b"\xff garbage", key=b"sys-\xfe")
    assert await process_message(db, FakeRegistry(), producer, message, SETTINGS, {}) is False  # type: ignore[arg-type]

    assert writes == []
    [letter] = producer.sent
    assert letter.topic == "deadletters"
    assert (letter.key, letter.value) == (b"sys-\xfe", b"\xff garbage")  # untouched
    assert letter.headers == {
        "reason": b"message key is not UTF-8",
        "source_topic": "systems.data",
        "source_partition": "0",
        "source_offset": "42",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 413, 422])
async def test_refused_by_influx_goes_to_deadletters(monkeypatch, status):
    db, _ = make_db(monkeypatch, ApiException(status=status))
    producer = FakeProducer()
    message = FakeMessage(make_value())
    assert await process_message(db, FakeRegistry(), producer, message, SETTINGS, {}) is False  # type: ignore[arg-type]
    assert len(producer.sent) == 1


@pytest.mark.asyncio
async def test_unknown_system_goes_to_deadletters(monkeypatch):
    db, writes = make_db(monkeypatch)
    producer = FakeProducer()
    message = FakeMessage(make_value())
    assert await process_message(db, FakeRegistry(False), producer, message, SETTINGS, {}) is False  # type: ignore[arg-type]
    assert writes == []
    assert producer.sent[0].headers["reason"] == b"unknown system 'sys-001'"


### Errors that must be retried, not committed past


@pytest.mark.asyncio
async def test_user_db_errors_propagate(monkeypatch):
    db, writes = make_db(monkeypatch)
    producer = FakeProducer()
    registry = FakeRegistry(error=OSError())
    with pytest.raises(OSError):
        await process_message(db, registry, producer, FakeMessage(make_value()), SETTINGS, {})  # type: ignore[arg-type]
    assert (writes, producer.sent) == ([], [])


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ApiException(status=s) for s in (401, 404, 429, 503)] + [OSError()])
async def test_db_errors_propagate(monkeypatch, error):
    db, _ = make_db(monkeypatch, error)
    producer = FakeProducer()
    with pytest.raises(type(error)):
        await process_message(db, FakeRegistry(), producer, FakeMessage(make_value()), SETTINGS, {})  # type: ignore[arg-type]
    assert producer.sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "producer, error",
    [
        (FakeProducer(error=KafkaError(KafkaError._MSG_TIMED_OUT)), KafkaException),
        (FakeProducer(reports=False), RuntimeError),
    ],
)
async def test_undelivered_dead_letter_propagates(monkeypatch, producer, error):
    db, _ = make_db(monkeypatch)
    with pytest.raises(error):
        await process_message(db, FakeRegistry(), producer, FakeMessage(b"garbage"), SETTINGS, {})


### Config


def test_token_file(tmp_path, monkeypatch):
    monkeypatch.delenv("INFLUX_TOKEN", raising=False)
    path = tmp_path / "token"
    settings = Settings(_env_file=None, influx_token_file=path)  # type: ignore[call-arg]

    path.write_text('"abc"\n')
    assert influx_token(settings) == "abc"
    assert isinstance(setup_db(settings), InfluxDB)

    path.write_text("\n")
    with pytest.raises(ValueError):
        influx_token(settings)
