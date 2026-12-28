"""
test_consumer.py

Tests for the inbox consumer and the InfluxDB inbox write. No kafka or InfluxDB needed:
messages are fakes, and the write handle is replaced by one that records points.
"""

import json
from uuid import UUID

import pytest
from influxdb_client import Point
from influxdb_client.rest import ApiException

from influx.common import Settings, influx_token, setup_db
from influx.consumer import process_message
from influx.db_connectors.influx_db import InfluxDB
from influx.models import InboxSchema

DEDUP_ID = "12345678-1234-4234-8234-123456789abc"


class FakeMessage:
    def __init__(self, value: bytes | None, key: bytes | None = b"sys-001", topic="systems.data"):
        self._topic, self._key, self._value = topic, key, value

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def value(self):
        return self._value


class FakeWriteApi:
    def __init__(self, error: Exception | None = None):
        self.error = error
        self.writes: list[dict] = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def write(self, bucket: str, org: str, record: Point) -> None:
        if self.error is not None:
            raise self.error
        self.writes.append({"bucket": bucket, "org": org, "point": record})


def make_db(monkeypatch, error: Exception | None = None) -> tuple[InfluxDB, FakeWriteApi]:
    db = InfluxDB(url="http://unused", token="t", org="testOrg", inbox_bucket="Inbox")
    api = FakeWriteApi(error)
    monkeypatch.setattr(db, "session", lambda: api)
    return db, api


def make_value(**overrides) -> bytes:
    """A message value as MQTT_Connector's kafka relay sends it."""
    value = {
        "dedup_id": DEDUP_ID,
        "data": {"sensor_1": 100.5, "sensor_bad": None},
        "received_ts": "2026-01-03T12:00:00.000001Z",
    }
    return json.dumps(value | overrides).encode()


@pytest.mark.asyncio
async def test_stores_event(monkeypatch):
    db, api = make_db(monkeypatch)
    assert await process_message(db, FakeMessage(make_value())) is True  # type: ignore[arg-type]

    [write] = api.writes
    assert (write["bucket"], write["org"]) == ("Inbox", "testOrg")
    point = write["point"]
    assert point._name == "systems.data"
    assert point._tags == {"key": "sys-001"}
    assert set(point._fields) == {"event"}  # processed_ts must not be overwritten
    event = InboxSchema.model_validate_json(point._fields["event"])
    assert event.id == UUID(DEDUP_ID)
    assert event.key == "sys-001"
    assert event.payload == {"sensor_1": 100.5, "sensor_bad": None}
    assert event.processed_ts is None


@pytest.mark.asyncio
async def test_point_identity(monkeypatch):
    """A redelivery hits the same point; another message at the same instant doesn't."""
    db, api = make_db(monkeypatch)
    other = make_value(dedup_id="12345678-1234-4234-8234-123456789abd")
    for value in (make_value(), make_value(), other):
        await process_message(db, FakeMessage(value))  # type: ignore[arg-type]
    first, again, different = (w["point"].to_line_protocol() for w in api.writes)
    assert first == again
    assert first.rsplit(" ", 1)[1] != different.rsplit(" ", 1)[1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message",
    [
        FakeMessage(make_value(), key=None),
        FakeMessage(make_value(), key=b""),
        FakeMessage(make_value(), key=b"\xff"),
        FakeMessage(make_value(), topic=None),
        FakeMessage(None),
        FakeMessage(b"null"),
        FakeMessage(b"not json"),
        FakeMessage(b"\xff"),
        FakeMessage(make_value(dedup_id="nope")),
        FakeMessage(make_value(received_ts=None)),
        FakeMessage(make_value(data=[1, 2])),
    ],
)
async def test_invalid_messages_are_not_stored(monkeypatch, message):
    db, api = make_db(monkeypatch)
    assert await process_message(db, message) is False
    assert api.writes == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 413, 422])
async def test_refused_event_is_invalid(monkeypatch, status):
    db, _ = make_db(monkeypatch, ApiException(status=status))
    assert await process_message(db, FakeMessage(make_value())) is False  # type: ignore[arg-type]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ApiException(status=s) for s in (401, 404, 429, 503)] + [OSError()])
async def test_other_db_errors_propagate(monkeypatch, error):
    """The consumer must retry these, not commit past them."""
    db, _ = make_db(monkeypatch, error)
    with pytest.raises(type(error)):
        await process_message(db, FakeMessage(make_value()))  # type: ignore[arg-type]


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
