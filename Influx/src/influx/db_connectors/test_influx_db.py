"""
test_influx_db.py

Tests for reading the InfluxDB inbox and marking events processed, without a server.
"""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from influxdb_client.client.flux_table import FluxRecord

from influx.db_connectors.influx_db import InfluxDB, inbox_time
from influx.models import InboxSchema


@pytest.fixture
def db() -> InfluxDB:
    return InfluxDB(url="http://unused", token="t", org="testOrg", inbox_bucket="Inbox")


def make_event(key: str = "sys-001") -> InboxSchema:
    return InboxSchema(
        id=uuid4(),
        key=key,
        created_ts=datetime(2026, 1, 3, 12, 0, 0, 1, tzinfo=UTC),
        event_type="systems.data",
        payload={"sensor_1": 100.5, "sensor_bad": None},
    )


class FakeSession:
    def __init__(self):
        self.writes: list[dict] = []

    def write(self, **kwargs) -> None:
        self.writes.append(kwargs)


def fake_query(monkeypatch, db: InfluxDB, rows: list[dict]) -> list[tuple[str, dict]]:
    """Make queries return `rows`; returns the (query, params) calls made."""
    calls: list[tuple[str, dict]] = []

    def query(flux, params):
        calls.append((flux, params))
        return [SimpleNamespace(records=[FluxRecord(0, values=row) for row in rows])]

    monkeypatch.setattr(db.client, "query_api", lambda: SimpleNamespace(query=query))
    return calls


@pytest.mark.asyncio
async def test_mark_targets_the_events_points(db):
    session, events = FakeSession(), [make_event("a"), make_event("b")]
    assert await db.mark_inbox_processed(session, events) is True

    [write] = session.writes  # one request for the batch
    assert (write["bucket"], write["org"]) == ("Inbox", "testOrg")
    for event, point in zip(events, write["record"], strict=True):
        assert (point._name, point._tags) == ("systems.data", {"key": event.key})
        assert point._time == inbox_time(event)
        assert set(point._fields) == {"processed_ts"}  # the stored event is left alone


@pytest.mark.asyncio
async def test_mark_nothing_writes_nothing(db):
    session = FakeSession()
    await db.mark_inbox_processed(session, [])
    assert session.writes == []


@pytest.mark.asyncio
async def test_get_rebuilds_events(db, monkeypatch):
    waiting, done = make_event(), make_event()
    fake_query(
        monkeypatch,
        db,
        [
            {"event": waiting.model_dump_json(exclude={"processed_ts"}), "processed_ts": None},
            {
                "event": done.model_dump_json(exclude={"processed_ts"}),
                "processed_ts": "2026-01-04T12:00:00+00:00",
            },
        ],
    )
    got = await db.get_inbox_events(None, pending=False)
    done.processed_ts = datetime(2026, 1, 4, 12, 0, tzinfo=UTC)
    assert got == [waiting, done]


@pytest.mark.asyncio
async def test_get_query_options(db, monkeypatch):
    calls = fake_query(monkeypatch, db, [])
    await db.get_inbox_events(None, limit=5, event_types=["systems.data"])
    await db.get_inbox_events(None, pending=False, limit=None)
    assert await db.get_inbox_events(None, event_types=[]) == []

    [(first, first_params), (second, second_params)] = calls
    assert "not exists r.processed_ts" in first
    assert first_params["_limit"] == 5
    assert first_params["_types"] == ["systems.data"]
    assert "not exists r.processed_ts" not in second
    assert not {"_limit", "_types"} & set(second_params)
