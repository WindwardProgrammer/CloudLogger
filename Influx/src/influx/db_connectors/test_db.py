"""
test_db.py

Tests for the parts every backend shares: the BaseDB interface, the timestamp type and
backend selection. The InfluxDB inbox write is tested in test_consumer.py.
"""

from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from influx.common import Settings
from influx.db_connectors.base_db import BaseDB
from influx.models import EventSchema, InboxSchema

NOON = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def make_inbox_event(created_ts: datetime = NOON) -> InboxSchema:
    return InboxSchema(
        id=uuid4(), key="sys-001", created_ts=created_ts, event_type="systems.data", payload={}
    )


def make_outbox_event() -> EventSchema:
    return EventSchema(
        id=1, created_ts=NOON, published_ts=None, event_type="alerts.email", payload=None
    )


class TestBaseDBUnimplemented:
    """The bare BaseDB must refuse every call."""

    def test_session(self):
        with pytest.raises(NotImplementedError):
            BaseDB().session()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method, args",
        [
            ("add_new_outbox_event", (None, make_outbox_event())),
            ("get_outbox_events", (None,)),
            ("update_outbox_event", (None, make_outbox_event())),
            ("add_new_inbox_event", (None, make_inbox_event())),
            ("get_inbox_events", (None,)),
            ("mark_inbox_processed", (None, [])),
        ],
    )
    async def test_raises_not_implemented(self, method: str, args: tuple):
        with pytest.raises(NotImplementedError):
            await getattr(BaseDB(), method)(*args)


class TestUTCDateTime:
    def test_naive_is_assumed_utc(self):
        assert make_inbox_event(datetime(2026, 1, 1, 12, 0)).created_ts == NOON

    def test_aware_is_converted_to_utc(self):
        minus_five = timezone(timedelta(hours=-5))
        event = make_inbox_event(datetime(2026, 1, 1, 7, 0, tzinfo=minus_five))
        assert event.created_ts == NOON
        assert event.created_ts.utcoffset() == timedelta(0)


def test_unknown_backend_fails(monkeypatch):
    monkeypatch.setenv("DB_BACKEND", "mongo")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)  # type: ignore[call-arg]
