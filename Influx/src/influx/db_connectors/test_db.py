"""
test_db.py

Tests for the parts every backend shares: the BaseDB interface, the timestamp type and
backend selection. The InfluxDB write is tested in test_consumer.py.
"""

from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from influx.common import Settings
from influx.db_connectors.base_db import BaseDB
from influx.models import EventSchema, SystemDataMessage, SystemReading

NOON = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def make_message(received_ts: datetime = NOON) -> SystemDataMessage:
    return SystemDataMessage(dedup_id=uuid4(), received_ts=received_ts, data={"sensor_1": 1.0})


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
            ("write_reading", (SystemReading(system_id="sys-001", message=make_message()),)),
            (
                "previous_value",
                (SystemReading(system_id="sys-001", message=make_message()), "Fault"),
            ),
        ],
    )
    async def test_raises_not_implemented(self, method: str, args: tuple):
        with pytest.raises(NotImplementedError):
            await getattr(BaseDB(), method)(*args)


class TestUTCDateTime:
    def test_naive_is_assumed_utc(self):
        assert make_message(datetime(2026, 1, 1, 12, 0)).received_ts == NOON

    def test_aware_is_converted_to_utc(self):
        minus_five = timezone(timedelta(hours=-5))
        message = make_message(datetime(2026, 1, 1, 7, 0, tzinfo=minus_five))
        assert message.received_ts == NOON
        assert message.received_ts.utcoffset() == timedelta(0)


def test_unknown_backend_fails(monkeypatch):
    monkeypatch.setenv("DB_BACKEND", "mongo")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)  # type: ignore[call-arg]
