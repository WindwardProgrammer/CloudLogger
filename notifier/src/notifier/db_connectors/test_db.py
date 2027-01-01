"""
test_db.py

Contract tests for the notifier's base_db interface, plus the inbox consumer.

TestBaseDB holds every test any backend must pass. A backend gets tested by
subclassing it and overriding the `db` fixture (see TestSQLiteDB). Adding a new
backend (Postgres, Mongo, ...) only needs a new subclass + fixture.

Interface under test (base_db). Every method takes a session from db.session() and
never commits; the caller owns the transaction:
    add_new_inbox_event(session, event)             -> bool  (False if already stored)
    get_inbox_events(session, pending, limit)       -> list[InboxSchema]
    mark_inbox_processed(session, ids)              -> bool
    add_new_delivery(session, delivery)             -> bool  (False if already stored)
    get_deliveries(session, inbox_id)               -> list[deliverySchema]
    claim_deliveries(session, limit, lease_s)       -> list[ClaimedDelivery]
    record_delivery_result(session, id, status, ts) -> bool  (False unless SENDING)
    add_new_outbox_event(session, event)            -> bool
    get_outbox_events(session, pending, limit)      -> list[EventSchema]
    update_outbox_event(session, event)             -> bool
"""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone

import pytest
from confluent_kafka import TopicPartition
from pydantic import ValidationError

from notifier.common import Settings, setup_db
from notifier.consumer import process_message, rewind_to
from notifier.db_connectors.base_db import BaseDB
from notifier.db_connectors.sql_db import SQLDB, sqlBase
from notifier.main import ALERT_TYPES, build_deliveries, dispatch_batch
from notifier.models import (
    UNKNOWN_SOURCE,
    EventSchema,
    InboxSchema,
    alertEnum,
    deliverySchema,
    statusEnum,
)
from notifier.user_directory import UserDirectory

### Sample data

PAYLOAD = {"user_ids": [1, 2], "body": "System down"}


def make_inbox_event(
    id: int = 1, event_type: str = "alerts.email", source: str = "db"
) -> InboxSchema:
    """`id` is the source's id. The DB assigns its own, which is the same number only
    when events are stored as 1, 2, 3, ..."""
    return InboxSchema(
        id=id,
        source=source,
        source_id=id,
        created_ts=datetime(2026, 1, 3, 12, 0),
        event_type=event_type,
        payload=PAYLOAD,
    )


async def store_inbox_events(db: BaseDB, *ids: int) -> None:
    """Store one inbox event per id and commit."""
    with db.session() as session:
        for i in ids:
            assert await db.add_new_inbox_event(session, make_inbox_event(i)) is True
        session.commit()


EMAIL = alertEnum.ALERT_EMAIL.value
SMS = alertEnum.ALERT_SMS.value
ALERT_PAYLOAD = {"id": ["user-1", "user-2"], "body": "System down"}


def make_alert(
    id: int = 1, event_type: str = EMAIL, payload: dict | None = None
) -> InboxSchema:
    """An inbox event the dispatcher can turn into deliveries. For `id`, see make_inbox_event."""
    return InboxSchema(
        id=id,
        source_id=id,
        created_ts=datetime(2026, 1, 3, 12, 0),
        event_type=event_type,
        payload=ALERT_PAYLOAD if payload is None else payload,
    )


async def store(db: BaseDB, *events: InboxSchema) -> None:
    """Store these inbox events and commit."""
    with db.session() as session:
        for event in events:
            assert await db.add_new_inbox_event(session, event) is True
        session.commit()


def make_delivery(
    inbox_id: int = 1, user_id: str = "user-1", alert_type: alertEnum = alertEnum.ALERT_EMAIL
) -> deliverySchema:
    now = datetime(2026, 1, 3, 12, 0, tzinfo=UTC)
    return deliverySchema(
        alert_type=alert_type,
        inbox_id=inbox_id,
        user_id=user_id,
        next_attempt_ts=now,
        lease_until=now,
        status=statusEnum.PENDING,
    )


DISPATCH_SETTINGS = Settings(db_backend="sqlite", dispatch_batch_size=100)
# For alerts that list their own recipients. System alerts: see test_system_alerts.py.
NO_LOOKUPS: UserDirectory = None  # type: ignore[assignment]


def make_event(id: int = 1, event_type: str = "alerts") -> EventSchema:
    return EventSchema(
        id=id,
        created_ts=datetime(2026, 1, 3, 12, 0),
        published_ts=None,
        event_type=event_type,
        payload={"system_id": "sys-001", "severity": "high"},
    )


class FakeMessage:
    """Stand-in for confluent_kafka.Message, shaped like what the db/ relay sends:
    key = outbox id as text, topic = event type, value = JSON payload only,
    "source" header = the sending service."""

    def __init__(
        self,
        key: bytes | None = b"1",
        value: bytes | None = json.dumps(PAYLOAD).encode(),
        topic: str | None = "alerts.email",
        partition: int = 0,
        offset: int = 0,
        headers: list[tuple[str, bytes | None]] | None = [("source", b"db")],  # noqa: B006
    ):
        self._key, self._value, self._topic = key, value, topic
        self._partition, self._offset = partition, offset
        self._headers = headers

    def headers(self) -> list[tuple[str, bytes | None]] | None:
        return self._headers

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def topic(self) -> str | None:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def error(self) -> None:
        return None


### Unimplemented base class


class TestBaseDBUnimplemented:
    """The bare base_db must refuse every call."""

    @pytest.fixture
    def db(self) -> BaseDB:
        return BaseDB()

    def test_session_not_implemented(self, db: BaseDB):
        with pytest.raises(NotImplementedError):
            db.session()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method, args",
        [
            ("add_new_inbox_event", (None, make_inbox_event())),
            ("get_inbox_events", (None,)),
            ("mark_inbox_processed", (None, [1])),
            ("add_new_delivery", (None, make_delivery())),
            ("get_deliveries", (None,)),
            ("claim_deliveries", (None, 1, 60.0)),
            ("record_delivery_result", (None, 1, statusEnum.SENT)),
            ("add_new_outbox_event", (None, make_event())),
            ("get_outbox_events", (None,)),
            ("update_outbox_event", (None, make_event())),
        ],
    )
    async def test_raises_not_implemented(self, db: BaseDB, method: str, args: tuple):
        with pytest.raises(NotImplementedError):
            await getattr(db, method)(*args)


### Contract tests


class TestBaseDB:
    """Behaviour every base_db backend must provide. Subclasses supply `db`."""

    # Don't collect this class directly; it has no backend.
    __test__ = False

    @pytest.fixture
    def db(self) -> BaseDB:
        raise NotImplementedError("Backend test classes must override the db fixture")

    # --- Inbox ---

    @pytest.mark.asyncio
    async def test_inbox_add_and_get(self, db: BaseDB):
        event = make_inbox_event()
        with db.session() as session:
            assert await db.add_new_inbox_event(session, event) is True
            session.commit()
        with db.session() as session:
            assert await db.get_inbox_events(session) == [event]

    @pytest.mark.asyncio
    async def test_inbox_duplicate_id_is_skipped(self, db: BaseDB):
        await store_inbox_events(db, 1)
        redelivered = make_inbox_event(1)
        redelivered.payload = {"body": "changed"}
        with db.session() as session:
            assert await db.add_new_inbox_event(session, redelivered) is False
            session.commit()
        with db.session() as session:
            [stored] = await db.get_inbox_events(session, pending=False)
        assert stored.payload == PAYLOAD  # the first delivery wins; nothing overwritten

    @pytest.mark.asyncio
    async def test_inbox_duplicate_does_not_spoil_the_batch(self, db: BaseDB):
        # A duplicate in the middle of a transaction must not roll back its neighbours.
        await store_inbox_events(db, 2)
        with db.session() as session:
            assert await db.add_new_inbox_event(session, make_inbox_event(1)) is True
            assert await db.add_new_inbox_event(session, make_inbox_event(2)) is False
            assert await db.add_new_inbox_event(session, make_inbox_event(3)) is True
            session.commit()
        with db.session() as session:
            assert [e.source_id for e in await db.get_inbox_events(session)] == [2, 1, 3]

    @pytest.mark.asyncio
    async def test_inbox_same_id_from_two_sources(self, db: BaseDB):
        await store(db, make_inbox_event(42, source="db"), make_inbox_event(42, source="reports"))
        with db.session() as session:
            events = await db.get_inbox_events(session)
        assert [(e.source, e.source_id) for e in events] == [("db", 42), ("reports", 42)]
        assert events[0].id != events[1].id

    @pytest.mark.asyncio
    async def test_inbox_null_payload(self, db: BaseDB):
        event = InboxSchema(source_id=1, event_type="users.userChanged", payload=None)
        with db.session() as session:
            assert await db.add_new_inbox_event(session, event) is True
            session.commit()
        with db.session() as session:
            [stored] = await db.get_inbox_events(session)
        assert stored.payload is None

    @pytest.mark.asyncio
    async def test_inbox_not_committed_without_commit(self, db: BaseDB):
        with db.session() as session:
            await db.add_new_inbox_event(session, make_inbox_event())
            # no commit: session closes and rolls back
        with db.session() as session:
            assert await db.get_inbox_events(session, pending=False) == []

    @pytest.mark.asyncio
    async def test_inbox_limit_oldest_first(self, db: BaseDB):
        await store_inbox_events(db, 3, 1, 5, 2, 4)
        with db.session() as session:
            assert [e.source_id for e in await db.get_inbox_events(session, limit=2)] == [3, 1]

    @pytest.mark.asyncio
    async def test_inbox_empty(self, db: BaseDB):
        with db.session() as session:
            assert await db.get_inbox_events(session) == []

    @pytest.mark.asyncio
    async def test_mark_inbox_processed(self, db: BaseDB):
        await store_inbox_events(db, 1, 2, 3)
        before = datetime.now(UTC)
        with db.session() as session:
            assert await db.mark_inbox_processed(session, [1, 3]) is True
            session.commit()
        with db.session() as session:
            pending = await db.get_inbox_events(session, pending=True)
            everything = await db.get_inbox_events(session, pending=False)
        assert [e.id for e in pending] == [2]
        processed = {e.id: e.processed_ts for e in everything}
        assert processed[2] is None
        for i in (1, 3):
            ts = processed[i]
            assert ts is not None
            # Must be stored as UTC: compare with an aware "now" (tolerates clock rounding).
            assert before - timedelta(seconds=1) <= ts <= datetime.now(UTC) + timedelta(seconds=1)

    @pytest.mark.asyncio
    async def test_mark_inbox_processed_unknown_ids(self, db: BaseDB):
        await store_inbox_events(db, 1)
        with db.session() as session:
            await db.mark_inbox_processed(session, [999])
            await db.mark_inbox_processed(session, [])
            session.commit()
        with db.session() as session:
            assert [e.id for e in await db.get_inbox_events(session)] == [1]

    @pytest.mark.asyncio
    async def test_inbox_filter_by_event_type(self, db: BaseDB):
        await store(db, make_alert(1, EMAIL), make_alert(2, "users.userChanged"), make_alert(3, SMS))
        with db.session() as session:
            alerts = await db.get_inbox_events(session, event_types=[EMAIL, SMS])
            users = await db.get_inbox_events(session, event_types=["users.userChanged"])
            none = await db.get_inbox_events(session, event_types=[])
        assert [e.id for e in alerts] == [1, 3]
        assert [e.id for e in users] == [2]
        assert none == []

    # --- Deliveries ---

    @pytest.mark.asyncio
    async def test_delivery_add_and_get(self, db: BaseDB):
        await store(db, make_alert(1))
        with db.session() as session:
            assert await db.add_new_delivery(session, make_delivery(1, "user-1")) is True
            assert await db.add_new_delivery(session, make_delivery(1, "user-2")) is True
            session.commit()
        with db.session() as session:
            deliveries = await db.get_deliveries(session)
        assert [(d.user_id, d.inbox_id) for d in deliveries] == [("user-1", 1), ("user-2", 1)]
        first = deliveries[0]
        assert first.id is not None  # assigned by the database
        assert first.alert_type is alertEnum.ALERT_EMAIL  # read back as the enum
        assert first.status is statusEnum.PENDING
        assert first.next_attempt_ts == datetime(2026, 1, 3, 12, 0, tzinfo=UTC)

    @pytest.mark.asyncio
    async def test_delivery_duplicate_is_skipped(self, db: BaseDB):
        await store(db, make_alert(1))
        with db.session() as session:
            assert await db.add_new_delivery(session, make_delivery(1, "user-1")) is True
            assert await db.add_new_delivery(session, make_delivery(1, "user-1")) is False
            # Same user, different channel: a separate delivery.
            sms = make_delivery(1, "user-1", alertEnum.ALERT_SMS)
            assert await db.add_new_delivery(session, sms) is True
            session.commit()
        with db.session() as session:
            assert len(await db.get_deliveries(session)) == 2

    @pytest.mark.asyncio
    async def test_delivery_filter_by_inbox_id(self, db: BaseDB):
        await store(db, make_alert(1), make_alert(2))
        with db.session() as session:
            await db.add_new_delivery(session, make_delivery(1))
            await db.add_new_delivery(session, make_delivery(2))
            session.commit()
        with db.session() as session:
            assert [d.inbox_id for d in await db.get_deliveries(session, inbox_id=2)] == [2]

    @pytest.mark.asyncio
    async def test_delivery_not_committed_without_commit(self, db: BaseDB):
        await store(db, make_alert(1))
        with db.session() as session:
            await db.add_new_delivery(session, make_delivery(1))
        with db.session() as session:
            assert await db.get_deliveries(session) == []

    # --- Deliveries: claim / record ---

    async def _store_deliveries(self, db: BaseDB, *deliveries: deliverySchema) -> None:
        await store(db, make_alert(1))
        with db.session() as session:
            for d in deliveries:
                assert await db.add_new_delivery(session, d) is True
            session.commit()

    @pytest.mark.asyncio
    async def test_claim_marks_sending(self, db: BaseDB):
        await self._store_deliveries(db, make_delivery(user_id="a"), make_delivery(user_id="b"))
        before = datetime.now(UTC)
        with db.session() as session:
            claimed = await db.claim_deliveries(session, limit=10, lease_s=60)
            session.commit()
        assert [c.delivery.user_id for c in claimed] == ["a", "b"]
        for c in claimed:
            assert c.payload == ALERT_PAYLOAD  # joined from the inbox event
            d = c.delivery
            assert d.status is statusEnum.SENDING
            assert d.attempts == 1
            assert d.lease_until >= before + timedelta(seconds=59)
        with db.session() as session:
            assert all(d.status is statusEnum.SENDING for d in await db.get_deliveries(session))
            # Leased: nothing left to claim.
            assert await db.claim_deliveries(session, limit=10, lease_s=60) == []

    @pytest.mark.asyncio
    async def test_claim_respects_limit(self, db: BaseDB):
        await self._store_deliveries(db, *(make_delivery(user_id=u) for u in "abc"))
        with db.session() as session:
            assert len(await db.claim_deliveries(session, limit=2, lease_s=60)) == 2
            session.commit()
        with db.session() as session:
            assert [c.delivery.user_id for c in await db.claim_deliveries(session, 10, 60)] == ["c"]

    @pytest.mark.asyncio
    async def test_claim_skips_not_yet_due_and_finished(self, db: BaseDB):
        later = make_delivery(user_id="later")
        later.status = statusEnum.RETRY
        later.next_attempt_ts = datetime.now(UTC) + timedelta(hours=1)
        sent = make_delivery(user_id="sent")
        sent.status = statusEnum.SENT
        failed = make_delivery(user_id="failed")
        failed.status = statusEnum.FAILURE_PERMANENT
        due_retry = make_delivery(user_id="due")
        due_retry.status = statusEnum.RETRY
        await self._store_deliveries(db, later, sent, failed, due_retry)
        with db.session() as session:
            assert [c.delivery.user_id for c in await db.claim_deliveries(session, 10, 60)] == ["due"]

    @pytest.mark.asyncio
    async def test_claim_takes_back_expired_lease(self, db: BaseDB):
        await self._store_deliveries(db, make_delivery())
        with db.session() as session:
            await db.claim_deliveries(session, 10, lease_s=0)  # expires at once
            session.commit()
        with db.session() as session:
            [again] = await db.claim_deliveries(session, 10, lease_s=60)
        assert again.delivery.attempts == 2

    @pytest.mark.asyncio
    async def test_claim_payload_per_inbox_event(self, db: BaseDB):
        await store(db, make_alert(1), make_alert(2, payload={"id": ["x"], "body": "two"}))
        with db.session() as session:
            await db.add_new_delivery(session, make_delivery(1, "a"))
            await db.add_new_delivery(session, make_delivery(2, "b"))
            session.commit()
        with db.session() as session:
            claimed = await db.claim_deliveries(session, 10, 60)
        assert {c.delivery.inbox_id: c.payload["body"] for c in claimed if c.payload} == {
            1: "System down", 2: "two"
        }

    @pytest.mark.asyncio
    async def test_claim_not_committed_without_commit(self, db: BaseDB):
        await self._store_deliveries(db, make_delivery())
        with db.session() as session:
            await db.claim_deliveries(session, 10, 60)
        with db.session() as session:
            [d] = await db.get_deliveries(session)
        assert d.status is statusEnum.PENDING and d.attempts == 0

    @pytest.mark.asyncio
    async def test_record_result(self, db: BaseDB):
        await self._store_deliveries(db, make_delivery(user_id="a"), make_delivery(user_id="b"))
        retry_at = datetime(2030, 1, 1, tzinfo=UTC)
        with db.session() as session:
            a, b = (c.delivery for c in await db.claim_deliveries(session, 10, 60))
            assert a.id is not None and b.id is not None
            assert await db.record_delivery_result(session, a.id, statusEnum.SENT) is True
            assert await db.record_delivery_result(session, b.id, statusEnum.RETRY, retry_at) is True
            session.commit()
        with db.session() as session:
            a, b = await db.get_deliveries(session)
        assert a.status is statusEnum.SENT
        assert b.status is statusEnum.RETRY and b.next_attempt_ts == retry_at

    @pytest.mark.asyncio
    async def test_record_only_while_sending(self, db: BaseDB):
        await self._store_deliveries(db, make_delivery())
        with db.session() as session:
            [d] = await db.get_deliveries(session)
            assert d.id is not None
            # Never claimed: PENDING, so nothing to record.
            assert await db.record_delivery_result(session, d.id, statusEnum.SENT) is False
            assert await db.record_delivery_result(session, 999, statusEnum.SENT) is False
            await db.claim_deliveries(session, 10, 60)
            assert await db.record_delivery_result(session, d.id, statusEnum.SENT) is True
            # Already recorded.
            assert await db.record_delivery_result(session, d.id, statusEnum.RETRY) is False

    # --- Outbox ---

    @pytest.mark.asyncio
    async def test_outbox_add_and_get(self, db: BaseDB):
        event = make_event()
        with db.session() as session:
            assert await db.add_new_outbox_event(session, event) is True
            session.commit()
        with db.session() as session:
            assert await db.get_outbox_events(session) == [event]

    @pytest.mark.asyncio
    async def test_outbox_not_committed_without_commit(self, db: BaseDB):
        with db.session() as session:
            await db.add_new_outbox_event(session, make_event())
        with db.session() as session:
            assert await db.get_outbox_events(session) == []

    @pytest.mark.asyncio
    async def test_outbox_pending_filter_and_update(self, db: BaseDB):
        with db.session() as session:
            for i in (1, 2, 3):
                await db.add_new_outbox_event(session, make_event(i))
            session.commit()

        sent = make_event(2)
        sent.published_ts = datetime(2026, 1, 4, 12, 0)
        with db.session() as session:
            assert await db.update_outbox_event(session, sent) is True
            session.commit()

        with db.session() as session:
            pending = await db.get_outbox_events(session, pending=True)
            everything = await db.get_outbox_events(session, pending=False)
        assert [e.id for e in pending] == [1, 3]
        assert [e.id for e in everything] == [1, 2, 3]
        assert everything[1].published_ts == sent.published_ts

    @pytest.mark.asyncio
    async def test_outbox_limit(self, db: BaseDB):
        with db.session() as session:
            for i in range(1, 6):
                await db.add_new_outbox_event(session, make_event(i))
            session.commit()
        with db.session() as session:
            assert [e.id for e in await db.get_outbox_events(session, limit=2)] == [1, 2]

    @pytest.mark.asyncio
    async def test_outbox_update_missing(self, db: BaseDB):
        with db.session() as session:
            assert await db.update_outbox_event(session, make_event(999)) is False

    # --- Consumer: process_message (fake kafka messages) ---

    @pytest.mark.asyncio
    async def test_consume_stores_message(self, db: BaseDB):
        assert await process_message(db, FakeMessage(key=b"42")) is True  # type: ignore[arg-type]
        with db.session() as session:
            [event] = await db.get_inbox_events(session)
        assert event.source_id == 42  # from the message key, not the payload
        assert event.source == "db"  # from the header
        assert event.event_type == "alerts.email"  # from the topic
        assert event.payload == PAYLOAD
        assert event.processed_ts is None

    @pytest.mark.asyncio
    async def test_consume_redelivery_is_handled_once(self, db: BaseDB):
        message = FakeMessage(key=b"7")
        assert await process_message(db, message) is True  # type: ignore[arg-type]
        # Kafka redelivers (offset commit was lost): still "handled", so it gets committed.
        assert await process_message(db, message) is True  # type: ignore[arg-type]
        with db.session() as session:
            assert len(await db.get_inbox_events(session, pending=False)) == 1

    @pytest.mark.asyncio
    async def test_consume_same_key_from_two_services(self, db: BaseDB):
        for headers in ([("source", b"db")], [("trace", b"x"), ("source", b"reports")], None):
            message = FakeMessage(key=b"7", headers=headers)
            assert await process_message(db, message) is True  # type: ignore[arg-type]
        with db.session() as session:
            events = await db.get_inbox_events(session)
        assert [(e.source, e.source_id) for e in events] == [
            ("db", 7), ("reports", 7), (UNKNOWN_SOURCE, 7)
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [b"null", None], ids=["json-null", "no-value"])
    async def test_consume_empty_payload_is_valid(self, db: BaseDB, value: bytes | None):
        # The relay sends json.dumps(None) == "null" for events without a payload.
        assert await process_message(db, FakeMessage(value=value)) is True  # type: ignore[arg-type]
        with db.session() as session:
            [event] = await db.get_inbox_events(session)
        assert event.payload is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "message",
        [
            FakeMessage(value=b"not json"),
            FakeMessage(value=b"[1, 2]"),  # JSON, but not an object
            FakeMessage(value=b"\xff\xfe"),  # not UTF-8
            FakeMessage(key=None),
            FakeMessage(key=b"abc"),  # id must be numeric
            FakeMessage(key=b"\xff"),  # key not UTF-8
            FakeMessage(topic=None),
            FakeMessage(key=b"9223372036854775808"),  # too big for the column
            FakeMessage(headers=[("source", b"")]),
            FakeMessage(headers=[("source", b"\xff")]),
            FakeMessage(headers=[("source", b"a\x00b")]),
        ],
        ids=["bad-json", "json-list", "bad-utf8-value", "no-key", "non-numeric-key",
             "bad-utf8-key", "no-topic", "huge-key", "empty-source", "bad-utf8-source",
             "nul-source"],
    )
    async def test_consume_rejects_invalid(self, db: BaseDB, message: FakeMessage):
        assert await process_message(db, message) is False  # type: ignore[arg-type]
        with db.session() as session:
            assert await db.get_inbox_events(session, pending=False) == []


    # --- Dispatcher: dispatch_batch ---

    @pytest.mark.asyncio
    async def test_dispatch_creates_deliveries_and_marks_processed(self, db: BaseDB):
        await store(db, make_alert(1, EMAIL), make_alert(2, SMS, {"id": ["user-3"]}))
        assert await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS) == 2
        with db.session() as session:
            deliveries = await db.get_deliveries(session)
            pending = await db.get_inbox_events(session)
        assert [(d.inbox_id, d.alert_type, d.user_id) for d in deliveries] == [
            (1, alertEnum.ALERT_EMAIL, "user-1"),
            (1, alertEnum.ALERT_EMAIL, "user-2"),
            (2, alertEnum.ALERT_SMS, "user-3"),
        ]
        assert pending == []

    @pytest.mark.asyncio
    async def test_dispatch_nothing_pending(self, db: BaseDB):
        assert await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS) == 0

    @pytest.mark.asyncio
    async def test_dispatch_leaves_non_alert_events_pending(self, db: BaseDB):
        await store(db, make_alert(1, "users.userChanged"), make_alert(2, EMAIL))
        assert await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS) == 1
        with db.session() as session:
            assert [e.id for e in await db.get_inbox_events(session)] == [1]

    @pytest.mark.asyncio
    async def test_dispatch_marks_invalid_alert_processed(self, db: BaseDB):
        await store(db, make_alert(1, EMAIL, {"body": "no recipients"}), make_alert(2, EMAIL))
        assert await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS) == 2
        with db.session() as session:
            assert await db.get_inbox_events(session) == []
            assert {d.inbox_id for d in await db.get_deliveries(session)} == {2}

    @pytest.mark.asyncio
    async def test_dispatch_duplicate_recipients_deliver_once(self, db: BaseDB):
        await store(db, make_alert(1, EMAIL, {"id": ["user-1", "user-1"]}))
        await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS)
        with db.session() as session:
            assert len(await db.get_deliveries(session)) == 1

    @pytest.mark.asyncio
    async def test_dispatch_respects_batch_size(self, db: BaseDB):
        await store(db, make_alert(1), make_alert(2), make_alert(3))
        settings = Settings(db_backend="sqlite", dispatch_batch_size=2)
        assert await dispatch_batch(db, settings, NO_LOOKUPS) == 2
        assert await dispatch_batch(db, settings, NO_LOOKUPS) == 1
        assert await dispatch_batch(db, settings, NO_LOOKUPS) == 0

    @pytest.mark.asyncio
    async def test_dispatch_failure_commits_nothing(self, db: BaseDB, monkeypatch):
        await store(db, make_alert(1))
        calls = 0

        async def fail_second(session, delivery):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("DB went away")
            return await type(db).add_new_delivery(db, session, delivery)

        monkeypatch.setattr(db, "add_new_delivery", fail_second)
        with pytest.raises(RuntimeError):
            await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS)
        monkeypatch.undo()
        with db.session() as session:
            assert await db.get_deliveries(session) == []  # first delivery rolled back
            assert [e.id for e in await db.get_inbox_events(session)] == [1]  # still pending
        # The retry picks the event up again and completes it.
        assert await dispatch_batch(db, DISPATCH_SETTINGS, NO_LOOKUPS) == 1


### Dispatcher helpers (no DB)


class TestBuildDeliveries:
    def test_one_delivery_per_recipient(self):
        deliveries = build_deliveries(make_alert(5, SMS))
        assert deliveries is not None
        assert [d.user_id for d in deliveries] == ["user-1", "user-2"]
        for d in deliveries:
            assert d.inbox_id == 5
            assert d.alert_type is alertEnum.ALERT_SMS
            assert d.status is statusEnum.PENDING
            assert d.next_attempt_ts <= datetime.now(UTC)  # due now

    def test_alert_types_match_enum(self):
        assert set(ALERT_TYPES) == {a.value for a in alertEnum}

    @pytest.mark.parametrize(
        "event",
        [
            make_alert(event_type="users.userChanged"),
            InboxSchema(id=1, source_id=1, event_type=EMAIL, payload=None),
            make_alert(payload={"body": "no id"}),
            make_alert(payload={"id": []}),
            make_alert(payload={"id": "user-1"}),  # a string, not a list
            make_alert(payload={"id": [1, 2]}),  # not strings
            make_alert(payload={"id": [None]}),
        ],
        ids=["not-alert", "no-payload", "no-id", "empty-list", "string-id", "int-ids", "null-id"],
    )
    def test_invalid_events(self, event: InboxSchema):
        assert build_deliveries(event) is None


### Consumer helpers (no DB)


class FakeConsumer:
    """Records seek() calls."""

    def __init__(self):
        self.seeks: list[TopicPartition] = []

    def seek(self, tp: TopicPartition) -> None:
        self.seeks.append(tp)


class TestRewind:
    def test_rewind_seeks_to_the_message(self):
        consumer = FakeConsumer()
        rewind_to(consumer, FakeMessage(partition=3, offset=17))  # type: ignore[arg-type]
        [tp] = consumer.seeks
        assert (tp.topic, tp.partition, tp.offset) == ("alerts.email", 3, 17)

    def test_rewind_without_position_fails(self):
        with pytest.raises(ValueError):
            rewind_to(FakeConsumer(), FakeMessage(topic=None))  # type: ignore[arg-type]


### Schemas


class TestSchemas:
    def test_naive_is_assumed_utc(self):
        event = make_inbox_event()
        assert event.created_ts == datetime(2026, 1, 3, 12, 0, tzinfo=UTC)

    def test_aware_is_converted_to_utc(self):
        event = InboxSchema(
            source_id=1,
            created_ts=datetime(2026, 1, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5))),
            event_type="alerts.email",
            payload=None,
        )
        assert event.created_ts.tzinfo == UTC
        assert event.created_ts.hour == 12

    def test_inbox_created_ts_defaults_to_now(self):
        before = datetime.now(UTC)
        event = InboxSchema(source_id=1, event_type="alerts.email", payload=None)
        assert before <= event.created_ts <= datetime.now(UTC)

    def test_inbox_source_id_is_required(self):
        with pytest.raises(ValidationError):
            InboxSchema(event_type="alerts.email", payload=None)  # type: ignore[call-arg]

    def test_inbox_source_id_from_key_text(self):
        # The consumer passes the decoded kafka key ("42"); it must become an int.
        event = InboxSchema.model_validate({"source_id": "42", "event_type": "t", "payload": None})
        assert event.source_id == 42


### Config / setup_db


class TestSettings:
    """common.Settings + setup_db. _env_file=None keeps a local .env out of it."""

    def test_reads_env(self, monkeypatch):
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("DATABASE_URL", "sqlite:///from-env.db")
        monkeypatch.setenv("KAFKA_GROUP_ID", "notifier-test")
        monkeypatch.setenv("KAFKA_TOPICS", '["alerts.email", "users.userChanged"]')
        settings = Settings(_env_file=None)  # type: ignore[call-arg]
        assert settings.db_backend == "sqlite"
        assert settings.database_url == "sqlite:///from-env.db"
        assert settings.kafka_group_id == "notifier-test"
        assert settings.kafka_topics == ["alerts.email", "users.userChanged"]

    def test_default_topics_are_regex_subscriptions(self, monkeypatch):
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.delenv("KAFKA_TOPICS", raising=False)
        settings = Settings(_env_file=None)  # type: ignore[call-arg]
        assert settings.kafka_topics == [r"^alerts\..*", r"^users\..*"]

    def test_missing_backend_fails(self, monkeypatch):
        monkeypatch.delenv("DB_BACKEND", raising=False)
        with pytest.raises(ValidationError):
            Settings(_env_file=None)  # type: ignore[call-arg]

    def test_unknown_backend_fails(self, monkeypatch):
        monkeypatch.setenv("DB_BACKEND", "mongo")
        with pytest.raises(ValidationError):
            Settings(_env_file=None)  # type: ignore[call-arg]

    def test_setup_db_uses_database_url(self, tmp_path):
        settings = Settings(  # type: ignore[call-arg]
            _env_file=None,  # type: ignore[call-arg]
            db_backend="sqlite",
            database_url=f"sqlite:///{tmp_path / 'setup.db'}",
        )
        database = setup_db(settings)
        assert isinstance(database, SQLDB)
        assert database.engine.url.database == str(tmp_path / "setup.db")
        database.engine.dispose()

    def test_setup_db_postgres_backend(self):
        # Engine creation is lazy: no server needed to check the URL is used.
        settings = Settings(  # type: ignore[call-arg]
            _env_file=None,  # type: ignore[call-arg]
            db_backend="postgres",
            database_url="postgresql+psycopg://user:pw@notifier-postgres:5432/app",
        )
        database = setup_db(settings)
        assert isinstance(database, SQLDB)
        assert database.engine.dialect.name == "postgresql"
        database.engine.dispose()


### Backends


class TestSQLiteDB(TestBaseDB):
    __test__ = True

    @pytest.fixture
    def db(self, tmp_path) -> Iterator[SQLDB]:
        # Fresh file DB per test; never touches /code/data/app.db.
        database = SQLDB(f"sqlite:///{tmp_path / 'test.db'}")
        # Alembic owns the schema in deployment; tests build it straight from the models.
        sqlBase.metadata.create_all(database.engine)
        yield database
        database.engine.dispose()

