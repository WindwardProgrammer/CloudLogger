"""
test_system_alerts.py

Tests for alerts.system events: recipient lookup (against a fake user DB API), dispatch,
and the text each channel gets.
"""

from collections.abc import Iterator

import httpx
import pytest

from notifier.common import Settings
from notifier.db_connectors.sql_db import SQLDB, sqlBase
from notifier.main import build_system_deliveries, dispatch_batch
from notifier.models import SYSTEM_ALERT, InboxSchema, alertEnum, statusEnum
from notifier.render import SMS_MAX_CHARS, render_payload
from notifier.senders.sender import SenderPool, SendResult, SendStatus
from notifier.user_directory import UserDirectory

SETTINGS = Settings(db_backend="sqlite")
EMAIL, SMS, WEBHOOK = alertEnum.ALERT_EMAIL, alertEnum.ALERT_SMS, alertEnum.ALERT_WEBHOOK
ALERT = {
    "system_id": "sys-1",
    "severity": "critical",
    "title": "Pump over temperature",
    "short": "Pump at 95C",
    "body": "The pump reached 95C at 12:00.",
}
REGISTERED = [
    {"user_id": 1, "type": 1, "path": "a@example.com"},
    {"user_id": 1, "type": 4, "path": "+15551234567"},
    {"user_id": 2, "type": 2, "path": "https://hooks.example.com/x"},
]
RECIPIENTS = [
    (EMAIL, "a@example.com"),
    (SMS, "+15551234567"),
    (WEBHOOK, "https://hooks.example.com/x"),
]


class FakeUserDB:
    """The user DB's API. `systems` maps an id to its recipients, or to an httpx.Response."""

    def __init__(self, systems: dict | None = None):
        self.systems = {"sys-1": REGISTERED} if systems is None else systems
        self.down = False
        self.requests: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request.url.raw_path.decode())
        if self.down:
            raise httpx.ConnectError("refused")
        system_id = request.url.path.removeprefix("/systems/").removesuffix("/recipients")
        if system_id not in self.systems:
            return httpx.Response(404, json={"detail": "System not found"})
        answer = self.systems[system_id]
        return answer if isinstance(answer, httpx.Response) else httpx.Response(200, json=answer)

    def directory(self, cache_ttl_s: float = 60.0) -> UserDirectory:
        return UserDirectory("http://db", cache_ttl_s, 1.0, httpx.MockTransport(self))


@pytest.fixture
def db(tmp_path) -> Iterator[SQLDB]:
    database = SQLDB(f"sqlite:///{tmp_path / 'test.db'}")
    sqlBase.metadata.create_all(database.engine)
    yield database
    database.engine.dispose()


def system_alert(id: int = 1, **changes) -> InboxSchema:
    return InboxSchema(id=id, source_id=id, event_type=SYSTEM_ALERT, payload=ALERT | changes)


def email_alert(id: int) -> InboxSchema:
    return InboxSchema(
        id=id, source_id=id, event_type=EMAIL.value, payload={"id": ["direct@example.com"], "body": "Hi"}
    )


async def store(db: SQLDB, *events: InboxSchema) -> None:
    with db.session() as session:
        for event in events:
            assert await db.add_new_inbox_event(session, event)
        session.commit()


async def stored(db: SQLDB) -> tuple[list[tuple], list[int]]:
    """(inbox id, channel, address) per delivery, and the ids of pending events."""
    with db.session() as session:
        deliveries = await db.get_deliveries(session)
        pending = await db.get_inbox_events(session)
    return [(d.inbox_id, d.alert_type, d.user_id) for d in deliveries], [e.id for e in pending]


### Recipient lookup


class TestUserDirectory:
    @pytest.mark.asyncio
    async def test_recipients_are_cached(self):
        api = FakeUserDB()
        directory = api.directory()
        assert await directory.recipients("sys-1") == RECIPIENTS
        api.down = True
        assert await directory.recipients("sys-1") == RECIPIENTS
        assert api.requests == ["/systems/sys-1/recipients"]

    @pytest.mark.asyncio
    async def test_cache_expires(self):
        api = FakeUserDB()
        directory = api.directory(cache_ttl_s=0)
        await directory.recipients("sys-1")
        api.systems["sys-1"] = REGISTERED[:1]
        assert await directory.recipients("sys-1") == RECIPIENTS[:1]

    @pytest.mark.asyncio
    async def test_unknown_and_empty_are_not_cached(self):
        api = FakeUserDB({})
        directory = api.directory()
        assert await directory.recipients("sys-1") is None
        api.systems["sys-1"] = []
        assert await directory.recipients("sys-1") == []
        api.systems["sys-1"] = REGISTERED
        assert await directory.recipients("sys-1") == RECIPIENTS

    @pytest.mark.asyncio
    async def test_id_is_escaped(self):
        api = FakeUserDB({"a b?#%": REGISTERED})
        assert await api.directory().recipients("a b?#%") == RECIPIENTS
        assert api.requests == ["/systems/a%20b%3F%23%25/recipients"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("system_id", ["a/b", ".", "..", "x" * 1001])
    async def test_impossible_ids_are_unknown(self, system_id: str):
        api = FakeUserDB()
        assert await api.directory().recipients(system_id) is None
        assert api.requests == []

    @pytest.mark.asyncio
    async def test_unknown_type_is_skipped(self):
        api = FakeUserDB({"sys-1": [{"user_id": 1, "type": 8, "path": "x"}, *REGISTERED]})
        assert await api.directory().recipients("sys-1") == RECIPIENTS

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "answer",
        [
            httpx.Response(404, json={"detail": "Not Found"}),  # wrong URL
            httpx.Response(500, text="oops"),
            httpx.Response(200, text="not json"),
            httpx.Response(200, json=[{"type": 1}]),
        ],
        ids=["wrong-url", "server-error", "not-json", "wrong-shape"],
    )
    async def test_unexpected_answers_raise(self, answer: httpx.Response):
        with pytest.raises(RuntimeError):
            await FakeUserDB({"sys-1": answer}).directory().recipients("sys-1")


### Dispatch


class TestDispatch:
    @pytest.mark.asyncio
    async def test_one_delivery_per_address(self, db: SQLDB):
        await store(db, system_alert(1))
        assert await dispatch_batch(db, SETTINGS, FakeUserDB().directory()) == 1
        assert await stored(db) == ([(1, *r) for r in RECIPIENTS], [])

    @pytest.mark.asyncio
    async def test_shared_address_is_alerted_once(self, db: SQLDB):
        shared = [{"user_id": u, "type": 2, "path": "https://hooks.example.com/x"} for u in (1, 2)]
        await store(db, system_alert())
        await dispatch_batch(db, SETTINGS, FakeUserDB({"sys-1": shared}).directory())
        assert len((await stored(db))[0]) == 1

    @pytest.mark.asyncio
    async def test_nobody_to_alert_or_unknown_system_is_processed(self, db: SQLDB):
        await store(db, system_alert(1), system_alert(2, system_id="nope"))
        assert await dispatch_batch(db, SETTINGS, FakeUserDB({"sys-1": []}).directory()) == 2
        assert await stored(db) == ([], [])

    @pytest.mark.asyncio
    async def test_user_db_down_holds_only_system_alerts(self, db: SQLDB):
        api = FakeUserDB()
        api.down = True
        directory = api.directory()
        await store(db, system_alert(1), system_alert(2), email_alert(3))

        assert await dispatch_batch(db, SETTINGS, directory) == 1
        assert await stored(db) == ([(3, EMAIL, "direct@example.com")], [1, 2])
        assert len(api.requests) == 1  # one timeout per batch, not one per alert
        with pytest.raises(RuntimeError, match="2 system alerts"):  # so the loop backs off
            await dispatch_batch(db, SETTINGS, directory)

        api.down = False
        assert await dispatch_batch(db, SETTINGS, directory) == 2
        deliveries, pending = await stored(db)
        assert len(deliveries) == 1 + 2 * len(RECIPIENTS) and pending == []

    @pytest.mark.asyncio
    async def test_one_failing_lookup_does_not_hold_up_others(self, db: SQLDB):
        api = FakeUserDB({"bad": httpx.Response(500), "sys-1": REGISTERED})
        await store(db, system_alert(1, system_id="bad"), system_alert(2))
        assert await dispatch_batch(db, SETTINGS, api.directory()) == 1
        deliveries, pending = await stored(db)
        assert {d[0] for d in deliveries} == {2} and pending == [1]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "payload",
        [
            None,
            {},
            ALERT | {"system_id": ""},
            ALERT | {"title": ""},
            ALERT | {"severity": "bad"},
            {k: v for k, v in ALERT.items() if k != "severity"},
            ALERT | {"body": 5},
        ],
    )
    async def test_invalid_alerts(self, payload: dict | None):
        api = FakeUserDB()
        event = InboxSchema(id=1, source_id=1, event_type=SYSTEM_ALERT, payload=payload)
        assert await build_system_deliveries(event, api.directory()) is None
        assert api.requests == []


### Text per channel


class TestRender:
    def test_each_channel(self):
        subject = "[CRITICAL] Pump over temperature"
        assert render_payload(SYSTEM_ALERT, EMAIL, ALERT) == {
            "subject": subject, "body": "The pump reached 95C at 12:00."
        }
        assert render_payload(SYSTEM_ALERT, SMS, ALERT)["body"] == "[CRITICAL] Pump at 95C"
        assert render_payload(SYSTEM_ALERT, WEBHOOK, ALERT)["body"] == (
            f"{subject}\nThe pump reached 95C at 12:00."
        )

    def test_title_only(self):
        alert = {"system_id": "s", "severity": "info", "title": "Back online"}
        assert render_payload(SYSTEM_ALERT, EMAIL, alert)["body"] == "Back online"
        assert render_payload(SYSTEM_ALERT, SMS, alert)["body"] == "[INFO] Back online"
        assert render_payload(SYSTEM_ALERT, WEBHOOK, alert)["body"] == "[INFO] Back online"

    def test_long_sms_is_cut(self):
        text = render_payload(SYSTEM_ALERT, SMS, ALERT | {"short": "x" * 500})["body"]
        assert len(text) == SMS_MAX_CHARS and text.endswith("...")

    def test_channel_topics_are_unchanged(self):
        payload = {"id": ["a@example.com"], "body": "Hi"}
        assert render_payload(EMAIL.value, EMAIL, payload) is payload

    @pytest.mark.asyncio
    async def test_sender_gets_the_rendered_text(self, db: SQLDB):
        calls: list[tuple[str, dict]] = []

        class Recorder:
            alert_type = SMS

            def send(self, address: str, payload: dict) -> SendResult:
                calls.append((address, payload))
                return SendResult(SendStatus.SENT)

        await store(db, system_alert())
        await dispatch_batch(db, SETTINGS, FakeUserDB({"sys-1": REGISTERED[1:2]}).directory())
        pool = SenderPool(db, {SMS: Recorder()}, SETTINGS)
        try:
            await pool.claim_and_submit()
        finally:
            pool.shutdown(wait=True)
        [(address, payload)] = calls
        assert (address, payload["body"]) == ("+15551234567", "[CRITICAL] Pump at 95C")
        with db.session() as session:
            [delivery] = await db.get_deliveries(session)
        assert delivery.status is statusEnum.SENT
