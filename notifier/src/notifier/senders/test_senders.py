"""
test_senders.py

Tests for the sender pool (claim -> send -> record) on SQLite with fake senders, the
retry/backoff rules, and the webhook driver against a local HTTP server.
"""

import json
import socket
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from notifier.common import Settings
from notifier.db_connectors.sql_db import SQLDB, sqlBase
from notifier.main import build_senders, dispatch_batch
from notifier.models import InboxSchema, alertEnum, statusEnum
from notifier.senders.graph_mail import GraphMailSender
from notifier.senders.sender import (
    SenderPool,
    SendResult,
    SendStatus,
    outcome,
    retry_delay,
)
from notifier.senders.twilio import TwilioSender
from notifier.senders.webhook import (
    WebhookSender,
    classify_status,
    format_body,
    is_public,
)

SETTINGS = Settings(
    db_backend="sqlite",
    sender_workers=2,
    sender_max_attempts=3,
    sender_backoff_base_s=10,
    sender_backoff_max_s=60,
)
WEBHOOK = alertEnum.ALERT_WEBHOOK


### Fixtures and fakes


@pytest.fixture
def db(tmp_path) -> Iterator[SQLDB]:
    database = SQLDB(f"sqlite:///{tmp_path / 'test.db'}")
    sqlBase.metadata.create_all(database.engine)
    yield database
    database.engine.dispose()


class FakeSender:
    """Returns a fixed result (or raises), recording each call. Can block until released."""

    def __init__(self, result: SendResult | Exception, alert_type: alertEnum = WEBHOOK):
        self.alert_type = alert_type
        self.result = result
        self.calls: list[tuple[str, dict]] = []
        self.release = threading.Event()
        self.release.set()  # not blocking unless a test clears it
        self._lock = threading.Lock()

    def send(self, address: str, payload: dict) -> SendResult:
        with self._lock:
            self.calls.append((address, payload))
        self.release.wait(timeout=5)
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


async def make_deliveries(db: SQLDB, *user_ids: str, alert_type: alertEnum = WEBHOOK) -> None:
    """Store one alert for these recipients and dispatch it into deliveries."""
    with db.session() as session:
        await db.add_new_inbox_event(
            session,
            InboxSchema(
                source_id=1, event_type=alert_type.value, payload={"id": list(user_ids), "body": "Down"}
            ),
        )
        session.commit()
    # No directory: these alerts list their own recipients.
    assert await dispatch_batch(db, SETTINGS, directory=None) == 1  # type: ignore[arg-type]


async def run_pool(db: SQLDB, senders: dict, settings: Settings = SETTINGS) -> int:
    """Claim once, wait for the workers to finish, return how many were started."""
    pool = SenderPool(db, senders, settings)
    try:
        return await pool.claim_and_submit()
    finally:
        pool.shutdown(wait=True)


async def deliveries(db: SQLDB):
    with db.session() as session:
        return await db.get_deliveries(session)


### The pool: claim -> send -> record


class TestSenderPool:
    @pytest.mark.asyncio
    async def test_sent(self, db: SQLDB):
        await make_deliveries(db, "https://a.example/hook", "https://b.example/hook")
        sender = FakeSender(SendResult(SendStatus.SENT))
        assert await run_pool(db, {WEBHOOK: sender}) == 2
        assert sorted(addr for addr, _ in sender.calls) == [
            "https://a.example/hook", "https://b.example/hook"
        ]
        assert sender.calls[0][1]["body"] == "Down"  # the inbox payload reaches the driver
        assert [(d.status, d.attempts) for d in await deliveries(db)] == [
            (statusEnum.SENT, 1), (statusEnum.SENT, 1)
        ]

    @pytest.mark.asyncio
    async def test_retry_is_scheduled_later(self, db: SQLDB):
        await make_deliveries(db, "u")
        before = datetime.now(UTC)
        await run_pool(db, {WEBHOOK: FakeSender(SendResult(SendStatus.RETRY, "HTTP 503"))})
        [d] = await deliveries(db)
        assert d.status is statusEnum.RETRY
        assert d.next_attempt_ts >= before + timedelta(seconds=5)  # base 10s, jitter >= half
        # Not due yet, so the next claim takes nothing.
        assert await run_pool(db, {WEBHOOK: FakeSender(SendResult(SendStatus.SENT))}) == 0

    @pytest.mark.asyncio
    async def test_retries_run_out(self, db: SQLDB):
        await make_deliveries(db, "u")
        sender = FakeSender(SendResult(SendStatus.RETRY))
        for _ in range(SETTINGS.sender_max_attempts):
            # Make it due now instead of waiting out the backoff.
            with db.session() as session:
                session.execute(sqlBase.metadata.tables["Delivery"].update().values(
                    next_attempt_ts=datetime.now(UTC) - timedelta(seconds=1)))
                session.commit()
            assert await run_pool(db, {WEBHOOK: sender}) == 1
        [d] = await deliveries(db)
        assert d.status is statusEnum.FAILURE_PERMANENT
        assert d.attempts == SETTINGS.sender_max_attempts

    @pytest.mark.asyncio
    async def test_permanent_failure(self, db: SQLDB):
        await make_deliveries(db, "u")
        await run_pool(db, {WEBHOOK: FakeSender(SendResult(SendStatus.PERMANENT, "HTTP 404"))})
        [d] = await deliveries(db)
        assert d.status is statusEnum.FAILURE_PERMANENT and d.attempts == 1

    @pytest.mark.asyncio
    async def test_sender_exception_is_a_retry(self, db: SQLDB):
        await make_deliveries(db, "u")
        await run_pool(db, {WEBHOOK: FakeSender(RuntimeError("driver bug"))})
        [d] = await deliveries(db)
        assert d.status is statusEnum.RETRY

    @pytest.mark.asyncio
    async def test_no_sender_for_channel_fails(self, db: SQLDB):
        await make_deliveries(db, "u")
        await run_pool(db, {})
        [d] = await deliveries(db)
        assert d.status is statusEnum.FAILURE_PERMANENT

    @pytest.mark.asyncio
    async def test_claims_only_free_workers(self, db: SQLDB):
        await make_deliveries(db, "a", "b", "c")
        sender = FakeSender(SendResult(SendStatus.SENT))
        sender.release.clear()  # workers block in send()
        pool = SenderPool(db, {WEBHOOK: sender}, SETTINGS)  # 2 workers
        try:
            assert await pool.claim_and_submit() == 2
            assert await pool.claim_and_submit() == 0  # both busy: nothing claimed
            statuses = sorted(d.status for d in await deliveries(db))
            assert statuses == [statusEnum.PENDING, statusEnum.SENDING, statusEnum.SENDING]
        finally:
            sender.release.set()
            pool.shutdown(wait=True)
        assert pool.in_flight == 0
        assert await run_pool(db, {WEBHOOK: sender}) == 1  # the third one
        assert all(d.status is statusEnum.SENT for d in await deliveries(db))

    def test_build_senders_covers_every_channel(self):
        senders = build_senders(SETTINGS)
        assert set(senders) == set(alertEnum)
        assert all(alert_type is s.alert_type for alert_type, s in senders.items())

    @pytest.mark.parametrize("sender", [TwilioSender(), GraphMailSender()])
    def test_stubs_are_not_implemented(self, sender):
        with pytest.raises(NotImplementedError):
            sender.send("x", {"body": "hi"})


### Retry rules


class TestOutcome:
    def test_sent_and_permanent(self):
        assert outcome(SendResult(SendStatus.SENT), 1, SETTINGS) == (statusEnum.SENT, None)
        assert outcome(SendResult(SendStatus.PERMANENT), 1, SETTINGS) == (
            statusEnum.FAILURE_PERMANENT, None
        )

    def test_retry_until_max_attempts(self):
        status, ts = outcome(SendResult(SendStatus.RETRY), 2, SETTINGS)
        assert status is statusEnum.RETRY and ts is not None and ts > datetime.now(UTC)
        assert outcome(SendResult(SendStatus.RETRY), 3, SETTINGS) == (
            statusEnum.FAILURE_PERMANENT, None
        )

    @pytest.mark.parametrize("attempts, low, high", [(1, 5, 10), (2, 10, 20), (3, 20, 40), (9, 30, 60)])
    def test_backoff_doubles_with_cap(self, attempts: int, low: float, high: float):
        for _ in range(50):
            assert low <= retry_delay(attempts, SETTINGS) <= high

    def test_retry_after_is_a_minimum(self):
        assert retry_delay(1, SETTINGS, retry_after_s=120) == 120
        assert 5 <= retry_delay(1, SETTINGS, retry_after_s=1) <= 10


### Webhook driver


class _Handler(BaseHTTPRequestHandler):
    # Set per test through the server: (status, headers, delay_s)
    def do_POST(self):
        status, headers, delay = self.server.reply  # type: ignore[attr-defined]
        length = int(self.headers.get("Content-Length", 0))
        self.server.requests.append(  # type: ignore[attr-defined]
            (self.path, self.headers.get("Content-Type"), json.loads(self.rfile.read(length)))
        )
        time.sleep(delay)
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):  # keep test output quiet
        pass


@pytest.fixture
def server() -> Iterator[ThreadingHTTPServer]:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    srv.reply = (204, {}, 0)  # type: ignore[attr-defined]
    srv.requests = []  # type: ignore[attr-defined]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield srv
    srv.shutdown()
    srv.server_close()


def url(srv: ThreadingHTTPServer, path: str = "/hook") -> str:
    return f"http://127.0.0.1:{srv.server_address[1]}{path}"


def fake_network(monkeypatch, addresses: list[str]) -> list[tuple[str, int]]:
    """Every name resolves to these addresses, and connections are refused.
    Returns the list that connection attempts are recorded in."""
    connected: list[tuple[str, int]] = []

    def getaddrinfo(host, port, *args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port)) for a in addresses]

    def create_connection(address, *args, **kwargs):
        connected.append(address)
        raise ConnectionRefusedError

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    monkeypatch.setattr(socket, "create_connection", create_connection)
    return connected


@pytest.mark.parametrize(
    "address, public",
    [
        ("8.8.8.8", True),
        ("2606:4700::1", True),
        ("64:ff9b::808:808", True),  # NAT64 for 8.8.8.8
        ("0.0.0.0", False),
        ("10.1.2.3", False),
        ("100.64.0.1", False),  # carrier NAT
        ("127.0.0.1", False),
        ("169.254.169.254", False),
        ("172.17.0.1", False),
        ("192.168.0.74", False),
        ("224.0.0.1", False),
        ("255.255.255.255", False),
        ("::", False),
        ("::1", False),
        ("fe80::1%3", False),
        ("fd00::1", False),
        ("fec0::1", False),
        ("ff02::1", False),
        ("::ffff:10.0.0.1", False),
        ("64:ff9b::a00:1", False),  # NAT64 for 10.0.0.1
        ("2002:a00:1::", False),  # 6to4 for 10.0.0.1
    ],
)
def test_is_public(address: str, public: bool):
    assert is_public(address) is public


class TestWebhookSender:
    sender = WebhookSender(timeout_s=0.5, allow_local=True)

    def test_sent(self, server):
        result = self.sender.send(url(server), {"body": "System down", "id": ["x"]})
        assert result.status is SendStatus.SENT
        [(path, content_type, body)] = server.requests
        assert path == "/hook"
        assert content_type == "application/json"
        assert body == {"text": "System down"}

    @pytest.mark.parametrize(
        "status, headers, expected, retry_after",
        [
            (429, {"Retry-After": "7"}, SendStatus.RETRY, 7.0),
            (503, {}, SendStatus.RETRY, None),
            (408, {}, SendStatus.RETRY, None),
            (404, {}, SendStatus.PERMANENT, None),
            (400, {}, SendStatus.PERMANENT, None),
            (302, {"Location": "http://127.0.0.1:1/elsewhere"}, SendStatus.PERMANENT, None),
        ],
    )
    def test_status_codes(self, server, status, headers, expected, retry_after):
        server.reply = (status, headers, 0)
        result = self.sender.send(url(server), {"body": "hi"})
        assert result.status is expected
        assert result.retry_after_s == retry_after
        assert len(server.requests) == 1  # a redirect is not followed

    def test_timeout_is_a_retry(self, server):
        server.reply = (204, {}, 1.5)  # longer than the 0.5s timeout
        assert self.sender.send(url(server), {"body": "hi"}).status is SendStatus.RETRY

    def test_connection_refused_is_a_retry(self):
        assert self.sender.send("http://127.0.0.1:1/hook", {"body": "hi"}).status is SendStatus.RETRY

    @pytest.mark.parametrize(
        "address", ["http://hooks.example/x", "ftp://hooks.example/x", "not a url", "https:///nohost"]
    )
    def test_only_https_by_default(self, address):
        result = WebhookSender().send(address, {"body": "hi"})
        assert result.status is SendStatus.PERMANENT

    @pytest.mark.parametrize(
        "addresses",
        [
            ["127.0.0.1"],
            ["172.18.0.5"],  # a docker network
            ["169.254.169.254"],  # cloud metadata
            ["8.8.8.8", "10.0.0.1"],  # one internal address is enough
            ["::1"],
        ],
    )
    def test_name_resolving_to_internal_is_refused(self, monkeypatch, addresses):
        connected = fake_network(monkeypatch, addresses)
        result = WebhookSender().send("https://hooks.example.com/x", {"body": "hi"})
        assert result.status is SendStatus.PERMANENT and "internal" in result.detail
        assert connected == []

    def test_connects_to_the_address_that_was_checked(self, monkeypatch):
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")  # must be ignored
        connected = fake_network(monkeypatch, ["2606:4700::1", "8.8.8.8"])
        result = WebhookSender().send("https://hooks.example.com:8443/x", {"body": "hi"})
        assert result.status is SendStatus.RETRY  # the fake network refuses connections
        assert connected == [("2606:4700::1", 8443), ("8.8.8.8", 8443)]

    def test_real_local_server_is_refused(self, server):
        port = server.server_address[1]
        result = WebhookSender().send(f"https://localhost:{port}/hook", {"body": "hi"})
        assert result.status is SendStatus.PERMANENT
        assert server.requests == []

    @pytest.mark.parametrize("payload", [{}, {"body": ""}, {"body": 5}])
    def test_payload_needs_body_text(self, server, payload):
        assert self.sender.send(url(server), payload).status is SendStatus.PERMANENT
        assert server.requests == []

    def test_format_by_host(self):
        assert format_body("discord.com", "x" * 3000) == {"content": "x" * 2000}
        assert format_body("ptb.discord.com", "hi") == {"content": "hi"}
        assert format_body("hooks.slack.com", "hi") == {"text": "hi"}
        teams = format_body("prod-01.westus.logic.azure.com", "hi")
        card = teams["attachments"][0]["content"]
        assert card["type"] == "AdaptiveCard" and card["body"][0]["text"] == "hi"
        assert "attachments" in format_body("x.environment.api.powerplatform.com", "hi")
        assert format_body("notdiscord.com", "hi") == {"text": "hi"}  # no suffix tricks

    def test_retry_after_date_form_is_ignored(self):
        result = classify_status(429, "Wed, 21 Oct 2026 07:28:00 GMT")
        assert result.status is SendStatus.RETRY and result.retry_after_s is None
