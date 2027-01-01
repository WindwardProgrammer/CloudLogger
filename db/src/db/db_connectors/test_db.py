"""
test_db.py

Contract tests for the base_db interface.

TestBaseDB holds every test any backend must pass. A backend gets tested by
subclassing it and overriding the `db` fixture (see TestSQLiteDB). Adding a new
backend (Postgres, Mongo, ...) only needs a new subclass + fixture.

Interface under test (base_db):
    get_user(id)                    -> UserSchema | None
    set_user(user)                  -> UserSchema (with DB-assigned id)
    set_alert(alert)                -> bool   (False if no user)
    get_system(id)                  -> SystemSchema | None
    set_system(sys)                 -> bool
    set_works_on(user_id, sys_id)   -> bool   (False if either side missing)
    get_user_systems(user)          -> list[SystemSchema] | None (None if no user)
    get_system_engineers(sys)       -> list[UserSchema] | None   (None if no system)
    get_system_recipients(sys_id)   -> list[AlertTypeSchema] | None (None if no system)

    Outbox methods take a session from db.session() and never commit:
    add_new_outbox_event(session, event)            -> bool
    get_outbox_events(session, pending, limit)      -> list[EventSchema]
    update_outbox_event(session, event)             -> bool
"""

import importlib
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone

import pytest
from db.common import Settings, setup_db
from db.db_connectors.base_db import BaseDB
from db.db_connectors.sql_db import SQLDB, sqlBase
from db.kafka_relay import relay_batch
from db.models import (
    AlertRegistrationSchema,
    AlertType,
    AlertTypeSchema,
    EventSchema,
    SystemSchema,
    UserSchema,
)
from fastapi.testclient import TestClient
from pydantic import ValidationError

### Sample data


def make_user(name: str = "Test Engineer", id: int | None = None) -> UserSchema:
    """An unsaved user. Pass id only to reference a user that was never stored."""
    return UserSchema(
        id=id, name=name, signup_ts=datetime(2026, 1, 1, 12, 0), company="TestCo"
    )


async def store_user(db: BaseDB, name: str = "Test Engineer") -> tuple[UserSchema, int]:
    """Save a user; return it and its DB-assigned id."""
    user = await db.set_user(make_user(name))
    assert user.id is not None
    return user, user.id


def make_system(sys_id: str = "sys-001", name: str = "Test System") -> SystemSchema:
    return SystemSchema(
        id=sys_id,
        readable_name=name,
        created_ts=datetime(2026, 1, 2, 12, 0),
        company="TestCo",
        location="Lab 1",
    )


def make_alert(
    user_id: int = 1, type: AlertType = AlertType.EMAIL, path: str = "a@example.com"
) -> AlertTypeSchema:
    return AlertTypeSchema(user_id=user_id, type=type, path=path)


def make_event(id: int = 1, event_type: str = "alerts") -> EventSchema:
    return EventSchema(
        id=id,
        created_ts=datetime(2026, 1, 3, 12, 0),
        published_ts=None,
        event_type=event_type,
        payload={"system_id": "sys-001", "severity": "high"},
    )


### Unimplemented base class


class TestBaseDBUnimplemented:
    """The bare base_db must refuse every call."""

    @pytest.fixture
    def db(self) -> BaseDB:
        return BaseDB()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method, args",
        [
            ("get_user", (1,)),
            ("set_user", (make_user(),)),
            ("set_alert", (make_alert(),)),
            ("get_system", ("sys-001",)),
            ("set_system", (make_system(),)),
            ("set_works_on", (1, "sys-001")),
            ("get_user_systems", (make_user(),)),
            ("get_system_engineers", (make_system(),)),
            ("get_system_recipients", ("sys-001",)),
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

    # --- Users ---

    @pytest.mark.asyncio
    async def test_set_and_get_user(self, db: BaseDB):
        created = await db.set_user(make_user())
        assert created.id is not None
        assert created == make_user(id=created.id)
        assert await db.get_user(created.id) == created

    @pytest.mark.asyncio
    async def test_user_ids_autoincrement(self, db: BaseDB):
        first = await db.set_user(make_user("First"))
        second = await db.set_user(make_user("Second"))
        assert first.id is not None and second.id is not None
        assert second.id > first.id

    @pytest.mark.asyncio
    async def test_set_user_ignores_supplied_id(self, db: BaseDB):
        created = await db.set_user(make_user(id=12345))
        assert created.id != 12345
        assert await db.get_user(12345) is None

    @pytest.mark.asyncio
    async def test_get_missing_user(self, db: BaseDB):
        assert await db.get_user(999) is None

    @pytest.mark.asyncio
    async def test_user_nullable_fields(self, db: BaseDB):
        user = UserSchema(name="No Company", signup_ts=datetime.now(UTC), company=None)
        created = await db.set_user(user)
        assert created.id is not None
        got = await db.get_user(created.id)
        assert got is not None
        assert got.company is None

    @pytest.mark.asyncio
    async def test_timestamps_round_trip_as_utc(self, db: BaseDB):
        # 14:00 at UTC+02:00 is 12:00 UTC; it must come back as that instant, in UTC.
        plus_two = timezone(timedelta(hours=2))
        user = UserSchema(
            name="TZ", signup_ts=datetime(2026, 6, 1, 14, 0, tzinfo=plus_two), company=None
        )
        created = await db.set_user(user)
        assert created.id is not None
        got = await db.get_user(created.id)
        assert got is not None and got.signup_ts is not None
        assert got.signup_ts == datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
        assert got.signup_ts.utcoffset() == timedelta(0)

    # --- Alerts ---

    @pytest.mark.asyncio
    async def test_alerts_stored_on_user(self, db: BaseDB):
        _, user_id = await store_user(db)
        _, other_id = await store_user(db, "Other")
        alerts = [
            make_alert(user_id, AlertType.EMAIL, "a@example.com"),
            make_alert(user_id, AlertType.EMAIL, "b@example.com"),  # two of one type
            make_alert(user_id, AlertType.WEBHOOK, "https://hooks.example.com/x"),
            make_alert(user_id, AlertType.SMS, "+15551234567"),
        ]
        for alert in alerts:
            assert await db.set_alert(alert) is True

        got = await db.get_user(user_id)
        other = await db.get_user(other_id)
        assert got is not None and other is not None
        assert sorted(got.registered_alerts, key=lambda a: (a.type.value, a.path)) == alerts
        assert other.registered_alerts == []

    @pytest.mark.asyncio
    async def test_alert_registered_twice_is_stored_once(self, db: BaseDB):
        _, user_id = await store_user(db)
        for _ in range(2):
            assert await db.set_alert(make_alert(user_id)) is True
        got = await db.get_user(user_id)
        assert got is not None
        assert got.registered_alerts == [make_alert(user_id)]

    @pytest.mark.asyncio
    async def test_alert_missing_user(self, db: BaseDB):
        assert await db.set_alert(make_alert(999)) is False

    # --- Systems ---

    @pytest.mark.asyncio
    async def test_set_and_get_system(self, db: BaseDB):
        system = make_system()
        assert await db.set_system(system) is True
        assert await db.get_system(system.id) == system

    @pytest.mark.asyncio
    async def test_get_missing_system(self, db: BaseDB):
        assert await db.get_system("does-not-exist") is None

    @pytest.mark.asyncio
    async def test_system_nullable_fields(self, db: BaseDB):
        system = SystemSchema(
            id="sys-bare",
            readable_name="Bare",
            created_ts=datetime.now(UTC),
            company=None,
            location=None,
        )
        await db.set_system(system)
        got = await db.get_system("sys-bare")
        assert got is not None
        assert got.company is None
        assert got.location is None

    # --- WorksOn ---

    @pytest.mark.asyncio
    async def test_works_on_links_both_directions(self, db: BaseDB):
        (user, user_id), system = await store_user(db), make_system()
        await db.set_system(system)

        assert await db.set_works_on(user_id, system.id) is True
        assert await db.get_user_systems(user) == [system]
        assert await db.get_system_engineers(system) == [user]

    @pytest.mark.asyncio
    async def test_works_on_many_to_many(self, db: BaseDB):
        alice, alice_id = await store_user(db, "Alice")
        bob, bob_id = await store_user(db, "Bob")
        sys_a, sys_b = make_system("sys-a", "A"), make_system("sys-b", "B")
        for s in (sys_a, sys_b):
            await db.set_system(s)

        # Alice works on both; Bob works on sys-a only.
        await db.set_works_on(alice_id, sys_a.id)
        await db.set_works_on(alice_id, sys_b.id)
        await db.set_works_on(bob_id, sys_a.id)

        alice_systems = await db.get_user_systems(alice)
        bob_systems = await db.get_user_systems(bob)
        a_engineers = await db.get_system_engineers(sys_a)
        b_engineers = await db.get_system_engineers(sys_b)
        assert alice_systems is not None and bob_systems is not None
        assert a_engineers is not None and b_engineers is not None

        assert sorted(s.id for s in alice_systems) == ["sys-a", "sys-b"]
        assert [s.id for s in bob_systems] == ["sys-a"]
        assert sorted(u.name for u in a_engineers) == ["Alice", "Bob"]
        assert [u.name for u in b_engineers] == ["Alice"]

    @pytest.mark.asyncio
    async def test_works_on_empty_lists(self, db: BaseDB):
        (user, _), system = await store_user(db), make_system()
        await db.set_system(system)

        assert await db.get_user_systems(user) == []
        assert await db.get_system_engineers(system) == []

    @pytest.mark.asyncio
    async def test_works_on_missing_user(self, db: BaseDB):
        await db.set_system(make_system())
        assert await db.set_works_on(999, "sys-001") is False

    @pytest.mark.asyncio
    async def test_works_on_missing_system(self, db: BaseDB):
        _, user_id = await store_user(db)
        assert await db.set_works_on(user_id, "does-not-exist") is False

    @pytest.mark.asyncio
    async def test_get_user_systems_missing_user(self, db: BaseDB):
        assert await db.get_user_systems(make_user(id=999)) is None

    @pytest.mark.asyncio
    async def test_get_system_engineers_missing_system(self, db: BaseDB):
        assert await db.get_system_engineers(make_system("does-not-exist")) is None

    @pytest.mark.asyncio
    async def test_works_on_again_updates_notifications(self, db: BaseDB):
        _, user_id = await store_user(db)
        await db.set_system(make_system())
        await db.set_alert(make_alert(user_id))
        for enabled, expected in [(True, [make_alert(user_id)]), (False, []), (True, [make_alert(user_id)])]:
            assert await db.set_works_on(user_id, "sys-001", enabled) is True
            assert await db.get_system_recipients("sys-001") == expected

    # --- Recipients ---

    @pytest.mark.asyncio
    async def test_recipients_are_enabled_users_on_the_system(self, db: BaseDB):
        for sys_id in ("sys-a", "sys-b"):
            await db.set_system(make_system(sys_id))
        ids = {}
        for name in ("on-a", "also-a", "muted-a", "on-b", "no-alerts-a"):
            _, ids[name] = await store_user(db, name)
            if name != "no-alerts-a":
                await db.set_alert(make_alert(ids[name], path=f"{name}@example.com"))
        await db.set_alert(make_alert(ids["on-a"], AlertType.SMS, "+15551234567"))
        for name in ("on-a", "also-a", "no-alerts-a"):
            await db.set_works_on(ids[name], "sys-a")
        await db.set_works_on(ids["muted-a"], "sys-a", notifications_enabled=False)
        await db.set_works_on(ids["on-b"], "sys-b")

        recipients = await db.get_system_recipients("sys-a")
        assert recipients is not None
        assert sorted((r.user_id, r.path) for r in recipients) == [
            (ids["on-a"], "+15551234567"),
            (ids["on-a"], "on-a@example.com"),
            (ids["also-a"], "also-a@example.com"),
        ]

    @pytest.mark.asyncio
    async def test_recipients_empty_or_missing_system(self, db: BaseDB):
        await db.set_system(make_system())
        assert await db.get_system_recipients("sys-001") == []
        assert await db.get_system_recipients("does-not-exist") is None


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
            # no commit: session closes and rolls back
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

    # --- Relay (fake kafka producer) ---

    @pytest.mark.asyncio
    async def test_relay_marks_only_delivered(self, db: BaseDB):
        with db.session() as session:
            for i in (1, 2, 3):
                await db.add_new_outbox_event(session, make_event(i))
            session.commit()

        producer = FakeProducer(fail_keys={"2"})
        assert await relay_batch(db, producer, 100, 1.0) == 2  # type: ignore[arg-type]
        assert [m["key"] for m in producer.sent] == ["1", "2", "3"]
        assert all(m["headers"] == {"source": "db"} for m in producer.sent)

        with db.session() as session:
            pending = await db.get_outbox_events(session, pending=True)
        assert [e.id for e in pending] == [2]  # failed one is retried next poll

        # Next poll: kafka recovers, the leftover goes out.
        producer.fail_keys.clear()
        assert await relay_batch(db, producer, 100, 1.0) == 1  # type: ignore[arg-type]
        with db.session() as session:
            assert await db.get_outbox_events(session, pending=True) == []

    @pytest.mark.asyncio
    async def test_relay_empty_outbox(self, db: BaseDB):
        producer = FakeProducer()
        assert await relay_batch(db, producer, 100, 1.0) == 0  # type: ignore[arg-type]
        assert producer.sent == []


class FakeProducer:
    """Stand-in for confluent_kafka.Producer: queues on produce, reports on flush."""

    def __init__(self, fail_keys: set[str] | None = None):
        self.fail_keys: set[str] = fail_keys or set()
        self.sent: list[dict] = []
        self._queued: list[tuple[str, object]] = []

    def produce(self, topic: str, key: str, value: str, headers: dict, on_delivery) -> None:
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})
        self._queued.append((key, on_delivery))

    def flush(self, timeout: float | None = None) -> int:
        for key, cb in self._queued:
            cb("simulated failure" if key in self.fail_keys else None, None)  # type: ignore[operator]
        self._queued.clear()
        return 0


### Schemas


class TestUTCDateTime:
    def test_naive_is_assumed_utc(self):
        user = make_user()
        assert user.signup_ts == datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    def test_aware_is_converted_to_utc(self):
        user = UserSchema(
            name="x",
            signup_ts=datetime(2026, 1, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5))),
            company=None,
        )
        assert user.signup_ts is not None
        assert user.signup_ts.tzinfo == UTC
        assert user.signup_ts.hour == 12


class TestAlertValidation:
    @pytest.mark.parametrize(
        "type, path, stored",
        [
            (AlertType.EMAIL, " Ann@EXAMPLE.com ", "Ann@example.com"),
            (AlertType.SMS, "+1 (555) 123-4567", "+15551234567"),
            (AlertType.SMS, "+44.20.7946.0958", "+442079460958"),
            (AlertType.WEBHOOK, "https://Hooks.Slack.com/a/B?c=D", "https://hooks.slack.com/a/B?c=D"),
            (AlertType.WEBHOOK, "https://8.8.8.8/x", "https://8.8.8.8/x"),
        ],
    )
    def test_valid(self, type: AlertType, path: str, stored: str):
        assert AlertRegistrationSchema(type=type, path=path).path == stored

    @pytest.mark.parametrize(
        "type, path",
        [
            (AlertType.EMAIL, ""),
            (AlertType.EMAIL, "not-an-email"),
            (AlertType.EMAIL, "a@example.com, b@example.com"),
            (AlertType.EMAIL, "+15551234567"),
            (AlertType.SMS, "5551234567"),  # no country code
            (AlertType.SMS, "+1555"),
            (AlertType.SMS, "+1555123456789012"),
            (AlertType.SMS, "+1555CALLNOW"),
            (AlertType.SMS, "a@example.com"),
            (AlertType.WEBHOOK, "hooks.example.com/x"),
            (AlertType.WEBHOOK, "http://hooks.example.com/x"),
            (AlertType.WEBHOOK, "ftp://hooks.example.com/x"),
            (AlertType.WEBHOOK, "https://user:pw@hooks.example.com/x"),  # pragma: allowlist secret
            (AlertType.WEBHOOK, "https://localhost/x"),
            (AlertType.WEBHOOK, "https://localhost./x"),
            (AlertType.WEBHOOK, "https://db_api/x"),
            (AlertType.WEBHOOK, "https://metadata.google.internal/x"),
            (AlertType.WEBHOOK, "https://127.0.0.1/x"),
            (AlertType.WEBHOOK, "https://2130706433/x"),  # 127.0.0.1 as an integer
            (AlertType.WEBHOOK, "https://192.168.0.74/x"),
            (AlertType.WEBHOOK, "https://169.254.169.254/x"),
            (AlertType.WEBHOOK, "https://[::1]/x"),
            (AlertType.WEBHOOK, "https://[::ffff:127.0.0.1]/x"),
        ],
    )
    def test_invalid(self, type: AlertType, path: str):
        with pytest.raises(ValidationError):
            AlertRegistrationSchema(type=type, path=path)


### Alert API


class TestAlertAPI:
    @pytest.fixture
    def client(self, tmp_path, monkeypatch) -> Iterator[TestClient]:
        # db.main connects at import; the engine is lazy, and is replaced before any use.
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        main = importlib.import_module("db.main")  # "from db import main" gets a function

        database = SQLDB(f"sqlite:///{tmp_path / 'api.db'}")
        sqlBase.metadata.create_all(database.engine)
        monkeypatch.setattr(main, "database", database)
        yield TestClient(main.app)
        database.engine.dispose()

    def test_register_and_read_back(self, client: TestClient):
        user = client.post("/users", params={"name": "Ann", "company": "TestCo"}).json()["user"]
        alert = {"type": AlertType.SMS.value, "path": "+1 555 123 4567"}
        response = client.post(f"/users/{user['id']}/alerts", json=alert)
        assert response.status_code == 200

        stored = {"type": AlertType.SMS.value, "path": "+15551234567", "user_id": user["id"]}
        assert response.json()["alert"] == stored
        assert client.get(f"/users/{user['id']}").json()["registered_alerts"] == [stored]

    def test_missing_user(self, client: TestClient):
        response = client.post("/users/999/alerts", json={"type": 1, "path": "a@example.com"})
        assert response.status_code == 404

    @pytest.mark.parametrize(
        "body", [{"type": 1, "path": "nope"}, {"type": 3, "path": "a@example.com"}, {"type": 1}]
    )
    def test_invalid_is_not_stored(self, client: TestClient, body: dict):
        user = client.post("/users", params={"name": "Ann", "company": "TestCo"}).json()["user"]
        assert client.post(f"/users/{user['id']}/alerts", json=body).status_code == 422
        assert client.get(f"/users/{user['id']}").json()["registered_alerts"] == []


    def test_link_and_get_recipients(self, client: TestClient):
        user = client.post("/users", params={"name": "Ann", "company": "TestCo"}).json()["user"]
        client.post(f"/users/{user['id']}/alerts", json={"type": 1, "path": "a@example.com"})
        client.post(
            "/systems/sys-1", params={"readable_name": "S", "company": "TestCo", "location": "Lab"}
        )
        link = f"/systems/sys-1/users/{user['id']}"
        assert client.get("/systems/sys-1/recipients").json() == []

        assert client.put(link).status_code == 200
        assert client.get("/systems/sys-1/recipients").json() == [
            {"type": 1, "path": "a@example.com", "user_id": user["id"]}
        ]
        assert client.put(link, params={"notifications_enabled": False}).status_code == 200
        assert client.get("/systems/sys-1/recipients").json() == []

    def test_link_and_recipients_missing(self, client: TestClient):
        assert client.put("/systems/nope/users/1").status_code == 404
        response = client.get("/systems/nope/recipients")
        # The notifier tells an unknown system from a wrong URL by this text.
        assert (response.status_code, response.json()) == (404, {"detail": "System not found"})


### Config / setup_db


class TestSettings:
    """common.Settings + setup_db. _env_file=None keeps a local .env out of it."""

    def test_reads_env(self, monkeypatch):
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("DATABASE_URL", "sqlite:///from-env.db")
        monkeypatch.setenv("RELAY_BATCH_SIZE", "7")
        settings = Settings(_env_file=None)  # type: ignore[call-arg]
        assert settings.db_backend == "sqlite"
        assert settings.database_url == "sqlite:///from-env.db"
        assert settings.relay_batch_size == 7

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
            database_url="postgresql+psycopg://user:pw@postgres:5432/app",
        )
        database = setup_db(settings)
        assert isinstance(database, SQLDB)
        assert database.engine.dialect.name == "postgresql"
        database.engine.dispose()


### Backends


class TestSQLiteDB(TestBaseDB):
    __test__ = True

    @pytest.fixture
    def db(self, tmp_path) -> Iterator[BaseDB]:
        # Fresh file DB per test; never touches /code/data/app.db.
        database = SQLDB(f"sqlite:///{tmp_path / 'test.db'}")
        # Alembic owns the schema in deployment; tests build it straight from the models.
        sqlBase.metadata.create_all(database.engine)
        yield database
        database.engine.dispose()
