"""
test_db.py

Contract tests for the base_db interface.

TestBaseDB holds every test any backend must pass. A backend gets tested by
subclassing it and overriding the `db` fixture (see TestSQLiteDB). Adding a new
backend (Postgres, Mongo, ...) only needs a new subclass + fixture.

Interface under test (base_db):
    get_user(id)                    -> UserSchema | None
    set_user(user)                  -> UserSchema (with DB-assigned id)
    get_system(id)                  -> SystemSchema | None
    set_system(sys)                 -> bool
    set_works_on(user_id, sys_id)   -> bool   (False if either side missing)
    get_user_systems(user)          -> list[SystemSchema] | None (None if no user)
    get_system_engineers(sys)       -> list[UserSchema] | None   (None if no system)

    Outbox methods take a session from db.session() and never commit:
    add_new_outbox_event(session, event)            -> bool
    get_outbox_events(session, pending, limit)      -> list[EventSchema]
    update_outbox_event(session, event)             -> bool
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone

import pytest

from db.db_connectors.base_db import BaseDB
from db.db_connectors.sql_db import SQLDB, sqlBase
from pydantic import ValidationError

from db.common import Settings, setup_db
from db.kafka_relay import relay_batch
from db.models import EventSchema, SystemSchema, UserSchema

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
            ("get_system", ("sys-001",)),
            ("set_system", (make_system(),)),
            ("set_works_on", (1, "sys-001")),
            ("get_user_systems", (make_user(),)),
            ("get_system_engineers", (make_system(),)),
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

    def produce(self, topic: str, key: str, value: str, on_delivery) -> None:
        self.sent.append({"topic": topic, "key": key, "value": value})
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
