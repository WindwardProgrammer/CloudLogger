"""
test_db.py

Contract tests for the base_db interface.

TestBaseDB holds every test any backend must pass. A backend gets tested by
subclassing it and overriding the `db` fixture (see TestSQLiteDB). Adding a new
backend (Postgres, Mongo, ...) only needs a new subclass + fixture.

Interface under test (base_db):
    get_system(id)                  -> SystemSchema | None
    set_system(sys)                 -> bool

    Outbox methods take a session from db.session() and never commit:
    add_new_outbox_event(session, event)            -> bool
    get_outbox_events(session, pending, limit)      -> list[EventSchema]
    update_outbox_event(session, event)             -> bool
"""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from mqtt_connector.common import Settings, setup_db
from mqtt_connector.db_connectors.base_db import BaseDB
from mqtt_connector.db_connectors.sql_db import SQLDB, sqlBase
from mqtt_connector.kafka_relay import relay_batch
from mqtt_connector.models import EventSchema, SystemDataSchema, SystemSchema

### Sample data


def make_system(sys_id: str = "sys-001", name: str = "Test System") -> SystemSchema:
    return SystemSchema(
        id=sys_id,
        readable_name=name,
        created_ts=datetime(2026, 1, 2, 12, 0),
        company="TestCo",
        location="Lab 1",
    )


def make_event(id: int = 1, key: str | None = None) -> EventSchema:
    """A data event. The DB assigns outbox ids in insert order, so storing make_event(1),
    make_event(2), ... into an empty outbox gives them ids 1, 2, ..."""
    return EventSchema(
        id=id,
        created_ts=datetime(2026, 1, 3, 12, 0),
        published_ts=None,
        event_type="systems.data",
        key=key or f"sys-{id:03d}",
        payload=SystemDataSchema(data={"sensor_1": 100.0, "sensor_switch": 0}),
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
            ("get_system", ("sys-001",)),
            ("set_system", (make_system(),)),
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
    async def test_outbox_stores_key_and_payload(self, db: BaseDB):
        event = make_event(key="123")
        with db.session() as session:
            await db.add_new_outbox_event(session, event)
            session.commit()
        with db.session() as session:
            [stored] = await db.get_outbox_events(session)
        assert stored.key == "123"
        assert stored.payload is not None and event.payload is not None
        assert stored.payload.dedup_id == event.payload.dedup_id  # UUID survives the JSON column
        assert stored.payload.data == {"sensor_1": 100.0, "sensor_switch": 0}

    @pytest.mark.asyncio
    async def test_outbox_ignores_supplied_id(self, db: BaseDB):
        with db.session() as session:
            await db.add_new_outbox_event(session, make_event(id=500))
            session.commit()
        with db.session() as session:
            [stored] = await db.get_outbox_events(session)
        assert stored.id == 1  # assigned by the DB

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

        producer = FakeProducer(fail_keys={"sys-002"})
        assert await relay_batch(db, producer, 100, 1.0) == 2  # type: ignore[arg-type]
        # Kafka key is the system id, not the outbox id.
        assert [m["key"] for m in producer.sent] == ["sys-001", "sys-002", "sys-003"]
        assert all(m["topic"] == "systems.data" for m in producer.sent)

        with db.session() as session:
            pending = await db.get_outbox_events(session, pending=True)
        assert [e.id for e in pending] == [2]  # failed one is retried next poll

        # Next poll: kafka recovers, the leftover goes out.
        producer.fail_keys.clear()
        assert await relay_batch(db, producer, 100, 1.0) == 1  # type: ignore[arg-type]
        with db.session() as session:
            assert await db.get_outbox_events(session, pending=True) == []

    @pytest.mark.asyncio
    async def test_relay_message_value_is_the_payload(self, db: BaseDB):
        event = make_event(1)
        with db.session() as session:
            await db.add_new_outbox_event(session, event)
            session.commit()
        producer = FakeProducer()
        await relay_batch(db, producer, 100, 1.0)  # type: ignore[arg-type]
        assert event.payload is not None
        assert json.loads(producer.sent[0]["value"]) == {
            "dedup_id": str(event.payload.dedup_id),
            "data": {"sensor_1": 100.0, "sensor_switch": 0},
            "received_ts": "2026-01-03T12:00:00Z",  # the event's created_ts, not relay time
        }

    @pytest.mark.asyncio
    async def test_relay_retry_sends_the_same_value(self, db: BaseDB):
        with db.session() as session:
            await db.add_new_outbox_event(session, make_event(1))
            session.commit()
        producer = FakeProducer(fail_keys={"sys-001"})
        await relay_batch(db, producer, 100, 1.0)  # type: ignore[arg-type]
        producer.fail_keys.clear()
        await relay_batch(db, producer, 100, 1.0)  # type: ignore[arg-type]
        first, second = producer.sent
        assert first["value"] == second["value"]  # including received_ts

    @pytest.mark.asyncio
    async def test_relay_event_without_payload(self, db: BaseDB):
        event = make_event(1)
        event.payload = None
        with db.session() as session:
            await db.add_new_outbox_event(session, event)
            session.commit()
        producer = FakeProducer()
        await relay_batch(db, producer, 100, 1.0)  # type: ignore[arg-type]
        assert producer.sent[0]["value"] == "null"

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
        assert make_system().created_ts == datetime(2026, 1, 2, 12, 0, tzinfo=UTC)

    def test_aware_is_converted_to_utc(self):
        system = SystemSchema(
            id="x",
            created_ts=datetime(2026, 1, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5))),
            company=None,
            location=None,
        )
        assert system.created_ts is not None
        assert system.created_ts.tzinfo == UTC
        assert system.created_ts.hour == 12

    def test_event_created_ts_defaults_to_now(self):
        before = datetime.now(UTC)
        event = EventSchema(id=None, event_type="systems.data", key="1", payload=None)
        assert before <= event.created_ts <= datetime.now(UTC)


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
