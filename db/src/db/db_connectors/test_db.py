"""
test_db.py

Contract tests for the base_db interface.

TestBaseDB holds every test any backend must pass. A backend gets tested by
subclassing it and overriding the `db` fixture (see TestSQLiteDB). Adding a new
backend (Postgres, Mongo, ...) only needs a new subclass + fixture.

Interface under test (base_db):
    get_user(id)                    -> UserSchema | None
    set_user(user)                  -> bool
    get_system(id)                  -> SystemSchema | None
    set_system(sys)                 -> bool
    set_works_on(user_id, sys_id)   -> bool   (False if either side missing)
    get_user_systems(user)          -> list[SystemSchema] | None (None if no user)
    get_system_engineers(sys)       -> list[UserSchema] | None   (None if no system)
"""

from collections.abc import Iterator
from datetime import datetime

import pytest

from db.db_connectors.base_db import base_db
from db.db_connectors.sqlite_db import SQLiteDB
from db.models import SystemSchema, UserSchema

### Sample data


def make_user(id: int = 1, name: str = "Test Engineer") -> UserSchema:
    return UserSchema(
        id=id, name=name, signup_ts=datetime(2026, 1, 1, 12, 0), company="TestCo"
    )


def make_system(sys_id: str = "sys-001", name: str = "Test System") -> SystemSchema:
    return SystemSchema(
        id=sys_id,
        readable_name=name,
        created_ts=datetime(2026, 1, 2, 12, 0),
        company="TestCo",
        location="Lab 1",
    )


### Unimplemented base class


class TestBaseDBUnimplemented:
    """The bare base_db must refuse every call."""

    @pytest.fixture
    def db(self) -> base_db:
        return base_db()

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
        ],
    )
    async def test_raises_not_implemented(self, db: base_db, method: str, args: tuple):
        with pytest.raises(NotImplementedError):
            await getattr(db, method)(*args)


### Contract tests


class TestBaseDB:
    """Behaviour every base_db backend must provide. Subclasses supply `db`."""

    # Don't collect this class directly; it has no backend.
    __test__ = False

    @pytest.fixture
    def db(self) -> base_db:
        raise NotImplementedError("Backend test classes must override the db fixture")

    # --- Users ---

    @pytest.mark.asyncio
    async def test_set_and_get_user(self, db: base_db):
        user = make_user()
        assert await db.set_user(user) is True
        assert await db.get_user(user.id) == user

    @pytest.mark.asyncio
    async def test_get_missing_user(self, db: base_db):
        assert await db.get_user(999) is None

    @pytest.mark.asyncio
    async def test_user_nullable_fields(self, db: base_db):
        user = UserSchema(id=2, name="No Company", signup_ts=datetime.now(), company=None)
        await db.set_user(user)
        got = await db.get_user(2)
        assert got is not None
        assert got.company is None

    # --- Systems ---

    @pytest.mark.asyncio
    async def test_set_and_get_system(self, db: base_db):
        system = make_system()
        assert await db.set_system(system) is True
        assert await db.get_system(system.id) == system

    @pytest.mark.asyncio
    async def test_get_missing_system(self, db: base_db):
        assert await db.get_system("does-not-exist") is None

    @pytest.mark.asyncio
    async def test_system_nullable_fields(self, db: base_db):
        system = SystemSchema(
            id="sys-bare",
            readable_name="Bare",
            created_ts=datetime.now(),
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
    async def test_works_on_links_both_directions(self, db: base_db):
        user, system = make_user(), make_system()
        await db.set_user(user)
        await db.set_system(system)

        assert await db.set_works_on(user.id, system.id) is True
        assert await db.get_user_systems(user) == [system]
        assert await db.get_system_engineers(system) == [user]

    @pytest.mark.asyncio
    async def test_works_on_many_to_many(self, db: base_db):
        alice, bob = make_user(1, "Alice"), make_user(2, "Bob")
        sys_a, sys_b = make_system("sys-a", "A"), make_system("sys-b", "B")
        for u in (alice, bob):
            await db.set_user(u)
        for s in (sys_a, sys_b):
            await db.set_system(s)

        # Alice works on both; Bob works on sys-a only.
        await db.set_works_on(alice.id, sys_a.id)
        await db.set_works_on(alice.id, sys_b.id)
        await db.set_works_on(bob.id, sys_a.id)

        alice_systems = await db.get_user_systems(alice)
        bob_systems = await db.get_user_systems(bob)
        a_engineers = await db.get_system_engineers(sys_a)
        b_engineers = await db.get_system_engineers(sys_b)
        assert alice_systems is not None and bob_systems is not None
        assert a_engineers is not None and b_engineers is not None

        assert sorted(s.id for s in alice_systems) == ["sys-a", "sys-b"]
        assert [s.id for s in bob_systems] == ["sys-a"]
        assert sorted(u.id for u in a_engineers) == [1, 2]
        assert [u.id for u in b_engineers] == [1]

    @pytest.mark.asyncio
    async def test_works_on_empty_lists(self, db: base_db):
        user, system = make_user(), make_system()
        await db.set_user(user)
        await db.set_system(system)

        assert await db.get_user_systems(user) == []
        assert await db.get_system_engineers(system) == []

    @pytest.mark.asyncio
    async def test_works_on_missing_user(self, db: base_db):
        await db.set_system(make_system())
        assert await db.set_works_on(999, "sys-001") is False

    @pytest.mark.asyncio
    async def test_works_on_missing_system(self, db: base_db):
        await db.set_user(make_user())
        assert await db.set_works_on(1, "does-not-exist") is False

    @pytest.mark.asyncio
    async def test_get_user_systems_missing_user(self, db: base_db):
        assert await db.get_user_systems(make_user(999)) is None

    @pytest.mark.asyncio
    async def test_get_system_engineers_missing_system(self, db: base_db):
        assert await db.get_system_engineers(make_system("does-not-exist")) is None


### Backends


class TestSQLiteDB(TestBaseDB):
    __test__ = True

    @pytest.fixture
    def db(self, tmp_path) -> Iterator[base_db]:
        # Fresh file DB per test; never touches /code/data/app.db.
        database = SQLiteDB(f"sqlite:///{tmp_path / 'test.db'}")
        yield database
        database.engine.dispose()
