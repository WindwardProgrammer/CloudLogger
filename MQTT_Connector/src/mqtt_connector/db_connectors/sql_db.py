"""
sql_db.py
Connector DB on SQLAlchemy (Postgres in deployment; SQLite for local tests).

Currently written with synchronous SQLAlchemy; A later rewrite will move to async.
The schema is owned by Alembic (`alembic upgrade head`); this module never creates
tables. Tests create them directly from sqlBase.metadata."""

from datetime import datetime

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from mqtt_connector.db_connectors.base_db import BaseDB
from mqtt_connector.models import EventSchema, SystemSchema


class sqlBase(DeclarativeBase):
    # All Mapped[datetime] columns are timezone-aware (timestamptz on Postgres).
    type_annotation_map = {datetime: sa.DateTime(timezone=True)}  # noqa: RUF012


class System(sqlBase):
    __tablename__ = "Systems"

    id: Mapped[str] = mapped_column(primary_key=True)
    readable_name: Mapped[str]
    created_ts: Mapped[datetime]
    company: Mapped[str | None]
    location: Mapped[str | None]


class Outbox(sqlBase):
    __tablename__ = "Outbox"
    id: Mapped[int] = mapped_column(primary_key=True)
    created_ts: Mapped[datetime]
    published_ts: Mapped[datetime | None]  # None when not sent; timestamp once kafka confirms.
    event_type: Mapped[str]  # kafka topic
    key: Mapped[str]  # kafka message key: the system id, so one system's data stays in order
    payload: Mapped[dict | None] = mapped_column(sa.JSON().with_variant(JSONB, "postgresql"))  # event information; can be empty for events that don't require payload.


class SQLDB(BaseDB):
    """A BaseDB implementation on SQLAlchemy; works with any SQLAlchemy URL."""
    db_name: str = "SQL"

    def __init__(self, db_url: str = "sqlite:////code/data/app.db"):
        # db_url is overridable so tests can point at a throwaway file.
        self.engine: sa.Engine = sa.create_engine(db_url, pool_pre_ping=True)

    async def get_system(self, id: str) -> SystemSchema | None:
        """Get a system by its id. Returns None if the system does not exist."""
        with Session(self.engine) as session:
            gotSystem: System | None = session.get(System, id)
            if gotSystem is not None:
                return SystemSchema.model_validate(gotSystem)
            return None  # not found

    async def set_system(self, sys: SystemSchema) -> bool:
        """Create a new system. Returns True if the system was added, False otherwise."""
        #TODO: Handle duplicate system id gracefully; currently throws IntegrityError.
        with Session(self.engine) as session:
            session.add(System(**sys.model_dump()))
            session.commit()
            return True

    ### Outbox
    # These take a caller-owned Session and never commit: the caller decides the
    # transaction boundary (the writer commits a whole batch at once; the relay commits
    # only after kafka confirms).

    def session(self) -> Session:
        """Open a new Session. Use as a context manager; commit when done."""
        return Session(self.engine)

    async def add_new_outbox_event(self, session: Session, event: EventSchema) -> bool:
        """Add an event to the outbox table; the database assigns its id. Caller commits."""
        values = event.model_dump(exclude={"id", "payload"})
        # JSON mode for the payload: its dedup_id is a UUID, which the JSON column
        # can't serialize as-is.
        values["payload"] = None if event.payload is None else event.payload.model_dump(mode="json")
        session.add(Outbox(**values))
        return True

    async def get_outbox_events(
        self, session: Session, pending: bool = True, limit: int | None = 100
    ) -> list[EventSchema]:
        """Events in the outbox, oldest first. If pending, only unpublished ones.
        Empty list if there are none."""
        query = session.query(Outbox)
        if pending:
            # Note: SQLite ignores FOR UPDATE / SKIP LOCKED, so only run one relay.
            query = query.filter(Outbox.published_ts == None).with_for_update(
                skip_locked=True
            )
        query = query.order_by(Outbox.id).limit(limit)
        return [EventSchema.model_validate(e) for e in query]

    async def update_outbox_event(self, session: Session, event: EventSchema) -> bool:
        """Write the event's published_ts. False if the event doesn't exist. Caller commits."""
        existingEvent: Outbox | None = session.get(Outbox, event.id)
        if existingEvent is None:
            return False
        existingEvent.published_ts = event.published_ts
        return True
