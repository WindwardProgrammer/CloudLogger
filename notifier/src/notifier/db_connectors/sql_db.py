"""
sql_db.py
User/System DB on SQLAlchemy (Postgres in deployment; SQLite for local tests).

Currently written with synchronous SQLAlchemy; A later rewrite will move to async.
The schema is owned by Alembic (`alembic upgrade head`); this module never creates
tables. Tests create them directly from sqlBase.metadata."""

from datetime import UTC, datetime

import sqlalchemy as sa
from notifier.db_connectors.base_db import BaseDB
from notifier.models import EventSchema, InboxSchema
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class sqlBase(DeclarativeBase):
    # All Mapped[datetime] columns are timezone-aware (timestamptz on Postgres).
    type_annotation_map = {datetime: sa.DateTime(timezone=True)}


class Outbox(sqlBase):
    __tablename__ = "Outbox"
    id: Mapped[int] = mapped_column(primary_key=True)
    created_ts: Mapped[datetime]
    published_ts: Mapped[datetime | None]  # None when not sent; timestamp once kafka confirms.
    event_type: Mapped[str]
    payload: Mapped[dict | None] = mapped_column(sa.JSON().with_variant(JSONB, "postgresql"))  # event information; can be empty for events that don't require payload.


class Inbox(sqlBase):
    __tablename__ = "Inbox"
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False) #id unique from producer.
    created_ts: Mapped[datetime]
    processed_ts: Mapped[datetime | None]  # None when not processed; timestamp once processed.
    event_type: Mapped[str]
    payload: Mapped[dict | None] = mapped_column(sa.JSON().with_variant(JSONB, "postgresql"))  # event information; can be empty for events that don't require payload.

class SQLDB(BaseDB):
    """A BaseDB implementation on SQLAlchemy; works with any SQLAlchemy URL."""
    db_name: str = "SQL"

    def __init__(self, db_url: str = "sqlite:////code/data/app.db"):
        # db_url is overridable so tests can point at a throwaway file.
        self.engine: sa.Engine = sa.create_engine(db_url, pool_pre_ping=True)


    def session(self) -> Session:
        """Open a new Session. Use as a context manager; commit when done."""
        return Session(self.engine)

    ### Inbox
    
    async def add_new_inbox_event(self, session: Session, event: InboxSchema) -> bool:
        """Add an event to the inbox table. Caller commits.
        Returns False, adding nothing, if an event with this id is already stored.
        """
        insert = postgresql.insert if session.get_bind().dialect.name == "postgresql" else sqlite.insert
        stmt = (
            insert(Inbox)
            .values(**event.model_dump())
            .on_conflict_do_nothing(index_elements=["id"])
            .returning(Inbox.id)
        )

        return session.execute(stmt).scalar_one_or_none() is not None

    async def get_inbox_events(
        self, session: Session, pending: bool = True, limit: int | None = 100
    ) -> list[InboxSchema]:
        """Events in the inbox, oldest first. If pending, only unprocessed ones.
        Empty list if there are none."""
        query = session.query(Inbox)
        if pending:
            # Note: SQLite ignores FOR UPDATE / SKIP LOCKED, so only run one relay.
            query = query.filter(Inbox.processed_ts == None).with_for_update(
                skip_locked=True
            )
        query = query.order_by(Inbox.id).limit(limit)
        return [InboxSchema.model_validate(e) for e in query]


    async def mark_inbox_processed(self, session: Session, ids: list[int]) -> bool:
        """Mark events in the inbox as processed. Caller commits."""
        session.query(Inbox).filter(Inbox.id.in_(ids)).update({"processed_ts": datetime.now(UTC)})
        return True

    ### Outbox
    # These take a caller-owned Session and never commit: the caller decides the
    # transaction boundary (e.g. the relay commits only after kafka confirms, and an
    # API write can add its outbox event in the same transaction as its domain change).


    async def add_new_outbox_event(self, session: Session, event: EventSchema) -> bool:
        """Add an event to the outbox table. Caller commits."""
        session.add(Outbox(**event.model_dump()))  # Frontend validates the model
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
