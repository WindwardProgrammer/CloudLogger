"""
sql_db.py
User/System DB on SQLAlchemy (Postgres in deployment; SQLite for local tests).

Currently written with synchronous SQLAlchemy; A later rewrite will move to async.
The schema is owned by Alembic (`alembic upgrade head`); this module never creates
tables. Tests create them directly from sqlBase.metadata."""

from datetime import UTC, datetime, timedelta

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from notifier.db_connectors.base_db import BaseDB
from notifier.models import (
    ClaimedDelivery,
    EventSchema,
    InboxSchema,
    deliverySchema,
    statusEnum,
)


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
    __table_args__ = (
        # A redelivered event must not be stored (and alerted) twice.
        sa.UniqueConstraint("source", "source_id", name="uq_inbox_source_source_id"),
    )
    id: Mapped[int] = mapped_column(primary_key=True)  # assigned by the DB, in order of arrival
    source: Mapped[str]  # the service that sent the event
    source_id: Mapped[int] = mapped_column(sa.BigInteger)  # its id there (the producer's outbox id)
    created_ts: Mapped[datetime]
    processed_ts: Mapped[datetime | None]  # None when not processed; timestamp once processed.
    event_type: Mapped[str]
    payload: Mapped[dict | None] = mapped_column(sa.JSON().with_variant(JSONB, "postgresql"))  # event information; can be empty for events that don't require payload.


class Delivery(sqlBase):
    __tablename__ = "Delivery"
    __table_args__ = (
        # Expanding the same inbox event twice must not send the same alert twice.
        sa.UniqueConstraint("inbox_id", "alert_type", "user_id", name="uq_delivery_inbox_type_user"),
        # The senders look up deliveries by status and due time.
        sa.Index("ix_delivery_status_next_attempt", "status", "next_attempt_ts"),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    alert_type: Mapped[str]  # alertEnum value: which channel sends it
    inbox_id: Mapped[int] = mapped_column(sa.ForeignKey("Inbox.id"))  # the event's payload holds the content
    user_id: Mapped[str]
    next_attempt_ts: Mapped[datetime]
    lease_until: Mapped[datetime]
    status: Mapped[str]  # statusEnum value
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")


def _insert_for(session: Session):
    """The dialect's insert(), which supports ON CONFLICT DO NOTHING."""
    return postgresql.insert if session.get_bind().dialect.name == "postgresql" else sqlite.insert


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
        """Add an event to the inbox table. Caller commits. The DB assigns the id; any id
        on `event` is ignored.
        Returns False, adding nothing, if this source's event is already stored.
        """
        stmt = (
            _insert_for(session)(Inbox)
            .values(**event.model_dump(exclude={"id"}))
            .on_conflict_do_nothing(index_elements=["source", "source_id"])
            .returning(Inbox.id)
        )

        return session.execute(stmt).scalar_one_or_none() is not None

    async def get_inbox_events(
        self,
        session: Session,
        pending: bool = True,
        limit: int | None = 100,
        event_types: list[str] | None = None,
    ) -> list[InboxSchema]:
        """Events in the inbox, oldest first. If pending, only unprocessed ones; if
        event_types, only those types. Empty list if there are none."""
        query = session.query(Inbox)
        if event_types is not None:
            query = query.filter(Inbox.event_type.in_(event_types))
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

    ### Delivery

    async def add_new_delivery(self, session: Session, delivery: deliverySchema) -> bool:
        """Add a delivery; the database assigns its id. Caller commits.
        Returns False, adding nothing, if the same (inbox_id, alert_type, user_id)
        is already stored."""
        values = delivery.model_dump(exclude={"id"})
        # Store the enums' plain string values.
        values["alert_type"] = delivery.alert_type.value
        values["status"] = delivery.status.value
        stmt = (
            _insert_for(session)(Delivery)
            .values(**values)
            .on_conflict_do_nothing(index_elements=["inbox_id", "alert_type", "user_id"])
            .returning(Delivery.id)
        )
        return session.execute(stmt).scalar_one_or_none() is not None

    async def get_deliveries(
        self, session: Session, inbox_id: int | None = None
    ) -> list[deliverySchema]:
        """Deliveries, oldest first; only those created from inbox_id if given."""
        query = session.query(Delivery)
        if inbox_id is not None:
            query = query.filter(Delivery.inbox_id == inbox_id)
        return [deliverySchema.model_validate(d) for d in query.order_by(Delivery.id)]

    async def claim_deliveries(
        self, session: Session, limit: int, lease_s: float
    ) -> list[ClaimedDelivery]:
        """Claim up to `limit` due deliveries, with their inbox payloads (see BaseDB).
        Caller commits."""
        now = datetime.now(UTC)
        due = sa.or_(
            sa.and_(
                Delivery.status.in_([statusEnum.PENDING.value, statusEnum.RETRY.value]),
                Delivery.next_attempt_ts <= now,
            ),
            # A sender claimed it and never recorded a result (crashed, killed).
            sa.and_(Delivery.status == statusEnum.SENDING.value, Delivery.lease_until <= now),
        )
        # Outer join: a delivery whose inbox row is gone still gets claimed (payload
        # None) and failed, rather than sitting unclaimable forever.
        # FOR UPDATE OF Delivery: lock only the delivery rows. A plain FOR UPDATE would
        # also lock the joined inbox rows, which the dispatcher reads with SKIP LOCKED.
        # Note: SQLite ignores FOR UPDATE / SKIP LOCKED; only one claimer per SQLite DB.
        rows = (
            session.query(Delivery, Inbox.payload, Inbox.event_type)
            .outerjoin(Inbox, Delivery.inbox_id == Inbox.id)
            .filter(due)
            .order_by(Delivery.next_attempt_ts, Delivery.id)
            .limit(limit)
            .with_for_update(skip_locked=True, of=Delivery)
            .all()
        )
        lease_until = now + timedelta(seconds=lease_s)
        for delivery, _, _ in rows:
            delivery.status = statusEnum.SENDING.value
            delivery.lease_until = lease_until
            delivery.attempts += 1
        session.flush()
        return [
            ClaimedDelivery(
                delivery=deliverySchema.model_validate(delivery),
                payload=payload,
                event_type=event_type,
            )
            for delivery, payload, event_type in rows
        ]

    async def record_delivery_result(
        self,
        session: Session,
        delivery_id: int,
        status: statusEnum,
        next_attempt_ts: datetime | None = None,
    ) -> bool:
        """Set a claimed delivery's outcome (see BaseDB). Caller commits."""
        values: dict = {"status": status.value}
        if next_attempt_ts is not None:
            values["next_attempt_ts"] = next_attempt_ts
        updated = (
            session.query(Delivery)
            .filter(Delivery.id == delivery_id, Delivery.status == statusEnum.SENDING.value)
            .update(values)
        )
        return updated > 0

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
