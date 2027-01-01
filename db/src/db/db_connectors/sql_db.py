"""
sql_db.py
User/System DB on SQLAlchemy (Postgres in deployment; SQLite for local tests).

Currently written with synchronous SQLAlchemy; A later rewrite will move to async.
The schema is owned by Alembic (`alembic upgrade head`); this module never creates
tables. Tests create them directly from sqlBase.metadata."""

from datetime import datetime

import sqlalchemy as sa
from db.db_connectors.base_db import BaseDB
from db.models import AlertType, AlertTypeSchema, EventSchema, SystemSchema, UserSchema
from sqlalchemy import Enum as sqlEnum
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship


class sqlBase(DeclarativeBase):
    # All Mapped[datetime] columns are timezone-aware (timestamptz on Postgres).
    type_annotation_map = {datetime: sa.DateTime(timezone=True)}


class Engineer(sqlBase):
    __tablename__ = "Engineers"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)  # assigned by the DB
    name: Mapped[str] = mapped_column(sa.String(30))
    signup_ts: Mapped[datetime]
    company: Mapped[str | None]

    systems: Mapped[list[WorksOn]] = relationship(back_populates="user")
    registered_alerts: Mapped[list[AlertInfo]] = relationship(
        order_by="(AlertInfo.type, AlertInfo.path)"
    )


class System(sqlBase):
    __tablename__ = "Systems"

    id: Mapped[str] = mapped_column(primary_key=True)
    readable_name: Mapped[str]
    created_ts: Mapped[datetime]
    company: Mapped[str | None]
    location: Mapped[str | None]

    engineers: Mapped[list[WorksOn]] = relationship(back_populates="system")


class WorksOn(sqlBase):
    __tablename__ = "WorksOn"
    user_id: Mapped[int] = mapped_column(
        sa.ForeignKey("Engineers.id"), primary_key=True
    )
    system_id: Mapped[str] = mapped_column(
        sa.ForeignKey("Systems.id"), primary_key=True
    )
    notifications_enabled: Mapped[bool]

    user: Mapped[Engineer] = relationship(back_populates="systems")
    system: Mapped[System] = relationship(back_populates="engineers")


class AlertInfo(sqlBase):
    __tablename__ = "alertinfo"
    # All three are the key: a user can have several alerts, but not the same one twice.
    user_id: Mapped[int] = mapped_column(
        sa.ForeignKey("Engineers.id"), primary_key=True
    )
    type: Mapped[AlertType] = mapped_column(sqlEnum(AlertType), primary_key=True)
    path: Mapped[str] = mapped_column(primary_key=True)  # email, webhook URL or phone number


class Outbox(sqlBase):
    __tablename__ = "Outbox"
    id: Mapped[int] = mapped_column(primary_key=True)
    created_ts: Mapped[datetime]
    published_ts: Mapped[datetime | None]  # None when not sent; timestamp once kafka confirms.
    event_type: Mapped[str]
    payload: Mapped[dict | None] = mapped_column(sa.JSON().with_variant(JSONB, "postgresql"))  # event information; can be empty for events that don't require payload.


class SQLDB(BaseDB):
    """A BaseDB implementation on SQLAlchemy; works with any SQLAlchemy URL."""
    db_name: str = "SQL"

    def __init__(self, db_url: str = "sqlite:////code/data/app.db"):
        # db_url is overridable so tests can point at a throwaway file.
        self.engine: sa.Engine = sa.create_engine(db_url, pool_pre_ping=True)

    async def get_user(self, id: int) -> UserSchema | None:
        """Get a user by their id. Returns None if the user does not exist."""

        with Session(self.engine) as session:
            gotEngineer: Engineer | None = session.get(Engineer, id)
            if gotEngineer != None:
                u: UserSchema = UserSchema.model_validate(gotEngineer)
                return u
            else:
                return None  # not found

    async def set_user(self, user: UserSchema) -> UserSchema:
        """Create a new user. The DB assigns the id; any id on `user` is ignored,
        and so are registered_alerts (add those with set_alert).
        Returns the stored user, including its new id."""
        with Session(self.engine) as session:
            newUser = Engineer(**user.model_dump(exclude={"id", "registered_alerts"}))  # Frontend validates the model
            session.add(newUser)
            session.commit()
            return UserSchema.model_validate(newUser)
            # raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

    async def set_alert(self, alert: AlertTypeSchema) -> bool:
        """Register an alert for a user. Registering the same one again changes nothing.
        Returns False if the user does not exist."""
        with Session(self.engine) as session:
            if session.get(Engineer, alert.user_id) is None:
                return False
            session.merge(AlertInfo(**alert.model_dump()))  # AlertTypeSchema validated it
            session.commit()
            return True

    async def get_user_systems(self, user: UserSchema) -> list[SystemSchema] | None:
        """All systems a user works on. None if the user does not exist."""
        with Session(self.engine) as session:
            gotEngineer: Engineer | None = session.get(Engineer, user.id)
            if gotEngineer != None:
                systems: list[SystemSchema] = [
                    SystemSchema.model_validate(s.system) for s in gotEngineer.systems
                ]
                return systems
            else:
                return None  # not found

    async def get_system(self, id: str) -> SystemSchema | None:
        """Get a system by its id. Returns None if the system does not exist."""
        with Session(self.engine) as session:
            gotSystem: System | None = session.get(System, id)
            if gotSystem != None:
                return SystemSchema.model_validate(gotSystem)
            else:
                return None  # not found
        # raise NotImplementedError(f"{self.db_name} Base Method get_system called!")

    async def set_system(self, sys: SystemSchema) -> bool:
        """Create a new system. Returns True if the system was added, False otherwise."""
        #TODO: Handle duplicate system id gracefully; currently throws IntegrityError.
        with Session(self.engine) as session:
            newSystem = System(**sys.model_dump())  # Frontend validates the model
            session.add(newSystem)
            session.commit()
            return True
        # raise NotImplementedError(f"{self.db_name} Base method set_system called!")

    async def set_works_on(
        self, user_id: int, sys_id: str, notifications_enabled: bool = True
    ) -> bool:
        """Link a user to a system, or update notifications_enabled if already linked.
        Returns False if either side does not exist."""
        with Session(self.engine) as session:
            if session.get(Engineer, user_id) is None:
                return False
            if session.get(System, sys_id) is None:
                return False
            session.merge(
                WorksOn(
                    user_id=user_id,
                    system_id=sys_id,
                    notifications_enabled=notifications_enabled,
                )
            )
            session.commit()
            return True

    async def get_system_engineers(self, sys: SystemSchema) -> list[UserSchema] | None:
        """All users working on a system. None if the system does not exist."""
        with Session(self.engine) as session:
            gotSystem: System | None = session.get(System, sys.id)
            if gotSystem != None:
                engineers: list[UserSchema] = [
                    UserSchema.model_validate(e.user) for e in gotSystem.engineers
                ]
                return engineers
            else:
                return None  # not found

    async def get_system_recipients(self, sys_id: str) -> list[AlertTypeSchema] | None:
        """The registered alerts of every user who works on a system and has notifications
        enabled for it. None if the system does not exist."""
        with Session(self.engine) as session:
            if session.get(System, sys_id) is None:
                return None
            query = (
                sa.select(AlertInfo)
                .join(WorksOn, WorksOn.user_id == AlertInfo.user_id)
                .where(WorksOn.system_id == sys_id, WorksOn.notifications_enabled)
                .order_by(AlertInfo.user_id, AlertInfo.type, AlertInfo.path)
            )
            return [AlertTypeSchema.model_validate(a) for a in session.scalars(query)]

    ### Outbox
    # These take a caller-owned Session and never commit: the caller decides the
    # transaction boundary (e.g. the relay commits only after kafka confirms, and an
    # API write can add its outbox event in the same transaction as its domain change).

    def session(self) -> Session:
        """Open a new Session. Use as a context manager; commit when done."""
        return Session(self.engine)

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
