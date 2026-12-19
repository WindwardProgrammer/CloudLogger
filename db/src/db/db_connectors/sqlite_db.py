"""
sqlite_db.py
User/System DB working off of sqlite.

Currently written with synchronous SQLAlchemy; A later rewrite will move to async.
Alembic will be used for migrations; for this POC, the tables are created on startup if they don't exist."""

import sqlalchemy as sa
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship

from db.db_connectors.base_db import base_db
from db.models import SystemSchema, UserSchema

from datetime import datetime


class sqlBase(DeclarativeBase):
    pass


class Engineer(sqlBase):
    __tablename__ = "Engineers"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(sa.String(30))
    signup_ts: Mapped[datetime]
    company: Mapped[str | None]

    systems: Mapped[list["WorksOn"]] = relationship(back_populates="user")


class System(sqlBase):
    __tablename__ = "Systems"

    id: Mapped[str] = mapped_column(primary_key=True)
    readable_name: Mapped[str]
    created_ts: Mapped[datetime]
    company: Mapped[str | None]
    location: Mapped[str | None]

    engineers: Mapped[list["WorksOn"]] = relationship(back_populates="system")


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


class SQLiteDB(base_db):
    """A base_db implementation using SQLite, with SQLAlchemy under the hood. """
    db_name: str = "SQlite"

    def __init__(self, db_url: str = "sqlite:////code/data/app.db"):
        # db_url is overridable so tests can point at a throwaway file.
        self.engine: sa.Engine = sa.create_engine(db_url)
        self.setup_tables()

    def setup_tables(self):
        """Create tables if they don't exist."""
        self.base = sqlBase
        self.base.metadata.create_all(self.engine)

    async def get_user(self, id: int) -> UserSchema | None:
        """Get a user by their id. Returns None if the user does not exist."""

        with Session(self.engine) as session:
            gotEngineer: Engineer | None = session.get(Engineer, id)
            if gotEngineer != None:
                u: UserSchema = UserSchema.model_validate(gotEngineer)
                return u
            else:
                return None  # not found

    async def set_user(self, user: UserSchema) -> bool:
        """Create a new user. Returns True if the user was added, False otherwise."""
        with Session(self.engine) as session:
            newUser = Engineer(**user.model_dump())  # Frontend validates the model
            session.add(newUser)
            #TODO: Handle duplicate user id gracefully; currently throws IntegrityError.
            session.commit()
            return True
            # raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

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
        """Link a user to a system. Returns False if either side does not exist.""" 
        with Session(self.engine) as session:
            if session.get(Engineer, user_id) is None:
                return False
            if session.get(System, sys_id) is None:
                return False
            session.add(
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
        
        
        # raise NotImplementedError(f"{self.db_name} systemWorksOn not Implemented!")
