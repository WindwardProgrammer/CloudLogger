# SQLite db handler. THis is another poke to get the CI runner running.
"""
sqlite_db.py
12/16/26 10:43

User/System DB working off of sqlite.
"""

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
    db_name: str = "SQlite"

    def __init__(self):
        self.engine: sa.Engine = sa.create_engine("sqlite:////code/data/app.db")
        self.setup_tables()

    def setup_tables(self):
        self.base = sqlBase

        self.base.metadata.create_all(self.engine)

    async def get_user(self, id: int) -> UserSchema | None:

        with Session(self.engine) as session:
            gotEngineer: Engineer | None = session.get(Engineer, id)
            if gotEngineer != None:
                u: UserSchema = UserSchema.model_validate(gotEngineer)
                return u
            else:
                return None  # not found

    async def set_user(self, user: UserSchema) -> bool:
        with Session(self.engine) as session:
            newUser = Engineer(**user.model_dump())  # Frontend validates the model
            session.add(newUser)
            session.commit()
            return True
            # raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

    async def get_system(self, id: str) -> SystemSchema | None:
        raise NotImplementedError(f"{self.db_name} Base Method get_system called!")

    async def set_system(self, sys: SystemSchema) -> bool:
        raise NotImplementedError(f"{self.db_name} Base method set_system called!")

    async def get_system_WorksOn(self, sys: SystemSchema) -> bool:
        raise NotImplementedError(f"{self.db_name} systemWorksOn not Implemented!")
