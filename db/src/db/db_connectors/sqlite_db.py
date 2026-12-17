# SQLite db handler. THis is another poke to get the CI runner running.
"""
sqlite_db.py
12/16/26 10:43

User/System DB working off of sqlite.
"""

import asyncio

from db.db_connectors.base_db import base_db

import sqlalchemy as sa
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.ext.asyncio import create_async_engine

from pydantic import BaseModel, ConfigDict, Field


class sqlBase(DeclarativeBase):
    pass


class Engineer(sqlBase):
    __tablename__ = "Engineers"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(sa.String(30))
    signup_ts: Mapped[sa.DateTime] = mapped_column(sa.DateTime())
    company: Mapped[str] = mapped_column(sa.String())

    systems_assigned: Mapped[list["System"]] = relationship(back_populates="engineers")


class System(sqlBase):
    __tablename = "Systems"

    id: Mapped[str] = mapped_column(primary_key=True)
    readable_name: Mapped[str]
    created_ts: Mapped[sa.DateTime]
    company: Mapped[str | None]
    location: Mapped[str | None]

    engineers: Mapped[list[Engineer]] = relationship(back_populates="systems_assigned")


class SQLiteDB(base_db):
    db_name: str = "SQlite"

    def __init__(self):
        self.engine: sa.Engine = sa.create_engine("https://sqlite:///:memory:")

    def setup_tables(self):
        self.base = sqlBase()

        self.base.metadata.create_all(self.engine)
