# SQLite db handler.

from .base_db import base_db


class SQLiteDB(base_db):
    db_name: str = "SQlite"
