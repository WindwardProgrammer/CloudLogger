# SQLite db handler. THis is another poke to get the CI runner running.

from .base_db import base_db
import sqlalchemy


class SQLiteDB(base_db):
    db_name: str = "SQlite"
