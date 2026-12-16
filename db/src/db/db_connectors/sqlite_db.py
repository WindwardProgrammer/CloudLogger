# SQLite db handler. THis is another poke to get the CI runner running.

from db.db_connectors.base_db import base_db
import sqlalchemy


class SQLiteDB(base_db):
    db_name: str = "SQlite!!!!!"

    def __init__(self):
        self.val = 1
        return
