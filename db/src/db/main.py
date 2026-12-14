from fastapi import FastAPI
from .models import System, User
from .db_connectors.base_db import base_db
import os

app = FastAPI()


def setupDBInstance() -> base_db:
    ENV_DB_BACKEND: str = (os.getenv("DB_BACKEND") or "").strip().lower()

    match ENV_DB_BACKEND:
        case "sqlite":
            # sqlite DB load here.
            return base_db()
        case _:
            raise KeyError(f"Bad Key defined for DB backend! {ENV_DB_BACKEND!r}")


database: base_db = setupDBInstance()


@app.get("/")
async def root():
    return {"message": "Hello world!"}


@app.get("/users/{user_id}", response_model=User)
async def get_user_by_id(user_id: int) -> User:
    return await database.get_user(user_id)
