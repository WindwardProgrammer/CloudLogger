from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from .models import System, User
from .db_connectors.base_db import base_db
import os

app = FastAPI(
    title="User/Notification Database",
    description="API for interacting with users.",
    version="0.1.0",
    contact={
        "name": "Morgan Edlund",
        "url": "https://Placeholder",
        "email": "junk@junk.api",
    },
)


def setupDBInstance() -> base_db:
    ENV_DB_BACKEND: str = (os.getenv("DB_BACKEND") or "").strip().lower()

    match ENV_DB_BACKEND:
        case "sqlite":
            # sqlite DB load here.
            return base_db()
        case _:
            raise KeyError(f"Bad Key defined for DB backend! {ENV_DB_BACKEND!r}")


database: base_db = setupDBInstance()


@app.exception_handler(NotImplementedError)
async def NotImplementedError_handler(request: Request, exc: NotImplementedError):
    return JSONResponse(
        status_code=400, content={"message": "Function is not yet implemented!"}
    )


@app.get("/")
async def root():
    """Default root value- not used."""
    return RedirectResponse("/docs")


@app.get("/users/{user_id}", response_model=User)
async def get_user_by_id(user_id: int) -> User:
    """Get a user by their id.

    - **user_id**: Unique identifier for the user."""

    return await database.get_user(user_id)


@app.get("/users/{user_id}/systems")
async def get_user_works_on(user_id: int) -> list[System]:
    raise HTTPException(
        status_code=404,
        detail="Not yet implemented",
    )


### Systems


@app.get("/systems/{system_id}")
async def get_system(sys_id: str) -> System:
    return await database.get_system(sys_id)


@app.get("/systems/{system_id}/users")
async def get_system_engineers(sys_id: str):
    return HTTPException(status_code=404, detail="Not implemented")
