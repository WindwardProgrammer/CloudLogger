import os

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse

from .db_connectors.base_db import base_db
from .db_connectors.sqlite_db import SQLiteDB
from .models import SystemSchema, UserSchema

from datetime import datetime

from pydantic import ValidationError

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


def setup_db() -> base_db:
    """
    Quick helper to process the ENV and get the backend to user.
    ENv vals:
    "sqlite": use sqlite
    other: raise KeyError
    """
    ENV_DB_BACKEND: str = (os.getenv("DB_BACKEND") or "").strip().lower()

    match ENV_DB_BACKEND:
        case "sqlite":
            # sqlite DB load here.
            return SQLiteDB()
        case _:
            raise KeyError(f"Bad Key defined for DB backend! {ENV_DB_BACKEND!r}")


database: base_db = setup_db()


@app.exception_handler(NotImplementedError)
async def notimplementederror_handler(request: Request, exc: NotImplementedError):
    return JSONResponse(
        status_code=400, content={"message": "Function is not yet implemented!"}
    )


@app.get("/")
async def root():
    """Default root value- not used."""
    return RedirectResponse("/docs")

### /users/*

@app.get("/users/{user_id}", response_model=UserSchema)
async def get_user_by_id(user_id: int) -> UserSchema:
    """Get a user by their id.

    - **user_id**: Unique identifier for the user.
    """
    data: UserSchema | None = await database.get_user(user_id)

    if data is not None:
        return data
    else:
        raise HTTPException(status_code=404, detail="User not found")


@app.post("/users/{user_id}")
async def create_new_user(id: int, name: str, company: str | None):
    try:
        newUser = UserSchema(
            id=id, name=name, company=company, signup_ts=datetime.now()
        )
        success = await database.set_user(newUser)
        if success:
            return {"msg": "Success", "user": newUser}
        else:
            return {"msg": "Failure"}
    except ValidationError as e:
        raise HTTPException(status_code=404, detail=f"Invalid user. {e.errors()}; ")


@app.get("/users/{user_id}/systems")
async def get_user_works_on(user_id: int) -> list[SystemSchema]:
    raise HTTPException(
        status_code=404,
        detail="Not yet implemented",
    )


### Systems/*


@app.get("/systems/{sys_id}")
async def get_system(sys_id: str) -> SystemSchema:

    data: SystemSchema | None = await database.get_system(sys_id)
    if data:
        return data
    else:
        raise HTTPException(status_code=404, detail="System not found")


@app.post("/systems/{sys_id}")
async def create_new_system(sys_id: str, readable_name: str, company: str | None, location: str | None):
    """Create a new system with the provided details."""
    try:
        newSystem = SystemSchema(
            sys_id=sys_id,
            readable_name=readable_name,
            created_ts=datetime.now(),
            company=company,
            location=location,
        )
        success = await database.set_system(newSystem)
        if success:
            return {"msg": "Success", "system": newSystem}
        else:
            return {"msg": "Failure"}
    except ValidationError as e:
        raise HTTPException(status_code=404, detail=f"Invalid system. {e.errors()}; ")


@app.get("/systems/{system_id}/users")
async def get_system_engineers(sys_id: str):
    return HTTPException(status_code=404, detail="Not implemented")

