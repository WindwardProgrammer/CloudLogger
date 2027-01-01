from datetime import UTC, datetime

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import ValidationError

from .common import setup_db
from .db_connectors.base_db import BaseDB
from .models import AlertRegistrationSchema, AlertTypeSchema, SystemSchema, UserSchema

app = FastAPI(
    title="User/Notification Database",
    description="API for interacting with users.",
    version="0.3.0",
    contact={
        "name": "Morgan Edlund",
        "url": "https://Placeholder",
        "email": "junk@junk.api",
    },
)


database: BaseDB = setup_db()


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


@app.post("/users")
async def create_new_user(name: str, company: str | None):
    """Create a user. The id is assigned by the database and returned."""
    try:
        newUser = UserSchema(name=name, company=company, signup_ts=datetime.now(UTC))
        created: UserSchema = await database.set_user(newUser)
        return {"msg": "Success", "user": created}
    except ValidationError as e:
        raise HTTPException(status_code=404, detail=f"Invalid user. {e.errors()}; ")


@app.post("/users/{user_id}/alerts")
async def register_alert(user_id: int, registration: AlertRegistrationSchema):
    """Register where to send a user's alerts: an email address, webhook or phone number.

    Invalid registrations get a 422. Registering the same one twice is fine.
    """
    alert = AlertTypeSchema(user_id=user_id, **registration.model_dump())
    if not await database.set_alert(alert):
        raise HTTPException(status_code=404, detail="User not found")
    return {"msg": "Success", "alert": alert}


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
            id=sys_id,
            readable_name=readable_name,
            created_ts=datetime.now(UTC),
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


@app.get("/systems/{sys_id}/recipients")
async def get_system_recipients(sys_id: str) -> list[AlertTypeSchema]:
    """Where to send alerts about a system: the registered alerts of everyone who works on
    it and has notifications enabled. Used by the notifier."""
    recipients = await database.get_system_recipients(sys_id)
    if recipients is None:
        raise HTTPException(status_code=404, detail="System not found")
    return recipients


@app.put("/systems/{sys_id}/users/{user_id}")
async def link_user_to_system(sys_id: str, user_id: int, notifications_enabled: bool = True):
    """Record that a user works on a system. Call it again to turn notifications on or off."""
    if not await database.set_works_on(user_id, sys_id, notifications_enabled):
        raise HTTPException(status_code=404, detail="User or system not found")
    return {"msg": "Success"}


@app.get("/systems/{system_id}/users")
async def get_system_engineers(sys_id: str):
    return HTTPException(status_code=404, detail="Not implemented")

