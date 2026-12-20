# db/models.py
# data validation models for inputs into the usersDB.


from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class UserSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int | None = Field(
        default=None,
        title="ID of the user",
        description="Assigned by the database on creation; None until stored.",
    )
    name: str = "Unassigned Name"
    signup_ts: datetime | None
    company: str | None


class SystemSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str = Field(title="UUID of the system", description="Placeholder")
    readable_name: str = "Unnammed System"
    created_ts: datetime | None
    company: str | None
    location: str | None


class WorksOnSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    # Relation mapping. If requested for User, user will be a list of 1 and System will be
    # all systems that user works on.
    # otherwise, system is a singular and users is all users working on it
    users: list[UserSchema]
    systems: list[SystemSchema]

class EventSchema(BaseModel):
    ## Kafka event schema; for transmitting events onto the broker. 
    model_config = ConfigDict(from_attributes=True)
    id: int
    created_ts: datetime
    published_ts: datetime | None # None when not sent; timestamp once kafka confirms. 
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.


