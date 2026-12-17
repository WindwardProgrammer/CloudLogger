# db/models.py
# data validation models for inputs into the usersDB.


from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class UserSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int = Field(title="UUID of the user", description="UUID of the user ")
    name: str = "Unassigned Name"
    signup_ts: datetime | None
    company: str | None


class SystemSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    sys_id: str = Field(title="UUID of the system", description="Placeholder")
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
