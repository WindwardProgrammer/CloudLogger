# influx/models.py
# data validation models for inputs into the usersDB.


from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field


def _as_utc(value: datetime) -> datetime:
    """Normalize to timezone-aware UTC.
    Naive values are taken to already be UTC: that is what this service writes, and
    SQLite (used in tests) returns timestamps without their offset."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


# Every timestamp crossing the schema layer is aware UTC.
UTCDateTime = Annotated[datetime, AfterValidator(_as_utc)]


class UserSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int | None = Field(
        default=None,
        title="ID of the user",
        description="Assigned by the database on creation; None until stored.",
    )
    name: str = "Unassigned Name"
    signup_ts: UTCDateTime | None
    company: str | None


class SystemSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: str = Field(title="UUID of the system", description="Placeholder")
    readable_name: str = "Unnammed System"
    created_ts: UTCDateTime | None
    company: str | None
    location: str | None


class WorksOnSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    # Relation mapping. If requested for User, user will be a list of 1 and System will be
    # all systems that user works on.
    # otherwise, system is a singular and users is all users working on it
    users: list[UserSchema]
    systems: list[SystemSchema]

class EventSchema(BaseModel):
    ## Kafka event schema; for transmitting events onto the broker. 
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int
    created_ts: UTCDateTime
    published_ts: UTCDateTime | None # None when not sent; timestamp once kafka confirms. 
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.

class SystemDataMessage(BaseModel):
    """The kafka message value on systems.data, as sent by the MQTT connector.
    Only the envelope is checked here; validating the readings is main.py's job."""
    dedup_id: UUID  # unique per message, and the same on every redelivery
    received_ts: UTCDateTime  # when the connector received it
    data: dict  # sensor_name: value; null means the reading was NaN or infinity


class InboxSchema(BaseModel):
    ## Inbox schema; for storing events received from the broker. 
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: UUID  # the producer's dedup_id
    key: str  # kafka message key; the system id for systems.data
    created_ts: UTCDateTime  # when the event happened (received_ts), not when we stored it
    processed_ts: UTCDateTime | None = None # None when not processed; timestamp once processed.
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.
