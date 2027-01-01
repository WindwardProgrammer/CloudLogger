# influx/models.py
# data validation models for inputs into the usersDB.


from datetime import UTC, datetime
from math import isfinite
from typing import Annotated
from uuid import UUID
from enum import StrEnum

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator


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

def _check_name(name: str) -> str:
    """Refuse names InfluxDB can't store: it drops a field called "time", and
    line protocol can't hold control characters or a trailing backslash.
    Sys names should be validated by the UserDB, but we sanity check. """
    if not name or name == "time" or name.endswith("\\") or not name.isprintable():
        raise ValueError(f"unusable name {name[:50]!r}")
    return name


# A system id or sensor name.
Name = Annotated[str, AfterValidator(_check_name)]


class SystemDataMessage(BaseModel):
    """The kafka message value on systems.data, as sent by the MQTT connector."""
    dedup_id: UUID  # unique per message, and the same on every redelivery
    received_ts: UTCDateTime  # when the connector received it
    # Everything becomes a float (true -> 1.0, "20.5" -> 20.5). InfluxDB fixes a field's
    # type on its first write, so a mix of 20 and 20.5 would get later readings refused.
    data: dict[Name, float | None]

    @field_validator("data")
    @classmethod
    def _keep_real_readings(cls, data: dict[str, float | None]) -> dict[str, float | None]:
        """Drop null, NaN and infinity: the sensor had no valid reading."""
        readings = {k: v for k, v in data.items() if v is not None and isfinite(v)}
        if not readings:
            raise ValueError("no sensor has a valid reading")
        return readings


class SystemReading(BaseModel):
    """One validated systems.data message, ready to store."""
    system_id: Name
    message: SystemDataMessage


# for sending alerts

class severityEnum(StrEnum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"

class SystemAlertSchema(BaseModel):
    ## Payload of an alerts.system event: what happened, and to which system.
    # Lengths are not limited here: an alert that is too long gets cut, not dropped.
    system_id: str = Field(min_length=1)
    severity: severityEnum
    title: str = Field(min_length=1, description="One line; the email subject")
    short: str | None = Field(default=None, description="SMS text; the title if missing")
    body: str | None = Field(default=None, description="Full text for email and webhooks")

