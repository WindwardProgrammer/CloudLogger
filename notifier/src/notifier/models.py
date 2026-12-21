# db/models.py
# data validation models for inputs into the usersDB.


from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated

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


class eventEnum(StrEnum):
    USER_CREATED = "user_created"
    USER_UPDATED = "user_updated"
    USER_DELETED = "user_deleted"

class alertEnum(StrEnum):
    ALERT_SMS = "alert_sms"
    ALERT_EMAIL = "alert_email"

class deliverySchema(BaseModel):
    ### Delivery schema; tracks alerts to users and whether they've finished.
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int | None = Field(
        default=None,
        title="ID of the delivery",
        description="Assigned by the database on creation; None until stored.",
    )
    contact_info: str # phone number or email address of the recipient
    type: alertEnum
    sent_ts: UTCDateTime | None # timestamp when the alert was sent; None if not sent yet.
    retries: int = 0 # number of retries attempted; starts at 0 and increments with each retry.
    delivery_status: str = "pending" # status of the delivery; can be "pending", "sent", or "failed".
    payload: dict # Alert information passed to the provider

class EventSchema(BaseModel):
    ## Kafka event schema; for transmitting events onto the broker. 
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int
    created_ts: UTCDateTime
    published_ts: UTCDateTime | None # None when not sent; timestamp once kafka confirms. 
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.

class InboxSchema(BaseModel):
    ## Inbox schema; for storing events received from the broker. 
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int 
    created_ts: UTCDateTime = Field(default_factory=lambda: datetime.now(tz=UTC))
    processed_ts: UTCDateTime | None = None # None when not processed; timestamp once processed.
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.
