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
    # Values are the kafka topic names (= inbox event_type). Topics can't contain "/".
    ALERT_SMS = "alerts.sms"
    ALERT_EMAIL = "alerts.email"
    ALERT_WEBHOOK = "alerts.webhook"

# Topic for alerts about a system. Not a channel: the dispatcher looks up who to alert and
# on which channels.
SYSTEM_ALERT = "alerts.system"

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

class statusEnum(StrEnum):
    # Delivery lifecycle:
    #   PENDING -> SENDING -> SENT
    #                      -> RETRY -> SENDING ...   (temporary failure; due at next_attempt_ts)
    #                      -> FAILURE_PERMANENT      (bad address, or out of attempts)
    PENDING = "pending"  # created by the dispatcher; never tried
    SENDING = "sending"  # claimed by a sender until lease_until; due again once that passes
    SENT = "sent"
    RETRY = "retry"
    FAILURE_PERMANENT = "failure"

class deliverySchema(BaseModel):
    ### Delivery schema; tracks alerts to users and whether they've finished.
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int | None = Field(
        default=None,
        title="ID of the delivery",
        description="Assigned by the database on creation; None until stored.",
    )
    alert_type: alertEnum # determine what channel to use
    inbox_id: int # inbox message that created this delivery
    user_id: str # unique ID for delivery, i.e email address, phone number, webkhook URL
    next_attempt_ts: UTCDateTime
    lease_until: UTCDateTime
    status: statusEnum
    attempts: int = 0  # send attempts so far; incremented when a sender claims it


class ClaimedDelivery(BaseModel):
    ## A delivery claimed for sending, with what the sender needs to send it.
    delivery: deliverySchema
    payload: dict | None  # the inbox event's payload (alert body etc.); None if missing
    event_type: str | None  # the inbox event's type; None if the event is missing


class EventSchema(BaseModel):
    ## Kafka event schema; for transmitting events onto the broker. 
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int
    created_ts: UTCDateTime
    published_ts: UTCDateTime | None # None when not sent; timestamp once kafka confirms. 
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.

# Source of messages without a "source" header. They all share one set of ids.
UNKNOWN_SOURCE = "unknown"

class InboxSchema(BaseModel):
    ## Inbox schema; for storing events received from the broker. 
    # source + source_id identify the event: each service counts its own ids, so two
    # services can both send an id 42.
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int | None = Field(
        default=None,
        title="ID of the inbox row",
        description="Assigned by the database on creation; None until stored.",
    )
    source: str = Field(default=UNKNOWN_SOURCE, pattern=r"^[A-Za-z0-9._-]{1,100}$")
    source_id: int = Field(ge=-(2**63), lt=2**63)  # must fit the column, or storing it never succeeds
    created_ts: UTCDateTime = Field(default_factory=lambda: datetime.now(tz=UTC))
    processed_ts: UTCDateTime | None = None # None when not processed; timestamp once processed.
    event_type: str
    payload: dict | None # event information; can be empty for events that don't require payload.

