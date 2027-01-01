# db/models.py
# data validation models for inputs into the usersDB.


import re
from datetime import UTC, datetime
from enum import Enum
from ipaddress import ip_address
from typing import Annotated

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    EmailStr,
    Field,
    HttpUrl,
    TypeAdapter,
    ValidationInfo,
    field_validator,
)


class AlertType(Enum):
    EMAIL = 1
    WEBHOOK = 2
    SMS = 4


def _as_utc(value: datetime) -> datetime:
    """Normalize to timezone-aware UTC.
    Naive values are taken to already be UTC: that is what this service writes, and
    SQLite (used in tests) returns timestamps without their offset."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


# Every timestamp crossing the schema layer is aware UTC.
UTCDateTime = Annotated[datetime, AfterValidator(_as_utc)]


### Alert addresses
# Each returns the address in the form to store, or raises ValueError. They check the
# format only: nothing here proves the address exists or belongs to the user.

_EMAIL = TypeAdapter(EmailStr)
_URL = TypeAdapter(HttpUrl)
_E164 = re.compile(r"\+[1-9][0-9]{6,14}")


def _email_address(path: str) -> str:
    return _EMAIL.validate_python(path)


def _phone_number(path: str) -> str:
    """E.164 (+15551234567), which is what Twilio takes. Common separators are removed."""
    number = re.sub(r"[ ().-]", "", path)
    if not _E164.fullmatch(number):
        raise ValueError("phone number must include the country code, e.g. +15551234567")
    return number


def _webhook_url(path: str) -> str:
    """A public https URL. The notifier POSTs to it, so hosts that are clearly internal
    are refused. A public name can still resolve to a private address; only the
    notifier can check that, when it sends."""
    url = _URL.validate_python(path)
    if url.scheme != "https":
        raise ValueError("webhook URL must use https")
    if url.username or url.password:
        raise ValueError("webhook URL must not contain a username or password")

    host = (url.host or "").strip("[]").rstrip(".")
    try:
        ip = ip_address(host)
    except ValueError:  # a name, not an IP
        # No dot: localhost, or a docker service name such as db_api.
        internal = "." not in host or host.endswith((".localhost", ".local", ".internal"))
    else:
        internal = not ip.is_global or ip.is_multicast
    if internal:
        raise ValueError("webhook URL must point to a public host")
    return str(url)


_ALERT_PATH_VALIDATORS = {
    AlertType.EMAIL: _email_address,
    AlertType.WEBHOOK: _webhook_url,
    AlertType.SMS: _phone_number,
}


class AlertRegistrationSchema(BaseModel):
    ## What a client sends to register an alert; the user comes from the URL.
    # Frozen: changing type or path separately could leave a pair that doesn't match.
    model_config = ConfigDict(from_attributes=True, frozen=True)
    type: AlertType = Field(description="1 = email, 2 = webhook, 4 = SMS")
    path: str = Field(
        description="Email address, https webhook URL, or phone number with country code."
    )

    @field_validator("path")
    @classmethod
    def _path_matches_type(cls, path: str, info: ValidationInfo) -> str:
        if "type" not in info.data:  # type itself was invalid; that error is reported
            return path
        return _ALERT_PATH_VALIDATORS[info.data["type"]](path.strip())


class AlertTypeSchema(AlertRegistrationSchema):
    ## A stored alert registration.
    user_id: int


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
    registered_alerts: list[AlertTypeSchema] = Field(
        default_factory=list,
        description="Where to send this user's alerts. Added through /users/{user_id}/alerts.",
    )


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

