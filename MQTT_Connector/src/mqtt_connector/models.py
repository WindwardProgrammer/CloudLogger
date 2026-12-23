# mqtt_connector/models.py
# data validation models for inputs into the usersDB.


from datetime import UTC, datetime
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field
from uuid import UUID, uuid4


DATETIME_NOW = lambda: datetime.now(tz=UTC)

def _as_utc(value: datetime) -> datetime:
    """Normalize to timezone-aware UTC.
    Naive values are taken to already be UTC: that is what this service writes, and
    SQLite (used in tests) returns timestamps without their offset."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


# Every timestamp crossing the schema layer is aware UTC.
UTCDateTime = Annotated[datetime, AfterValidator(_as_utc)]



class SystemSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: str = Field(title="UUID of the system", description="Placeholder")
    readable_name: str = "Unnammed System"
    created_ts: UTCDateTime | None
    company: str | None
    location: str | None


class SystemDataSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    dedup_id: UUID = Field(default_factory=uuid4)
    data: dict # form of sensor_name: value

class EventSchema(BaseModel):
    ## Kafka event schema; for transmitting events onto the broker. 
    model_config = ConfigDict(from_attributes=True, validate_assignment=True)
    id: int | None # row ID added by DB autoincrement
    created_ts: UTCDateTime = Field(default_factory=DATETIME_NOW)
    published_ts: UTCDateTime | None = None # None when not sent; timestamp once kafka confirms. 
    event_type: str #topic
    key: str # System name is the key for data events. 
    payload: SystemDataSchema | None # DataSchema if we need it; otherwise, none. 

