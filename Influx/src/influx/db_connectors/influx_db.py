"""
influx_db.py

DB driver for the influx stack (InfluxDB 2.x). Does not use SQLAlchemy.

Inbox layout, one point per event:
    measurement  the event type (kafka topic), e.g. systems.data
    tag   key           the kafka key (system id)
    field event         the whole InboxSchema as JSON, without processed_ts
    field processed_ts  not written here; absent means the event is still pending
    time                see inbox_time()

InfluxDB has no unique constraint. Instead, writing a point with the same measurement,
tags and time overwrites the fields it contains and leaves the others alone. So storing
a redelivered event changes nothing, and does not clear a processed_ts set in between.

Read events back from the `event` field, not the tag: line protocol can't hold every
string in a tag exactly (a trailing backslash is lost).
"""

from datetime import UTC, datetime, timedelta

from influxdb_client import InfluxDBClient, Point, WriteApi, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.rest import ApiException

from influx.db_connectors.base_db import BaseDB, EventRejectedError
from influx.models import InboxSchema

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Bad line protocol, too large, unprocessable (e.g. a field over the size limit). Other
# errors (401, 404, 429, 5xx) are about the server or our config, so they can be retried.
REJECTED_STATUSES = {400, 413, 422}


def inbox_time(event: InboxSchema) -> int:
    """The event's point time in ns: created_ts, plus 0-999 ns taken from its id.

    created_ts only has microseconds, so two events from one system could share it and
    overwrite each other. The extra digits make that very unlikely without an id tag,
    which would create a new series per event. An event always gets the same time.
    """
    microseconds = (event.created_ts - EPOCH) // timedelta(microseconds=1)
    return microseconds * 1000 + event.id.int % 1000


class InfluxDB(BaseDB):
    db_name: str = "InfluxDB"

    def __init__(self, url: str, token: str, org: str, inbox_bucket: str):
        self.org = org
        self.inbox_bucket = inbox_bucket
        # Doesn't connect yet; the first request does.
        self.client = InfluxDBClient(url=url, token=token, org=org)

    def session(self) -> WriteApi:
        """A write handle, usable as a context manager. InfluxDB has no transactions:
        each write is final once it returns, and there is nothing to commit."""
        return self.client.write_api(write_options=SYNCHRONOUS)

    async def add_new_inbox_event(self, session: WriteApi, event: InboxSchema) -> bool:
        """Store an event in the inbox bucket. Always True: InfluxDB doesn't report
        whether the point already existed."""
        point = (
            Point(event.event_type)
            .tag("key", event.key)
            .field("event", event.model_dump_json(exclude={"processed_ts"}))
            .time(inbox_time(event), WritePrecision.NS)
        )
        try:
            session.write(bucket=self.inbox_bucket, org=self.org, record=point)
        except ApiException as e:
            if e.status in REJECTED_STATUSES:
                raise EventRejectedError(f"InfluxDB refused event {event.id}: {e.body}") from e
            raise
        return True
