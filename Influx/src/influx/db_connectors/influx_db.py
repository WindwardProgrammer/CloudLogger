"""
influx_db.py

DB driver for the influx stack (InfluxDB 2.x). Does not use SQLAlchemy.

Inbox layout, one point per event:
    measurement  the event type (kafka topic), e.g. systems.data
    tag   key           the kafka key (system id)
    field event         the whole InboxSchema as JSON, without processed_ts
    field processed_ts  ISO 8601 UTC, added by mark_inbox_processed; absent means pending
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
MAX_TIME = datetime(2200, 1, 1, tzinfo=UTC)  # InfluxDB's own limit is in 2262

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


def inbox_point(event: InboxSchema) -> Point:
    """The event's point without any fields: what identifies it in the inbox."""
    return (
        Point(event.event_type)
        .tag("key", event.key)
        .time(inbox_time(event), WritePrecision.NS)
    )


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
        point = inbox_point(event).field(
            "event", event.model_dump_json(exclude={"processed_ts"})
        )
        try:
            session.write(bucket=self.inbox_bucket, org=self.org, record=point)
        except ApiException as e:
            if e.status in REJECTED_STATUSES:
                raise EventRejectedError(f"InfluxDB refused event {event.id}: {e.body}") from e
            raise
        return True

    async def get_inbox_events(
        self,
        session: WriteApi,
        pending: bool = True,
        limit: int | None = 100,
        event_types: list[str] | None = None,
    ) -> list[InboxSchema]:
        """Events in the inbox, oldest first (by created_ts). `session` is not used: it
        only writes. Nothing is locked, so run a single reader or events are handled twice.
        """
        if event_types == []:
            return []

        params: dict = {"_bucket": self.inbox_bucket, "_stop": MAX_TIME}
        # The default stop is now(), which would hide events from a clock ahead of ours.
        query = ["from(bucket: _bucket)", "range(start: 0, stop: _stop)"]
        if event_types is not None:
            params["_types"] = event_types
            query.append("filter(fn: (r) => contains(value: r._measurement, set: _types))")
        query += [
            'filter(fn: (r) => r._field == "event" or r._field == "processed_ts")',
            # One row per event, with its fields as columns.
            'pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")',
            "group()",
            "filter(fn: (r) => exists r.event)",
        ]
        if pending:
            query.append("filter(fn: (r) => not exists r.processed_ts)")
        query.append('sort(columns: ["_time"])')
        if limit is not None:
            params["_limit"] = limit
            query.append("limit(n: _limit)")

        tables = self.client.query_api().query("\n  |> ".join(query), params=params)
        events = []
        for record in (r for table in tables for r in table.records):
            event = InboxSchema.model_validate_json(record["event"])
            event.processed_ts = record.values.get("processed_ts")
            events.append(event)
        return events

    async def mark_inbox_processed(self, session: WriteApi, events: list[InboxSchema]) -> bool:
        """Add processed_ts to these events' points, in one write. Always True."""
        if events:
            now = datetime.now(UTC).isoformat()
            session.write(
                bucket=self.inbox_bucket,
                org=self.org,
                record=[inbox_point(e).field("processed_ts", now) for e in events],
            )
        return True
