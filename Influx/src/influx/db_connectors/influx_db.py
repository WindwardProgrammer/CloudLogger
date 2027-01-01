"""
influx_db.py

DB driver for the influx stack (InfluxDB 2.x). Does not use SQLAlchemy.

Data layout, one point per systems.data message:
    measurement  system_data
    tag     system_id
    fields  one float per sensor: sensor_name = value
    time    see point_time()

Writing a point with the same measurement, tags and time overwrites it, so storing a
redelivered message again changes nothing. No inbox or dedup table is needed.
"""

import asyncio
from datetime import UTC, datetime, timedelta

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.rest import ApiException

from influx.db_connectors.base_db import BaseDB, ReadingRejectedError
from influx.models import SystemDataMessage, SystemReading

MEASUREMENT = "system_data"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Bad line protocol, too large, unprocessable (e.g. older than the bucket's retention).
# Other errors (401, 404, 429, 5xx) are about the server or our config: worth retrying.
REJECTED_STATUSES = {400, 413, 422}

# range() leaves out points at exactly `stop`. last() comes straight after the filters, so
# InfluxDB can look the point up instead of reading the system's whole history.
PREVIOUS_VALUE_QUERY = """
from(bucket: bucket_name)
  |> range(start: 0, stop: time(v: stop_ns))
  |> filter(fn: (r) => r._measurement == measurement)
  |> filter(fn: (r) => r.system_id == system)
  |> filter(fn: (r) => r._field == sensor)
  |> last()
"""


def point_time(message: SystemDataMessage) -> int:
    """The message's point time in ns: received_ts, plus 0-999 ns taken from dedup_id.

    received_ts only has microseconds, so two messages from one system could share it and
    overwrite each other. The extra digits make that very unlikely without a dedup_id tag,
    which would create a new series per message. A message always gets the same time.
    """
    microseconds = (message.received_ts - EPOCH) // timedelta(microseconds=1)
    return microseconds * 1000 + message.dedup_id.int % 1000


class InfluxDB(BaseDB):
    db_name: str = "InfluxDB"

    def __init__(self, url: str, token: str, org: str, bucket: str):
        self.org = org
        self.bucket = bucket
        # Doesn't connect yet; the first request does.
        self.client = InfluxDBClient(url=url, token=token, org=org)
        # SYNCHRONOUS: write() returns once InfluxDB has the data, and raises if it doesn't.
        self.write_api = self.client.write_api(write_options=SYNCHRONOUS)
        self.query_api = self.client.query_api()

    async def write_reading(self, reading: SystemReading) -> None:
        point = (
            Point(MEASUREMENT)
            .tag("system_id", reading.system_id)
            .time(point_time(reading.message), WritePrecision.NS)
        )
        for sensor, value in reading.message.data.items():
            point.field(sensor, value)

        try:
            self.write_api.write(bucket=self.bucket, org=self.org, record=point)
        except ApiException as e:
            if e.status in REJECTED_STATUSES:
                raise ReadingRejectedError(f"InfluxDB refused it: {e.body}") from e
            raise

    async def previous_value(self, reading: SystemReading, sensor: str) -> float | None:
        # Sent as parameters, not pasted into the query: names can contain quotes.
        params = {
            "bucket_name": self.bucket,
            "stop_ns": point_time(reading.message),
            "measurement": MEASUREMENT,
            "system": reading.system_id,
            "sensor": sensor,
        }
        tables = await asyncio.to_thread(
            self.query_api.query, PREVIOUS_VALUE_QUERY, org=self.org, params=params
        )
        for table in tables:
            for record in table.records:
                return record.get_value()
        return None
