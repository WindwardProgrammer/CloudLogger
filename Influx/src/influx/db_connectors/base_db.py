""" BaseDB object.
 We're starting with SQLite, since it ships with python and i've used it
 routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

"""
from typing import Any

from influx.models import EventSchema, SystemReading


class ReadingRejectedError(Exception):
    """The database refused a reading for good: storing it again would fail the same way."""


class BaseDB:
    db_name: str = "base_db"

    ### Outbox
    def session(self) -> Any:
        """Open a backend session/transaction handle, usable as a context manager."""
        raise NotImplementedError(f"{self.db_name}: Base Method session called!")

    async def add_new_outbox_event(self, session: Any, event: EventSchema) -> bool:
        """Add an event to the outbox table. Returns True if the event was added."""
        raise NotImplementedError(f"{self.db_name}: Base Method add_new_outbox_event called!")

    async def get_outbox_events(
        self, session: Any, pending: bool = True, limit: int | None = 100
    ) -> list[EventSchema]:
        """Events in the outbox table, oldest first.
        If pending is True, only returns events that have not been sent to kafka yet.
        Empty list if no events.
        """
        raise NotImplementedError(f"{self.db_name}: Base Method get_outbox_events called!")

    async def update_outbox_event(self, session: Any, event: EventSchema) -> bool:
        """Write the event's published_ts. Returns False if the event does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method update_outbox_event called!")

    ### System data
    async def write_reading(self, reading: SystemReading) -> None:
        """Store one message's readings. Storing the same message again must be harmless.
        Raises ReadingRejectedError if it can never be stored."""
        raise NotImplementedError(f"{self.db_name}: Base Method write_reading called!")

    async def previous_value(self, reading: SystemReading, sensor: str) -> float | None:
        """The system's last stored value of `sensor` from before this reading, or None if
        there is none. The reading itself doesn't count, even if it is already stored."""
        raise NotImplementedError(f"{self.db_name}: Base Method previous_value called!")
