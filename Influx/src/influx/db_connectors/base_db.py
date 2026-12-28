""" BaseDB object.
 We're starting with SQLite, since it ships with python and i've used it
 routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

"""
from typing import Any

from influx.models import EventSchema, SystemSchema, UserSchema, InboxSchema


class EventRejectedError(Exception):
    """The database refused an event for good: storing it again would fail the same way."""


class BaseDB:
    db_name: str = "base_db"

    ### In/Outbox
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


    async def add_new_inbox_event(self, session: Any, event: InboxSchema) -> bool:
        """Add an event to the inbox. Storing the same event again must be harmless.
        Returns False if the backend can tell it was already there, otherwise True.
        Raises EventRejectedError if the event can never be stored."""
        raise NotImplementedError(f"{self.db_name}: Base Method add_new_inbox_event called!")

    async def get_inbox_events(
        self,
        session: Any,
        pending: bool = True,
        limit: int | None = 100,
        event_types: list[str] | None = None,
    ) -> list[InboxSchema]:
        """Events in the inbox table, oldest first.
        If pending is True, only returns events that have not been processed yet.
        If event_types is given, only returns events of those types.
        Empty list if no events.
        """
        raise NotImplementedError(f"{self.db_name}: Base Method get_inbox_events called!")

    async def mark_inbox_processed(self, session: Any, events: list[InboxSchema]) -> bool:
        """Set processed_ts to now (UTC) on these inbox events, as returned by
        get_inbox_events. Takes whole events because a backend may need more than the
        id to find one (InfluxDB uses the key and time)."""
        raise NotImplementedError(f"{self.db_name}: Base Method mark_inbox_processed called!")

