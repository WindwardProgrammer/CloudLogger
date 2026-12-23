""" BaseDB object.
 We're starting with SQLite, since it ships with python and i've used it
 routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

"""
from typing import Any

from mqtt_connector.models import EventSchema, SystemSchema


class BaseDB:
    db_name: str = "base_db"

    ### Systems

    async def get_system(self, id: str) -> SystemSchema | None:
        """Get a system by its id. Returns None if the system does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_system called!")

    async def set_system(self, sys: SystemSchema) -> bool:
        """Set a system. Returns True if the system was added, False otherwise."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_system called!")

    ### Outbox table
    # Outbox methods take a backend-specific session (from self.session()) and do not
    # commit; the caller owns the transaction.

    def session(self) -> Any:
        """Open a backend session/transaction handle, usable as a context manager."""
        raise NotImplementedError(f"{self.db_name}: Base Method session called!")

    async def add_new_outbox_event(self, session: Any, event: EventSchema) -> bool:
        """Add an event to the outbox table; the database assigns its id.
        Returns True if the event was added."""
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
