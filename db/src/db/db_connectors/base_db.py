""" BaseDB object.
 We're starting with SQLite, since it ships with python and i've used it
 routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

"""
from typing import Any

from db.models import AlertTypeSchema, EventSchema, SystemSchema, UserSchema


class BaseDB:
    db_name: str = "base_db"

    ### Users

    async def get_user(self, id: int) -> UserSchema | None:
        """Get a user by their id. Returns None if the user does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_user called!")

    async def set_user(self, user: UserSchema) -> UserSchema:
        """Create a user. The backend assigns the id (any id on `user` is ignored,
        and so are registered_alerts; add those with set_alert).
        Returns the stored user, including its new id."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

    async def set_alert(self, alert: AlertTypeSchema) -> bool:
        """Register an alert for a user. Registering the same one again changes nothing.
        Returns False if the user does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_alert called!")

    ### Systems

    async def get_system(self, id: str) -> SystemSchema | None:
        """Get a system by its id. Returns None if the system does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_system called!")

    async def set_system(self, sys: SystemSchema) -> bool:
        """Set a system. Returns True if the system was added, False otherwise."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_system called!")

    ### WorksOn (user <-> system relation)

    async def set_works_on(
        self, user_id: int, sys_id: str, notifications_enabled: bool = True
    ) -> bool:
        """Link a user to a system, or update notifications_enabled if already linked.
        Returns False if either side does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_works_on called!")

    async def get_user_systems(self, user: UserSchema) -> list[SystemSchema] | None:
        """All systems a user works on. None if the user does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_user_systems called!")

    async def get_system_engineers(self, sys: SystemSchema) -> list[UserSchema] | None:
        """All users working on a system. None if the system does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_system_engineers called!")

    async def get_system_recipients(self, sys_id: str) -> list[AlertTypeSchema] | None:
        """The registered alerts of every user who works on a system and has notifications
        enabled for it. None if the system does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_system_recipients called!")


    ### Outbox table
    # Outbox methods take a backend-specific session (from self.session()) and do not
    # commit; the caller owns the transaction.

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
