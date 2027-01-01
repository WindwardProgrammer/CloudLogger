""" BaseDB object.
 We're starting with SQLite, since it ships with python and i've used it
 routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

"""
from typing import Any

from notifier.models import ClaimedDelivery, EventSchema, InboxSchema, deliverySchema


class BaseDB:
    db_name: str = "base_db"


    # Inbox table
    # Events recieved from Kafka messages.

    async def add_new_inbox_event(self, session: Any, event: InboxSchema) -> bool:
        """Add an event to the inbox table; the database assigns its id. Caller commits.
        Returns False, adding nothing, if an event with the same source and source_id is
        already stored."""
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

    async def mark_inbox_processed(self, session: Any, ids: list[int]) -> bool:
        """Set processed_ts to now (UTC) on the inbox events with these ids.
        Unknown ids are ignored. Caller commits."""
        raise NotImplementedError(f"{self.db_name}: Base Method mark_inbox_processed called!")

    ### Delivery table
    # One row per (inbox event, channel, recipient): the work the senders pick up.

    async def add_new_delivery(self, session: Any, delivery: deliverySchema) -> bool:
        """Add a delivery; its id is assigned by the database. Caller commits.
        Returns False, adding nothing, if a delivery for the same inbox event, alert
        type and user is already stored."""
        raise NotImplementedError(f"{self.db_name}: Base Method add_new_delivery called!")

    async def get_deliveries(
        self, session: Any, inbox_id: int | None = None
    ) -> list[deliverySchema]:
        """Deliveries, oldest first; only those created from inbox_id if given."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_deliveries called!")

    async def claim_deliveries(
        self, session: Any, limit: int, lease_s: float
    ) -> list[ClaimedDelivery]:
        """Claim up to `limit` due deliveries for sending, oldest due first. Caller commits.

        Due: PENDING or RETRY with next_attempt_ts in the past, or SENDING whose lease
        has expired (its sender died). Claimed rows become SENDING with lease_until
        now + lease_s and attempts + 1. Rows locked by another claimer are skipped.
        Returns each claimed delivery (as it is after the claim) with its inbox event's
        payload, so the sender needs no further reads. Only delivery rows are locked."""
        raise NotImplementedError(f"{self.db_name}: Base Method claim_deliveries called!")

    async def record_delivery_result(
        self,
        session: Any,
        delivery_id: int,
        status: Any,
        next_attempt_ts: Any = None,
    ) -> bool:
        """Set a claimed delivery's outcome (status, and next_attempt_ts for a RETRY).
        Only applies while the delivery is still SENDING; returns False otherwise
        (unknown id, or already recorded). Caller commits."""
        raise NotImplementedError(f"{self.db_name}: Base Method record_delivery_result called!")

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
