"""
main.py

Notifier service: dispatcher.
Turns alert events in the inbox into deliveries: one row per recipient, which the
senders (later, a thread pool) pick up and send.

Run as its own process/container:  python -m notifier.main

Per batch, in ONE transaction: read pending alert events (locked, SKIP LOCKED), add
their deliveries, mark the events processed, commit. Either all of that lands or
none of it does, so a crash mid-batch just means the batch is read again; the
deliveries' unique (inbox_id, alert_type, user_id) drops any repeats.

Only alert event types are read. Other inbox events (users.*) stay pending for
whichever handler owns them.
"""

import asyncio
import signal
from datetime import UTC, datetime

from pydantic import ValidationError

from notifier.common import Settings, get_settings, setup_db
from notifier.db_connectors.base_db import BaseDB
from notifier.models import InboxSchema, alertEnum, deliverySchema, statusEnum

ALERT_TYPES: list[str] = [a.value for a in alertEnum]


def build_deliveries(event: InboxSchema) -> list[deliverySchema] | None:
    """The deliveries for one alert event: one per id in payload["id"].

    Returns None for an event that can't become deliveries (not an alert type, no
    payload, "id" missing or not a non-empty list of strings).
    """
    if event.event_type not in ALERT_TYPES:
        print(f"Inbox event {event.id} is not an alert: {event.event_type!r}")
        return None

    if event.payload is None:
        print(f"Alert {event.id} has no payload")
        return None

    user_ids = event.payload.get("id")
    # A bare string would be iterated character by character, so require a list.
    if not isinstance(user_ids, list) or not user_ids:
        print(f"Alert {event.id} has no recipient list in payload['id']: {user_ids!r}")
        return None

    now = datetime.now(tz=UTC)
    try:
        return [
            deliverySchema(
                alert_type=alertEnum(event.event_type),
                inbox_id=event.id,
                user_id=user_id,
                next_attempt_ts=now,  # due immediately
                lease_until=now,  # already expired: no sender holds it
                status=statusEnum.PENDING,
            )
            for user_id in user_ids
        ]
    except ValidationError as e:  # e.g. a non-string id
        print(f"Alert {event.id} has an invalid recipient: {e}")
        return None


async def dispatch_batch(db: BaseDB, settings: Settings) -> int:
    """Turn one batch of pending alert events into deliveries.

    Returns the number of inbox events handled (0 when there was nothing to do).
    Invalid events are logged and marked processed too: they would never succeed,
    and leaving them pending would re-read them forever.
    Database errors propagate; nothing from the batch is committed.
    """
    with db.session() as session:
        events = await db.get_inbox_events(
            session,
            pending=True,
            limit=settings.dispatch_batch_size,
            event_types=ALERT_TYPES,
        )
        if not events:
            return 0

        for event in events:
            deliveries = build_deliveries(event)
            if deliveries is None:
                # TODO: publish to the DeadLetters topic.
                print(f"Skipping invalid alert {event.id}")
                continue

            added = 0
            for delivery in deliveries:
                added += await db.add_new_delivery(session, delivery)
            print(f"Alert {event.id} ({event.event_type}): {added} deliveries added")

        await db.mark_inbox_processed(session, [e.id for e in events])
        session.commit()

    return len(events)


async def main() -> None:
    settings = get_settings()
    db: BaseDB = setup_db(settings)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows dev boxes; the container is Linux.
            pass

    async def wait(seconds: float) -> None:
        """Sleep, but wake early on shutdown."""
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except TimeoutError:
            pass

    while not stop.is_set():
        try:
            handled = await dispatch_batch(db, settings)
        except Exception as e:  # noqa: BLE001 # DB down etc.: keep the dispatcher alive.
            print(f"Dispatch failed, retrying in {settings.dispatch_retry_backoff_s}s: {e!r}")
            await wait(settings.dispatch_retry_backoff_s)
            continue

        if handled == 0:
            await wait(settings.dispatch_poll_interval_s)
        # A full or partial batch: go straight back for more.


if __name__ == "__main__":
    asyncio.run(main())
