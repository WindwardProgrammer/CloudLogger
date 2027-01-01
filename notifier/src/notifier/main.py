"""
main.py

Notifier service: dispatcher + sender pool, in one process.
- Dispatcher: turns alert events in the inbox into deliveries, one row per recipient.
  Events on a channel topic (alerts.email, ...) list their recipients. For alerts.system
  events, the user DB's API says who to alert and where.
- Senders: a thread pool that claims due deliveries and sends them
  (see senders/sender.py for the claim -> send -> record steps).
Both run as loops on this process's event loop and meet only through the database,
so the senders can move to their own container later without code changes.

Run as its own process/container:  python -m notifier.main

Per batch, in ONE transaction: read pending alert events (locked, SKIP LOCKED), add
their deliveries, mark the events processed, commit. Either all of that lands or
none of it does, so a crash mid-batch just means the batch is read again; the
deliveries' unique (inbox_id, alert_type, user_id) drops any repeats.
If the user DB can't answer, only the system alerts that need it stay pending.

Only alert event types are read. Other inbox events (users.*) stay pending for
whichever handler owns them.
"""

import asyncio
import signal
from datetime import UTC, datetime

import httpx
from pydantic import ValidationError

from notifier.common import Settings, get_settings, setup_db
from notifier.db_connectors.base_db import BaseDB
from notifier.models import (
    SYSTEM_ALERT,
    InboxSchema,
    SystemAlertSchema,
    alertEnum,
    deliverySchema,
    statusEnum,
)
from notifier.senders.graph_mail import GraphMailSender
from notifier.senders.sender import Sender, SenderPool
from notifier.senders.twilio import TwilioSender
from notifier.senders.webhook import WebhookSender
from notifier.user_directory import UserDirectory

ALERT_TYPES: list[str] = [a.value for a in alertEnum]


def new_delivery(event: InboxSchema, channel: alertEnum, address: str) -> deliverySchema:
    """A delivery that is due immediately."""
    assert event.id is not None, "inbox events come from the database"
    now = datetime.now(tz=UTC)
    return deliverySchema(
        alert_type=channel,
        inbox_id=event.id,
        user_id=address,
        next_attempt_ts=now,
        lease_until=now,  # already expired: no sender holds it
        status=statusEnum.PENDING,
    )


def build_deliveries(event: InboxSchema) -> list[deliverySchema] | None:
    """The deliveries for one channel topic event: one per id in payload["id"].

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
    if not isinstance(user_ids, list) or not user_ids:
        print(f"Alert {event.id} has no recipient list in payload['id']: {user_ids!r}")
        return None

    try:
        return [new_delivery(event, alertEnum(event.event_type), user_id) for user_id in user_ids]
    except ValidationError as e:  # e.g. a non-string id
        print(f"Alert {event.id} has an invalid recipient: {e}")
        return None


async def build_system_deliveries(
    event: InboxSchema, directory: UserDirectory
) -> list[deliverySchema] | None:
    """The deliveries for one alerts.system event: one per address registered by the people
    who get alerts for the system. Empty if there are none.

    Returns None for an event that can't become deliveries (invalid payload, or a system
    that isn't registered). Raises if the user DB can't answer; see UserDirectory.
    """
    try:
        alert = SystemAlertSchema.model_validate(event.payload)
    except ValidationError as e:
        print(f"Alert {event.id} is not a valid system alert: {e}")
        return None

    recipients = await directory.recipients(alert.system_id)
    if recipients is None:
        print(f"Alert {event.id} is for an unknown system: {alert.system_id!r}")
        return None
    if not recipients:
        print(f"Alert {event.id}: nobody gets alerts for system {alert.system_id!r}")
    return [new_delivery(event, channel, address) for channel, address in recipients]


async def dispatch_batch(db: BaseDB, settings: Settings, directory: UserDirectory) -> int:
    """Turn one batch of pending alert events into deliveries.

    Returns the number of inbox events handled (0 when there was nothing to do).
    System alerts whose recipients can't be looked up stay pending, without holding up
    the rest of the batch. Raises if that leaves nothing handled, so the caller backs off.
    Invalid events are logged and marked processed too: they would never succeed,
    and leaving them pending would re-read them forever.
    Database errors propagate; nothing from the batch is committed.
    """
    with db.session() as session:
        events = await db.get_inbox_events(
            session,
            pending=True,
            limit=settings.dispatch_batch_size,
            event_types=[*ALERT_TYPES, SYSTEM_ALERT],
        )
        if not events:
            return 0

        handled: list[int] = []
        unreachable = False
        for event in events:
            if event.event_type != SYSTEM_ALERT:
                deliveries = build_deliveries(event)
            elif unreachable:  # don't wait for the timeout once per alert
                continue
            else:
                try:
                    deliveries = await build_system_deliveries(event, directory)
                except (httpx.TransportError, RuntimeError) as e:
                    print(f"Alert {event.id} stays pending, recipient lookup failed: {e!r}")
                    unreachable = isinstance(e, httpx.TransportError)
                    continue

            handled.append(event.id)
            if deliveries is None:
                # TODO: publish to the DeadLetters topic.
                print(f"Skipping invalid alert {event.id}")
                continue

            added = 0
            for delivery in deliveries:
                added += await db.add_new_delivery(session, delivery)
            print(f"Alert {event.id} ({event.event_type}): {added} deliveries added")

        if not handled:
            raise RuntimeError(f"{len(events)} system alerts are waiting for the user DB")
        await db.mark_inbox_processed(session, handled)
        session.commit()

    return len(handled)


def build_senders(settings: Settings) -> dict[alertEnum, Sender]:
    """One driver per channel."""
    senders: list[Sender] = [
        WebhookSender(timeout_s=settings.webhook_timeout_s),
        TwilioSender(),  # stub
        GraphMailSender(),  # stub
    ]
    return {s.alert_type: s for s in senders}


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    """Sleep, but wake early on shutdown."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def dispatch_loop(
    db: BaseDB, settings: Settings, directory: UserDirectory, stop: asyncio.Event
) -> None:
    while not stop.is_set():
        try:
            handled = await dispatch_batch(db, settings, directory)
        except Exception as e:  # noqa: BLE001 # DB or user DB down etc.: keep the dispatcher alive.
            print(f"Dispatch failed, retrying in {settings.dispatch_retry_backoff_s}s: {e!r}")
            await wait_or_stop(stop, settings.dispatch_retry_backoff_s)
            continue

        if handled == 0:
            await wait_or_stop(stop, settings.dispatch_poll_interval_s)
        # A full or partial batch: go straight back for more.


async def sender_loop(pool: SenderPool, settings: Settings, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            started = await pool.claim_and_submit()
        except Exception as e:  # noqa: BLE001 # DB down etc.: keep claiming.
            print(f"Claiming deliveries failed, retrying in {settings.dispatch_retry_backoff_s}s: {e!r}")
            await wait_or_stop(stop, settings.dispatch_retry_backoff_s)
            continue

        if started == 0:  # nothing due, or every worker busy
            await wait_or_stop(stop, settings.sender_claim_interval_s)


async def main() -> None:
    settings = get_settings()
    db: BaseDB = setup_db(settings)
    pool = SenderPool(db, build_senders(settings), settings)
    directory = UserDirectory(
        settings.user_db_url, settings.recipient_cache_ttl_s, settings.user_db_timeout_s
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows dev boxes; the container is Linux.
            pass

    try:
        await asyncio.gather(
            dispatch_loop(db, settings, directory, stop),
            sender_loop(pool, settings, stop),
        )
    finally:
        # Let in-flight sends finish and record, so they aren't sent again after a
        # restart. Off the event loop so the wait doesn't block it.
        await asyncio.to_thread(pool.shutdown, True)
        await directory.close()


if __name__ == "__main__":
    asyncio.run(main())
