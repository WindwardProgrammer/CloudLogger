"""
sender.py

The sender pool: claims due deliveries and sends them on a thread pool.

Per delivery (the lease pattern):
1. Claim (claimer, one short transaction): due rows become SENDING with a lease
   (lease_until) and attempts + 1. Only as many as there are free workers.
2. Send (worker thread, no transaction open): the channel's Sender makes the call.
3. Record (worker thread, one short transaction): SENT, RETRY with a backoff, or
   FAILURE_PERMANENT. Only applied while the row is still SENDING.
If a worker dies between 1 and 3, the lease runs out and the delivery is claimed again,
so a crash after a successful send can send that alert twice. Keep sender_lease_s well
above the drivers' timeouts, or a slow send can be claimed (and sent) a second time.
"""

import asyncio
import random
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum, auto
from typing import Protocol

from notifier.common import Settings
from notifier.db_connectors.base_db import BaseDB
from notifier.models import ClaimedDelivery, alertEnum, statusEnum
from notifier.render import render_payload


class SendStatus(Enum):
    SENT = auto()
    RETRY = auto()  # temporary: 429, 5xx, timeout, network error
    PERMANENT = auto()  # will never work: bad address, 400/401/403/404, bad payload


@dataclass(frozen=True)
class SendResult:
    status: SendStatus
    detail: str = ""
    retry_after_s: float | None = None  # the provider's Retry-After, if it sent one


class Sender(Protocol):
    """One channel's driver. Implementations must be safe to call from several threads."""

    alert_type: alertEnum

    def send(self, address: str, payload: dict) -> SendResult:
        """Send one alert. `address` is the delivery's user_id (phone number, email
        address, webhook URL); `payload` has the text in "body", and may have a "subject".
        Should return a SendResult rather than raise; an exception counts as RETRY."""
        ...


def retry_delay(attempts: int, settings: Settings, retry_after_s: float | None = None) -> float:
    """Seconds to wait before the next attempt, after `attempts` attempts so far.

    Exponential (base, 2x base, 4x base, ...) capped at sender_backoff_max_s, with
    jitter so deliveries that failed together don't all retry together. Never
    sooner than the provider's Retry-After.
    """
    delay = min(settings.sender_backoff_base_s * 2 ** max(attempts - 1, 0),
                settings.sender_backoff_max_s)
    delay = delay / 2 + random.uniform(0, delay / 2)
    if retry_after_s is not None:
        delay = max(delay, retry_after_s)
    return delay


def outcome(
    result: SendResult, attempts: int, settings: Settings
) -> tuple[statusEnum, datetime | None]:
    """The status to record for a send result, and the next attempt time for a RETRY."""
    match result.status:
        case SendStatus.SENT:
            return statusEnum.SENT, None
        case SendStatus.PERMANENT:
            return statusEnum.FAILURE_PERMANENT, None
        case SendStatus.RETRY if attempts >= settings.sender_max_attempts:
            return statusEnum.FAILURE_PERMANENT, None
        case SendStatus.RETRY:
            delay = retry_delay(attempts, settings, result.retry_after_s)
            return statusEnum.RETRY, datetime.now(UTC) + timedelta(seconds=delay)


async def deliver_one(
    db: BaseDB, sender: Sender | None, claimed: ClaimedDelivery, settings: Settings
) -> statusEnum:
    """Send one claimed delivery and record the outcome. Returns the recorded status.

    Runs on a worker thread. The claim already carries the payload, so the only DB
    access here is recording the result. Database errors propagate: the delivery then
    stays SENDING until its lease runs out, and is claimed again.
    """
    delivery = claimed.delivery
    assert delivery.id is not None, "claimed deliveries come from the database"

    if sender is None:
        result = SendResult(SendStatus.PERMANENT, f"no sender for {delivery.alert_type}")
    elif claimed.payload is None:
        result = SendResult(SendStatus.PERMANENT, f"inbox event {delivery.inbox_id} has no payload")
    else:
        try:
            payload = render_payload(claimed.event_type, delivery.alert_type, claimed.payload)
            result = sender.send(delivery.user_id, payload)
        except Exception as e:  # noqa: BLE001 # a driver bug must not lose the delivery
            result = SendResult(SendStatus.RETRY, f"sender raised {e!r}")

    status, next_attempt_ts = outcome(result, delivery.attempts, settings)

    with db.session() as session:
        recorded = await db.record_delivery_result(session, delivery.id, status, next_attempt_ts)
        session.commit()

    if not recorded:
        # The lease ran out mid-send and another claim took it over (or recorded it).
        print(f"Delivery {delivery.id}: result {status} not recorded; it was no longer SENDING")
    else:
        print(
            f"Delivery {delivery.id} ({delivery.alert_type}, attempt {delivery.attempts}): "
            f"{status}{f' - {result.detail}' if result.detail else ''}"
        )
    return status


class SenderPool:
    """A thread pool of workers plus the claim step that feeds it.

    claim_and_submit() is called from the main (asyncio) thread; each worker runs
    deliver_one for one delivery. The DB interface is async-signatured but blocking,
    so each worker runs its delivery in its own short event loop (asyncio.run).
    """

    def __init__(self, db: BaseDB, senders: dict[alertEnum, Sender], settings: Settings):
        self.db = db
        self.senders = senders
        self.settings = settings
        self.executor = ThreadPoolExecutor(
            max_workers=settings.sender_workers, thread_name_prefix="sender"
        )
        self._in_flight: set[Future] = set()
        self._lock = threading.Lock()  # _in_flight is changed from worker threads

    @property
    def in_flight(self) -> int:
        with self._lock:
            return len(self._in_flight)

    async def claim_and_submit(self) -> int:
        """Claim as many due deliveries as there are idle workers, and start them.
        Returns the number started. Database errors propagate (nothing is claimed)."""
        free = self.settings.sender_workers - self.in_flight
        if free <= 0:
            return 0

        with self.db.session() as session:
            claimed = await self.db.claim_deliveries(
                session, limit=free, lease_s=self.settings.sender_lease_s
            )
            session.commit()

        for item in claimed:
            future = self.executor.submit(self._run, item)
            with self._lock:
                self._in_flight.add(future)
            future.add_done_callback(self._done)
        return len(claimed)

    def _run(self, claimed: ClaimedDelivery) -> statusEnum:
        sender = self.senders.get(claimed.delivery.alert_type)
        return asyncio.run(deliver_one(self.db, sender, claimed, self.settings))

    def _done(self, future: Future) -> None:
        with self._lock:
            self._in_flight.discard(future)
        if (e := future.exception()) is not None:
            print(f"Sender worker failed (delivery is retried when its lease expires): {e!r}")

    def shutdown(self, wait: bool = True) -> None:
        """Stop the workers. With wait, in-flight sends finish and record first."""
        self.executor.shutdown(wait=wait)
