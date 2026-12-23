"""
outbox_writer.py

The writer thread: takes parsed MQTT messages off the buffer, writes them to the
outbox in batches, and only then acknowledges them to the broker.

Per batch: wait up to writer_flush_interval_s to collect up to writer_batch_size
messages, insert them all in ONE transaction, commit, then ack each one (manual_ack).
- Write fails (DB down): back off and retry the same batch. Nothing is acked, so the
  buffer fills, on_message blocks, and the broker holds new messages for us.
- Shutdown: the buffer is drained before the thread exits. A batch that still can't
  be written is left unacked; the broker resends it on our next connection.
A crash after the commit but before the acks means the broker resends those messages,
so the outbox can get duplicates (at-least-once).
"""

import asyncio
import threading
from dataclasses import dataclass
from queue import Empty, Queue
from time import monotonic
from typing import Protocol

from mqtt_connector.common import Settings
from mqtt_connector.db_connectors.base_db import BaseDB
from mqtt_connector.models import EventSchema


@dataclass(frozen=True)
class PendingMessage:
    """A parsed message waiting to be written, and what's needed to ack it afterwards."""

    event: EventSchema
    mid: int  # MQTT packet id, for client.ack
    qos: int


class Acker(Protocol):
    """The part of paho's Client the writer uses."""

    def ack(self, mid: int, qos: int) -> object: ...


async def write_events(db: BaseDB, events: list[EventSchema]) -> None:
    """Insert these events into the outbox in one transaction. Errors propagate."""
    with db.session() as session:
        for event in events:
            await db.add_new_outbox_event(session, event)
        session.commit()


class OutboxWriter(threading.Thread):
    def __init__(
        self,
        db: BaseDB,
        client: Acker,
        buffer: Queue[PendingMessage],
        settings: Settings,
        stop: threading.Event,
    ):
        super().__init__(name="outbox-writer", daemon=True)
        self.db = db
        self.client = client
        self.buffer = buffer
        self.settings = settings
        self.stop = stop
        self.written = 0  # messages committed and acked; for logs and tests

    def run(self) -> None:
        # Keep going after stop until the buffer is empty, so nothing parsed is dropped.
        while not (self.stop.is_set() and self.buffer.empty()):
            batch = self.take_batch()
            if batch:
                self.write_and_ack(batch)

    def take_batch(self) -> list[PendingMessage]:
        """Up to writer_batch_size messages, waiting at most writer_flush_interval_s
        in total. Empty if nothing arrived."""
        interval = self.settings.writer_flush_interval_s
        try:
            batch = [self.buffer.get(timeout=interval)]
        except Empty:
            return []
        deadline = monotonic() + interval
        while len(batch) < self.settings.writer_batch_size:
            remaining = deadline - monotonic()
            if remaining <= 0:
                break
            try:
                batch.append(self.buffer.get(timeout=remaining))
            except Empty:
                break
        return batch

    def write_and_ack(self, batch: list[PendingMessage]) -> bool:
        """Write the batch, retrying until it succeeds, then ack every message in it.
        Returns False if shutdown came first; the batch is then left unacked."""
        while True:
            try:
                # The DB interface is async-signatured but blocking; this thread has
                # no event loop, so run each write in a short one of its own.
                asyncio.run(write_events(self.db, [m.event for m in batch]))
                break
            except Exception as e:  # noqa: BLE001 # DB down etc.: retry, don't drop.
                if self.stop.is_set():
                    print(
                        f"Outbox write failed during shutdown; {len(batch)} messages left "
                        f"unacked for the broker to resend: {e!r}"
                    )
                    return False
                print(
                    f"Outbox write failed, retrying {len(batch)} messages in "
                    f"{self.settings.writer_retry_backoff_s}s: {e!r}"
                )
                self.stop.wait(self.settings.writer_retry_backoff_s)

        # Only now are the messages safe: tell the broker it can forget them.
        for message in batch:
            self.client.ack(message.mid, message.qos)
        self.written += len(batch)
        return True
