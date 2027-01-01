"""
test_legacy_system_hook.py

Tests for the fault alerts of legacy systems. No kafka or InfluxDB needed.
"""

import json

import pytest
from confluent_kafka import KafkaError, KafkaException

from influx.consumer import process_message
from influx.test_consumer import (
    SETTINGS,
    FakeMessage,
    FakeProducer,
    FakeRegistry,
    make_db,
    make_value,
)


@pytest.fixture
def send(monkeypatch):
    """Process one message with this data. The fault codes are kept between calls."""
    db, _ = make_db(monkeypatch)
    fault_codes: dict[str, float] = {}

    async def _send(data: dict, producer: FakeProducer, system: bytes = b"sys-001") -> list[dict]:
        """Returns the alerts that this message sent."""
        before = len(producer.sent)
        message = FakeMessage(make_value(data=data), key=system)
        await process_message(db, FakeRegistry(), producer, message, SETTINGS, fault_codes)  # type: ignore[arg-type]
        return [json.loads(sent.value) for sent in producer.sent[before:]]

    return _send


@pytest.mark.asyncio
async def test_alerts_only_on_change(send):
    producer = FakeProducer()
    titles = [
        [alert["title"] for alert in await send({"Fault": code}, producer)]
        for code in (0, 1, 1, 2, 2, 0, 0, 2)
    ]
    assert titles == [
        [],
        ["sys-001 fault code 1"],
        [],
        ["sys-001 fault code 2"],
        [],
        ["sys-001 fault code 2 cleared"],
        [],
        ["sys-001 fault code 2"],
    ]


@pytest.mark.asyncio
async def test_alert_contents(send):
    producer = FakeProducer()
    await send({"Fault": 1}, producer)
    [changed] = await send({"Fault": 2}, producer)
    [cleared] = await send({"Fault": 0}, producer)

    text = "sys-001 fault code 2 at 2026-01-03 12:00:00 UTC (was fault code 1)"
    assert changed == {
        "system_id": "sys-001",
        "severity": "critical",
        "title": "sys-001 fault code 2",
        "short": text,
        "body": text,
    }
    assert cleared["severity"] == "info"
    assert cleared["body"] == "sys-001 fault code 2 cleared at 2026-01-03 12:00:00 UTC"

    sent = producer.sent[0]
    assert (sent.topic, sent.headers) == ("alerts.system", {"source": "influx"})
    assert 0 <= int(sent.key) < 2**63  # the notifier refuses anything else


@pytest.mark.asyncio
async def test_systems_are_separate(send):
    producer = FakeProducer()
    assert len(await send({"Fault": 1}, producer, b"sys-001")) == 1
    assert len(await send({"Fault": 1}, producer, b"sys-002")) == 1
    assert await send({"Fault": 1}, producer, b"sys-001") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("data", [{"temp": 1}, {"temp": 1, "Fault": None}, {"Fault": -1}])
async def test_no_usable_code_keeps_the_last_one(send, data):
    producer = FakeProducer()
    await send({"Fault": 1}, producer)
    assert await send(data, producer) == []
    assert await send({"Fault": 1}, producer) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "broken, error",
    [
        (FakeProducer(error=KafkaError(KafkaError._MSG_TIMED_OUT)), KafkaException),
        (FakeProducer(reports=False), RuntimeError),
    ],
)
async def test_undelivered_alert_is_sent_again(send, broken, error):
    with pytest.raises(error):
        await send({"Fault": 1}, broken)
    assert len(await send({"Fault": 1}, FakeProducer())) == 1
