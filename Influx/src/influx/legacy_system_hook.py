# Legacy_system_hook.py

# Old style reformers pass their fault in, but don't publish a separate event message.

# For backwards compatibility, we parse the fault # out of the reading (if it exists) and
# generate an alerts.system message when it changes.

from confluent_kafka import KafkaError, KafkaException, Producer

from influx.models import SystemAlertSchema, SystemReading, severityEnum

# hooks fire after validation steps

ALERT_TOPIC = "alerts.system"
FAULT_KEY = "Fault"  # case-sensitive


def fault_alert(reading: SystemReading, previous: float, current: float) -> SystemAlertSchema:
    """The alert for a fault code that went from `previous` to `current` (0 = no fault)."""
    system_id = reading.system_id
    when = f"{reading.message.received_ts:%Y-%m-%d %H:%M:%S} UTC"
    # Readings are floats; show 12.0 as 12.
    old, new = (int(c) if c.is_integer() else c for c in (previous, current))

    if current == 0:
        severity = severityEnum.INFO
        title = f"{system_id} fault code {old} cleared"
        text = f"{title} at {when}"
    else:
        severity = severityEnum.CRITICAL
        title = f"{system_id} fault code {new}"
        text = f"{title} at {when}"
        if previous:
            text += f" (was fault code {old})"
    return SystemAlertSchema(
        system_id=system_id, severity=severity, title=title, short=text, body=text
    )


def legacy_system_check_fault(
    producer: Producer,
    reading: SystemReading,
    fault_codes: dict[str, float],
    timeout_s: float,
) -> None:
    """Generate an alert for legacy systems, based on their Fault key. 

    fault_codes is a in-memory buffer of the last seen fault codes per system. 

    timeout_s is the producer's message.timeout.ms, in seconds. Raises if kafka doesn't
    confirm the alert; fault_codes is then unchanged, so a retry sends it again.
    """
    current = reading.message.data.get(FAULT_KEY)
    if current is None or current < 0:
        return  # no (usable) fault code: keep the last one

    previous = fault_codes.get(reading.system_id, 0.0)
    if current == previous:
        return

    alert = fault_alert(reading, previous, current)
    results: list[KafkaError | None] = []
    producer.produce(
        ALERT_TOPIC,
        # The notifier needs a 64-bit integer. Taken from dedup_id, so that it is the same
        # on a redelivery and the notifier drops the repeat.
        key=str(reading.message.dedup_id.int >> 65),
        value=alert.model_dump_json(),
        headers={"source": "influx"},
        on_delivery=lambda err, _: results.append(err),
    )
    # Kafka gives up on the message after timeout_s and reports that, so wait a little
    # longer than that for the report.
    producer.flush(timeout_s + 5)
    if not results:
        raise RuntimeError("kafka did not confirm the fault alert in time")
    if results[0] is not None:
        raise KafkaException(results[0])

    fault_codes[reading.system_id] = current
    print(f"Sent alert: {alert.short}")
