"""
render.py

Turns a system alert into the payload for one channel's sender.
"""

from notifier.models import SYSTEM_ALERT, SystemAlertSchema, alertEnum

SMS_MAX_CHARS = 160  # one SMS


def render_payload(event_type: str | None, channel: alertEnum, payload: dict) -> dict:
    """The payload to hand to the channel's sender: {"subject", "body"} for a system alert.

    Alerts on the channel topics (alerts.email, ...) were formatted by the service that
    sent them, so they are returned unchanged.
    """
    if event_type != SYSTEM_ALERT:
        return payload

    alert = SystemAlertSchema.model_validate(payload)
    subject = f"[{alert.severity.upper()}] {alert.title}"
    match channel:
        case alertEnum.ALERT_SMS:
            text = f"[{alert.severity.upper()}] {alert.short or alert.title}"
            if len(text) > SMS_MAX_CHARS:
                text = text[: SMS_MAX_CHARS - 3] + "..."
            return {"subject": subject, "body": text}
        case alertEnum.ALERT_EMAIL:
            return {"subject": subject, "body": alert.body or alert.short or alert.title}
        case _:  # webhooks have no subject, so it goes on the first line
            detail = alert.body or alert.short
            return {"subject": subject, "body": f"{subject}\n{detail}" if detail else subject}
