"""
twilio.py

SMS sender over Twilio. STUB: not implemented yet.

Notes for the implementation:
- The Twilio SDK is synchronous, which suits the thread pool.
- Map errors to SendStatus: invalid/unreachable number -> PERMANENT;
  429 and 5xx -> RETRY (pass Retry-After along if present).
- Twilio limits throughput per sending number (US long codes ~1 msg/s).
"""

from notifier.models import alertEnum
from notifier.senders.sender import SendResult


class TwilioSender:
    alert_type = alertEnum.ALERT_SMS

    def send(self, address: str, payload: dict) -> SendResult:
        # Until this exists, SMS deliveries are retried and then marked failed.
        raise NotImplementedError("Twilio sender not implemented")
