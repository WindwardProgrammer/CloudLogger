"""
graph_mail.py

Email sender over Microsoft Graph (Outlook / Microsoft 365). STUB: not implemented yet.

Notes for the implementation:
- Use Graph's sendMail with an app registration (Mail.Send application permission),
  not SMTP; basic-auth SMTP is being retired for Microsoft 365.
- Map errors to SendStatus: bad recipient -> PERMANENT; 429/503 -> RETRY with the
  Retry-After header; 401/403 (auth/config) -> PERMANENT.
- Graph throttles per mailbox.
"""

from notifier.models import alertEnum
from notifier.senders.sender import SendResult


class GraphMailSender:
    alert_type = alertEnum.ALERT_EMAIL

    def send(self, address: str, payload: dict) -> SendResult:
        # Until this exists, email deliveries are retried and then marked failed.
        raise NotImplementedError("Graph mail sender not implemented")
