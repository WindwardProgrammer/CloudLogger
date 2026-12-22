"""
webhook.py

Webhook sender: POSTs the alert's payload["body"] as JSON to the delivery's URL
(its user_id). The JSON shape depends on the service:
- Discord (discord.com, discordapp.com): {"content": body}, cut to Discord's 2000 chars.
- Teams Workflows (*.logic.azure.com, *.powerplatform.com): a message with an
  Adaptive Card. (The old Office 365 connector webhooks are retired.)
- Anything else, including Slack: {"text": body}.

Security: these URLs come from users, so this POSTs to hosts we don't choose. Only
https is allowed and redirects are not followed. It does NOT block private/internal
addresses (SSRF); do that before taking webhook URLs from untrusted users.
"""

import json
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from notifier.models import alertEnum
from notifier.senders.sender import SendResult, SendStatus

DISCORD_MAX_CHARS = 2000


class _NoRedirects(HTTPRedirectHandler):
    """Turn redirects into errors: a redirected POST would be resent as a GET, or to
    a host the user didn't give."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _host_matches(host: str, domain: str) -> bool:
    return host == domain or host.endswith("." + domain)


def format_body(host: str, body: str) -> dict:
    """The JSON to POST for this webhook host."""
    if _host_matches(host, "discord.com") or _host_matches(host, "discordapp.com"):
        return {"content": body[:DISCORD_MAX_CHARS]}
    if _host_matches(host, "logic.azure.com") or _host_matches(host, "powerplatform.com"):
        return {
            "type": "message",
            "attachments": [
                {
                    "contentType": "application/vnd.microsoft.card.adaptive",
                    "content": {
                        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                        "type": "AdaptiveCard",
                        "version": "1.4",
                        "body": [{"type": "TextBlock", "text": body, "wrap": True}],
                    },
                }
            ],
        }
    return {"text": body}


def classify_status(code: int, retry_after: str | None = None) -> SendResult:
    """The SendResult for an HTTP status code."""
    if 200 <= code < 300:
        return SendResult(SendStatus.SENT)
    if code in (408, 429) or code >= 500:
        return SendResult(SendStatus.RETRY, f"HTTP {code}", _parse_retry_after(retry_after))
    # 3xx (redirects aren't followed) and other 4xx: the URL or payload is wrong.
    return SendResult(SendStatus.PERMANENT, f"HTTP {code}")


def _parse_retry_after(value: str | None) -> float | None:
    """Retry-After in seconds. The HTTP-date form is ignored (normal backoff applies)."""
    if value is None:
        return None
    try:
        return max(float(value), 0.0)
    except ValueError:
        return None


class WebhookSender:
    alert_type = alertEnum.ALERT_WEBHOOK

    def __init__(self, timeout_s: float = 10.0, allow_http: bool = False):
        # allow_http is for tests against a local server; deployments use https only.
        self.timeout_s = timeout_s
        self.allow_http = allow_http
        self._opener = build_opener(_NoRedirects)

    def send(self, address: str, payload: dict) -> SendResult:
        url = urlsplit(address)
        allowed = ("https", "http") if self.allow_http else ("https",)
        if url.scheme not in allowed or not url.hostname:
            return SendResult(SendStatus.PERMANENT, f"not an allowed webhook URL: {url.scheme}://")

        body = payload.get("body")
        if not isinstance(body, str) or not body:
            return SendResult(SendStatus.PERMANENT, "payload has no 'body' text")

        request = Request(
            address,
            data=json.dumps(format_body(url.hostname, body)).encode("utf-8"),
            headers={"Content-Type": "application/json", "User-Agent": "CloudLogger-Notifier"},
            method="POST",
        )
        try:
            with self._opener.open(request, timeout=self.timeout_s) as response:
                return classify_status(response.status)
        except HTTPError as e:  # non-2xx responses (and refused redirects)
            return classify_status(e.code, e.headers.get("Retry-After"))
        except (URLError, TimeoutError, OSError) as e:  # DNS, refused, timeout, TLS
            return SendResult(SendStatus.RETRY, f"request failed: {e!r}")
