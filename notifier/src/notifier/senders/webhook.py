"""
webhook.py

Webhook sender: POSTs the alert's payload["body"] as JSON to the delivery's URL
(its user_id). The JSON shape depends on the service:
- Discord (discord.com, discordapp.com): {"content": body}, cut to Discord's 2000 chars.
- Teams Workflows (*.logic.azure.com, *.powerplatform.com): a message with an
  Adaptive Card. (The old Office 365 connector webhooks are retired.)
- Anything else, including Slack: {"text": body}.

Security: these URLs come from users, so this POSTs to hosts we don't choose. Only
https is allowed, redirects are not followed, and internal addresses are refused (SSRF).
That last check is made on the address being connected to, not on the URL beforehand: a
public name can resolve to an internal address, and can change between two lookups.
"""

import json
import socket
import ssl
from http.client import HTTPSConnection
from ipaddress import IPv4Address, IPv6Address, IPv6Network, ip_address
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)

from notifier.models import alertEnum
from notifier.senders.sender import SendResult, SendStatus

DISCORD_MAX_CHARS = 2000

_NAT64 = IPv6Network("64:ff9b::/96")
_TLS = ssl.create_default_context()


class InternalAddressError(Exception):
    """The host resolves to an address that isn't on the public internet."""


def is_public(address: str) -> bool:
    """Whether an IP address is on the public internet (not private, loopback,
    link-local/cloud metadata, docker, multicast, ...)."""
    ip: IPv4Address | IPv6Address = ip_address(address)
    if isinstance(ip, IPv6Address):
        # These forms carry an IPv4 address, which is where the traffic ends up.
        inner = ip.ipv4_mapped or ip.sixtofour
        if ip in _NAT64:
            inner = IPv4Address(int(ip) & 0xFFFFFFFF)
        if inner is not None:
            ip = inner
        elif ip.is_site_local:  # old private range; is_global misses it
            return False
    return ip.is_global and not ip.is_multicast


def connect_public(host: str, port: int, timeout: float | None) -> socket.socket:
    """Open a TCP connection to the host, if every address it resolves to is public.
    Raises InternalAddressError, without connecting, if any is not."""
    found = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    addresses = list(dict.fromkeys(str(info[4][0]) for info in found))
    if not all(is_public(a) for a in addresses):
        raise InternalAddressError(host)

    error: OSError = OSError(f"no address for {host}")
    for address in addresses:
        try:
            # The checked address, not the name: that would be looked up again.
            return socket.create_connection((address, port), timeout)
        except OSError as e:
            error = e
    raise error


class _PublicHTTPSConnection(HTTPSConnection):
    def connect(self) -> None:
        sock = connect_public(self.host, self.port, self.timeout)
        try:
            # The certificate is still checked against the name.
            self.sock = _TLS.wrap_socket(sock, server_hostname=self.host)
        except BaseException:
            sock.close()
            raise


class _PublicHTTPSHandler(HTTPSHandler):
    def https_open(self, req):
        return self.do_open(_PublicHTTPSConnection, req)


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

    def __init__(self, timeout_s: float = 10.0, allow_local: bool = False):
        # allow_local is for tests against a local server: it allows http and internal
        # addresses. Never set it in a deployment.
        self.timeout_s = timeout_s
        self.allow_local = allow_local
        if allow_local:
            self._opener = build_opener(_NoRedirects)
        else:
            # No proxy: it would do the lookup itself, where it can't be checked.
            self._opener = build_opener(_NoRedirects, ProxyHandler({}), _PublicHTTPSHandler)

    def send(self, address: str, payload: dict) -> SendResult:
        url = urlsplit(address)
        allowed = ("https", "http") if self.allow_local else ("https",)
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
        except InternalAddressError:
            return SendResult(SendStatus.PERMANENT, "webhook host is an internal address")
        except HTTPError as e:  # non-2xx responses (and refused redirects)
            return classify_status(e.code, e.headers.get("Retry-After"))
        except (URLError, TimeoutError, OSError) as e:  # DNS, refused, timeout, TLS
            return SendResult(SendStatus.RETRY, f"request failed: {e!r}")
