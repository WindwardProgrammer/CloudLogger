"""
user_directory.py

Finds who to alert for a system, and where, by asking the user DB's API (the db/ module).
"""

from time import monotonic
from urllib.parse import quote

import httpx
from pydantic import BaseModel, TypeAdapter

from notifier.models import alertEnum

MAX_ID_LENGTH = 1000

# db's AlertType values -> the channel that sends them. Keep in step with db/models.py.
CHANNELS: dict[int, alertEnum] = {
    1: alertEnum.ALERT_EMAIL,
    2: alertEnum.ALERT_WEBHOOK,
    4: alertEnum.ALERT_SMS,
}


class _Registration(BaseModel):
    type: int
    path: str


_REGISTRATIONS = TypeAdapter(list[_Registration])

# (channel, address)
Recipient = tuple[alertEnum, str]


class UserDirectory:
    def __init__(
        self,
        base_url: str,
        cache_ttl_s: float,
        timeout_s: float,
        transport: httpx.AsyncBaseTransport | None = None,  # for tests
    ):
        self.client = httpx.AsyncClient(
            base_url=base_url, timeout=timeout_s, transport=transport
        )
        self.cache_ttl_s = cache_ttl_s
        self._cache: dict[str, tuple[float, list[Recipient]]] = {}  # id -> (ask again at, answer)

    async def recipients(self, system_id: str) -> list[Recipient] | None:
        """Where to send alerts about this system. None if the system isn't registered.

        Only answers with someone in them are remembered (for cache_ttl_s), so a first
        registration takes effect at once.
        Raises httpx.TransportError if the API can't be reached, and RuntimeError if it
        gives an answer that isn't understood.
        """
        ask_again_at, cached = self._cache.get(system_id, (0.0, []))
        if ask_again_at > monotonic():
            return cached

        # These can't be put in the URL path, so the API can't have such a system either.
        if "/" in system_id or system_id in (".", "..") or len(system_id) > MAX_ID_LENGTH:
            return None

        response = await self.client.get(f"/systems/{quote(system_id, safe='')}/recipients")
        # A wrong URL gives a 404 too, with another detail. Taking that for an unknown
        # system would drop every alert.
        if response.status_code == 404 and "System not found" in response.text:
            return None
        if response.status_code != 200:
            raise RuntimeError(
                f"Unexpected answer from the user DB: {response.status_code} {response.text[:200]!r}"
            )
        try:
            registrations = _REGISTRATIONS.validate_json(response.content)
        except ValueError as e:
            # Not the error itself: it quotes the addresses.
            raise RuntimeError("The user DB's recipient list is not in the expected form") from e

        found: list[Recipient] = []
        for registration in registrations:
            channel = CHANNELS.get(registration.type)
            if channel is None:  # newer than this service; the other channels still work
                print(f"Skipping unknown alert type {registration.type} for system {system_id!r}")
                continue
            found.append((channel, registration.path))

        if found:
            self._cache[system_id] = (monotonic() + self.cache_ttl_s, found)
        else:
            self._cache.pop(system_id, None)
        return found

    async def close(self) -> None:
        await self.client.aclose()
