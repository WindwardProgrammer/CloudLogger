"""
system_registry.py

Checks whether a system is registered, by asking the user DB's API (the db/ module).
Will later pull the schema from the registry if needed. 
"""

from time import monotonic
from urllib.parse import quote

import httpx

MAX_ID_LENGTH = 1000


class SystemRegistry:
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
        self._known_until: dict[str, float] = {}  # system id -> when to ask again

    async def exists(self, system_id: str) -> bool:
        """Whether the system is registered.

        A yes is remembered for cache_ttl_s, so busy systems don't cost a request per
        message. A no is never remembered: a system works as soon as it is registered.
        Raises if the API can't be reached or gives any other answer.
        """
        if self._known_until.get(system_id, 0.0) > monotonic():
            return True

        # These can't be put in the URL path, so the API can't have such a system either.
        if "/" in system_id or system_id in (".", "..") or len(system_id) > MAX_ID_LENGTH:
            return False

        response = await self.client.get(f"/systems/{quote(system_id, safe='')}")
        if response.status_code == 200 and response.json().get("id") == system_id:
            self._known_until[system_id] = monotonic() + self.cache_ttl_s
            return True

        self._known_until.pop(system_id, None)
        # A wrong URL gives a 404 too, with another detail. Taking that for an unknown
        # system would send every message to deadletters.
        if response.status_code == 404 and "System not found" in response.text:
            return False
        raise RuntimeError(
            f"Unexpected answer from the user DB: {response.status_code} {response.text[:200]!r}"
        )

    async def close(self) -> None:
        await self.client.aclose()
