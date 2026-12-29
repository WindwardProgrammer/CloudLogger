"""
test_system_registry.py

Tests for the user DB lookup, against a fake HTTP API.
"""

import httpx
import pytest

from influx.system_registry import SystemRegistry

NOT_FOUND = httpx.Response(404, json={"detail": "System not found"})


def make_registry(answer, ttl: float = 300.0) -> tuple[SystemRegistry, list[str]]:
    """A registry whose API replies with `answer(request)`, and the paths requested."""
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.raw_path.decode())
        return answer(request)

    return SystemRegistry("http://db", ttl, 1.0, httpx.MockTransport(handler)), paths


def found(system_id: str):
    return lambda _: httpx.Response(200, json={"id": system_id})


@pytest.mark.asyncio
async def test_known_system_is_cached():
    registry, paths = make_registry(found("sys-1"))
    assert await registry.exists("sys-1") is True
    assert await registry.exists("sys-1") is True
    assert paths == ["/systems/sys-1"]


@pytest.mark.asyncio
async def test_known_system_is_checked_again_after_the_ttl():
    registry, paths = make_registry(found("sys-1"), ttl=0.0)
    await registry.exists("sys-1")
    await registry.exists("sys-1")
    assert len(paths) == 2


@pytest.mark.asyncio
async def test_unknown_system_works_once_registered():
    answers = iter([NOT_FOUND, httpx.Response(200, json={"id": "sys-1"})])
    registry, _ = make_registry(lambda _: next(answers))
    assert await registry.exists("sys-1") is False
    assert await registry.exists("sys-1") is True


@pytest.mark.asyncio
async def test_id_is_escaped():
    registry, paths = make_registry(found("a b?c#d%"))
    assert await registry.exists("a b?c#d%") is True
    assert paths == ["/systems/a%20b%3Fc%23d%25"]


@pytest.mark.asyncio
@pytest.mark.parametrize("system_id", ["a/b", "..", ".", "x" * 1001])
async def test_impossible_ids_are_unknown(system_id):
    registry, paths = make_registry(found(system_id))
    assert await registry.exists(system_id) is False
    assert paths == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(404, json={"detail": "Not Found"}),  # wrong URL
        httpx.Response(200, json={"id": "another"}),
        httpx.Response(307, headers={"location": "/docs"}),
        httpx.Response(500, text="Internal Server Error"),
    ],
)
async def test_other_answers_raise(response):
    registry, _ = make_registry(lambda _: response)
    with pytest.raises(RuntimeError):
        await registry.exists("sys-1")


@pytest.mark.asyncio
async def test_unreachable_api_raises():
    def refuse(_):
        raise httpx.ConnectError("refused")

    registry, _ = make_registry(refuse)
    with pytest.raises(httpx.ConnectError):
        await registry.exists("sys-1")
