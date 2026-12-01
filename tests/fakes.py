"""A scripted stand-in for requests.Session."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any


class FakeResponse:
    def __init__(self, status_code: int = 200, body: Any = None, text: str | None = None, headers=None):
        self.status_code = status_code
        self._body = body
        self.text = text if text is not None else (json.dumps(body) if body is not None else "")
        self.headers = headers or {}

    def json(self) -> Any:
        return self._body if self._body is not None else json.loads(self.text)


class FakeSession:
    """Routes GETs to ``handler(url) -> FakeResponse`` and POSTs to the token endpoint."""

    def __init__(self, handler: Callable[[str], FakeResponse], token_ttl: int = 3600):
        self.handler = handler
        self.gets: list[tuple[str, dict]] = []
        self.posts: list[dict] = []
        self.token_ttl = token_ttl
        self.tokens_issued = 0

    def get(self, url: str, headers: dict | None = None, timeout=None) -> FakeResponse:
        self.gets.append((url, dict(headers or {})))
        return self.handler(url)

    def post(self, url: str, json=None, timeout=None) -> FakeResponse:
        self.posts.append({"url": url, "body": json})
        self.tokens_issued += 1
        return FakeResponse(
            200, {"access_token": f"token-{self.tokens_issued}", "expires_in": self.token_ttl}
        )


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def pages_handler(pages: dict[str, dict]) -> Callable[[str], FakeResponse]:
    """Serve fixed payloads keyed by exact URL."""

    def handler(url: str) -> FakeResponse:
        if url not in pages:
            return FakeResponse(404, {"code": "NOT_FOUND", "message": "API not found"})
        return FakeResponse(200, pages[url])

    return handler
