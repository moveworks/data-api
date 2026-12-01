"""HTTP client for the Data API: auth, paging, throttling and retries."""

from __future__ import annotations

import logging
import random
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, unquote, urljoin, urlsplit

import requests

from .config import Config
from .schema import get_entity

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
CONFIG_ERROR_HINTS = {
    400: "The query was rejected. Check $filter syntax; timestamps must be quoted ISO-8601.",
    401: "Authentication failed. Check the credential and that it has not been deleted.",
    403: "The credential does not have the scope for this entity.",
    404: "Not found. Check the entity name and the base URL for your region.",
}
DEFAULT_PORTS = {"https": 443, "http": 80}
TOKEN_ATTEMPTS = 4
REFRESH_MARGIN_SECONDS = 300
DEFAULT_TOKEN_TTL_SECONDS = 3600


class DataApiError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class Throttle:
    """Sliding-window limiter: at most ``limit`` acquisitions in any ``window`` seconds."""

    def __init__(
        self,
        limit: int,
        window: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.limit = limit
        self.window = window
        self._clock = clock
        self._sleep = sleep
        self._stamps: deque[float] = deque()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        with self._lock:
            while True:
                now = self._clock()
                while self._stamps and now - self._stamps[0] >= self.window:
                    self._stamps.popleft()
                if len(self._stamps) < self.limit:
                    self._stamps.append(now)
                    return
                wait = self.window - (now - self._stamps[0])
                log.debug(
                    "Throttle: %s requests in the last %.0fs; waiting %.1fs", self.limit, self.window, wait
                )
                self._sleep(wait)


class ApiKeyAuth:
    def __init__(self, api_key: str):
        self._header = f"Bearer {api_key}"

    def header(self) -> str:
        return self._header

    def invalidate(self) -> bool:
        return False


class OAuthClientCredentials:
    """Fetches a client-credentials token and refreshes it before it expires."""

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        session: Any,
        clock: Callable[[], float] = time.monotonic,
        timeout: float = 30.0,
    ):
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._session = session
        self._clock = clock
        self._timeout = timeout
        self._token: str | None = None
        self._expires_at = 0.0

    def header(self) -> str:
        if self._token is None or self._clock() >= self._expires_at - REFRESH_MARGIN_SECONDS:
            self._fetch()
        return f"Bearer {self._token}"

    def invalidate(self) -> bool:
        self._token = None
        return True

    def _fetch(self) -> None:
        body = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret,
        }
        last_error: Exception | None = None
        last_status: int | None = None
        delay = 0.0
        for attempt in range(TOKEN_ATTEMPTS):
            if attempt:
                time.sleep(delay)
            log.debug("Requesting an OAuth token from %s (attempt %s)", self._token_url, attempt + 1)
            delay = 2**attempt
            try:
                resp = self._session.post(self._token_url, json=body, timeout=self._timeout)
            except requests.RequestException as exc:
                last_error = exc
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                last_status = resp.status_code
                last_error = DataApiError(f"Token endpoint returned {resp.status_code}", resp.status_code)
                delay = _retry_after(resp) or delay
                log.debug("Token endpoint returned HTTP %s; retrying in %ss", resp.status_code, delay)
                continue
            if resp.status_code != 200:
                raise DataApiError(
                    f"Token request failed with HTTP {resp.status_code}. "
                    "Check the client ID, client secret and region.",
                    resp.status_code,
                )
            payload = resp.json()
            token = payload.get("access_token")
            if not token:
                raise DataApiError("Token response did not include access_token.")
            ttl = float(payload.get("expires_in") or DEFAULT_TOKEN_TTL_SECONDS)
            self._token = token
            self._expires_at = self._clock() + ttl
            return
        raise DataApiError(f"Token request failed after {TOKEN_ATTEMPTS} attempts: {last_error}", last_status)


def _retry_after(resp: Any) -> float | None:
    try:
        return max(1.0, float((getattr(resp, "headers", None) or {}).get("Retry-After")))
    except (TypeError, ValueError):
        return None


def origin(url: str) -> tuple[str, str, int | None]:
    """Scheme, host (lowercase, no trailing dot) and port (the scheme's default when absent)."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    return scheme, (parts.hostname or "").rstrip("."), parts.port or DEFAULT_PORTS.get(scheme)


@dataclass
class Page:
    records: list[dict[str, Any]]
    next_link: str | None
    next_link_key: str | None
    top_level_keys: list[str] = field(default_factory=list)


def find_next_link(payload: dict[str, Any]) -> tuple[str | None, str | None]:
    """Return (link, key). Matches the next-link key without regard to case or a leading '@'."""
    for key, value in payload.items():
        if key.lstrip("@").lower() == "odata.nextlink":
            return (value or None), key
    return None, None


def describe_url(url: str) -> str:
    """Path and decoded query of a request URL, for logs. Credentials travel in headers, never here."""
    parts = urlsplit(url)
    return parts.path + (f"?{unquote(parts.query)}" if parts.query else "")


def build_query(filter_expr: str | None = None, select: list[str] | None = None) -> str:
    """Build a query string with literal ``$`` names and %20-encoded spaces."""
    parts = []
    if filter_expr:
        parts.append("$filter=" + quote(filter_expr, safe="'():,"))
    if select:
        parts.append("$select=" + quote(",".join(select), safe=","))
    return ("?" + "&".join(parts)) if parts else ""


class DataApiClient:
    def __init__(
        self,
        config: Config,
        session: Any | None = None,
        throttle: Throttle | None = None,
        max_retries: int = 6,
        sleep: Callable[[float], None] = time.sleep,
        timeout: tuple[float, float] = (10.0, 120.0),
        auth: Any | None = None,
    ):
        self.config = config
        self.session = session or requests.Session()
        self.throttle = throttle or Throttle(config.requests_per_minute)
        self.max_retries = max_retries
        self._sleep = sleep
        self._timeout = timeout
        if auth is not None:
            self.auth = auth
        elif config.client_id:
            self.auth = OAuthClientCredentials(
                config.token_url, config.client_id, config.client_secret or "", self.session
            )
        elif config.api_key:
            self.auth = ApiKeyAuth(config.api_key)
        else:
            raise DataApiError("No credential configured.")
        self.request_count = 0

    def entity_url(self, entity: str) -> str:
        return f"{self.config.records_url(get_entity(entity).api_version)}/{entity}"

    def _backoff(self, status: int | None, attempt: int, retry_after: str | None) -> float:
        if retry_after:
            try:
                return max(1.0, float(retry_after))
            except ValueError:
                pass
        base, cap = (10.0, 120.0) if status == 429 else (2.0, 60.0)
        return min(cap, base * 2**attempt) * (0.75 + random.random() * 0.5)

    def _get(self, url: str) -> requests.Response:
        refreshed = False
        attempt = 0
        while True:
            self.throttle.acquire()
            self.request_count += 1
            headers = {"Authorization": self.auth.header(), "Accept": "application/json"}
            log.debug("GET %s", describe_url(url))
            try:
                resp = self.session.get(url, headers=headers, timeout=self._timeout)
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise DataApiError(f"Request failed after {attempt} retries: {exc}") from exc
                delay = self._backoff(None, attempt, None)
                log.warning("Network error (%s); retrying in %.0fs", type(exc).__name__, delay)
                self._sleep(delay)
                attempt += 1
                continue

            status = resp.status_code
            if status == 200:
                return resp
            if status == 401 and not refreshed and self.auth.invalidate():
                log.debug("HTTP 401; requesting a new token and retrying once")
                refreshed = True
                continue
            if status in RETRYABLE_STATUS:
                if attempt >= self.max_retries:
                    raise DataApiError(f"HTTP {status} after {attempt} retries for {url}", status)
                delay = self._backoff(status, attempt, resp.headers.get("Retry-After"))
                log.warning("HTTP %s; retrying in %.0fs", status, delay)
                self._sleep(delay)
                attempt += 1
                continue
            hint = CONFIG_ERROR_HINTS.get(status, "Unexpected response.")
            body = (resp.text or "")[:300]
            raise DataApiError(f"HTTP {status} for {url}. {hint} Response: {body}", status)

    def iter_pages(
        self, entity: str, filter_expr: str | None = None, select: list[str] | None = None
    ) -> Iterator[Page]:
        """Yield pages until the API stops returning a next-page link.

        Only ``$filter`` and ``$select`` are sent. Every later request uses the
        next-page link exactly as returned.
        """
        url = self.entity_url(entity) + build_query(filter_expr, select)
        api_origin = origin(self.config.base_url)
        seen: set[str] = set()
        page_number = 0
        while True:
            resp = self._get(url)
            payload = resp.json()
            # Treat a response without "value" as an empty page.
            records = payload.get("value", []) if isinstance(payload, dict) else None
            if not isinstance(records, list):
                raise DataApiError(f"Unexpected response shape from {url}")
            next_link, next_key = find_next_link(payload)
            page_number += 1
            log.debug(
                "%s: page %s, %s records, %s",
                entity,
                page_number,
                len(records),
                "next-page link returned" if next_link else "last page",
            )
            yield Page(records, next_link, next_key, list(payload.keys()))
            if not next_link:
                return
            next_url = urljoin(url, next_link)
            if next_url in seen:
                raise DataApiError("The API returned the same next-page link twice; stopping.")
            if origin(next_url) != api_origin:
                scheme, host, port = origin(next_url)
                raise DataApiError(
                    f"The next-page link points at {scheme}://{host}:{port}, not the configured API "
                    f"{api_origin[0]}://{api_origin[1]}:{api_origin[2]}; stopping without following it."
                )
            seen.add(next_url)
            url = next_url

    def count(self, entity: str, filter_expr: str | None = None) -> int:
        if not get_entity(entity).supports_count:
            raise DataApiError(f"$count is not available for {entity}.")
        url = self.entity_url(entity) + "/$count" + build_query(filter_expr)
        resp = self._get(url)
        text = resp.text.strip()
        if not text.isdigit():
            raise DataApiError(f"Unexpected $count response from {url}")
        return int(text)
