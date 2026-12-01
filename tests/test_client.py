from __future__ import annotations

import pytest

from moveworks_data_api.client import (
    DataApiClient,
    DataApiError,
    OAuthClientCredentials,
    Throttle,
    build_query,
    find_next_link,
)
from moveworks_data_api.config import load_config

from .fakes import FakeClock, FakeResponse, FakeSession, pages_handler

BASE = "https://api.example.com/export/v1/records"


def make_client(handler, **kwargs) -> tuple[DataApiClient, FakeSession, FakeClock]:
    config = load_config(
        environ={
            "MOVEWORKS_DATA_API_BASE_URL": BASE,
            "MOVEWORKS_DATA_API_CLIENT_ID": "id",
            "MOVEWORKS_DATA_API_CLIENT_SECRET": "secret",
        }
    )
    session = FakeSession(handler)
    clock = FakeClock()
    throttle = Throttle(kwargs.pop("rpm", 1000), clock=clock, sleep=clock.sleep)
    client = DataApiClient(config, session=session, throttle=throttle, sleep=clock.sleep, **kwargs)
    return client, session, clock


@pytest.mark.parametrize("key", ["@odata.nextLink", "odata.nextLink", "odata.nextlink", "@odata.NEXTLINK"])
def test_find_next_link_accepts_any_casing(key):
    assert find_next_link({key: "https://x/next", "value": []}) == ("https://x/next", key)


def test_empty_next_link_means_done():
    assert find_next_link({"@odata.nextLink": "", "value": []})[0] is None
    assert find_next_link({"value": []}) == (None, None)


def test_build_query_quotes_spaces_and_keeps_dollar():
    q = build_query("last_updated_time ge '2026-11-01T00:00:00Z'")
    assert q == "?$filter=last_updated_time%20ge%20'2026-11-01T00:00:00Z'"
    assert build_query() == ""


def test_follows_next_link_verbatim_and_sends_no_paging_params():
    first = BASE + "/interactions?$filter=last_updated_time%20ge%20'2026-11-01T00:00:00Z'"
    second = BASE + "/interactions?$skiptoken=abc123&$filter=x"
    third = "https://api.example.com/export/v1/records/interactions?$skiptoken=def456"
    handler = pages_handler(
        {
            first: {"@odata.context": "c", "value": [{"id": "a"}], "@odata.nextLink": second},
            second: {"value": [{"id": "b"}], "odata.nextlink": third},
            third: {"value": [{"id": "c"}], "@odata.nextLink": ""},
        }
    )
    client, session, _ = make_client(handler)
    pages = list(client.iter_pages("interactions", "last_updated_time ge '2026-11-01T00:00:00Z'"))
    assert [p.records[0]["id"] for p in pages] == ["a", "b", "c"]
    urls = [u for u, _ in session.gets]
    assert urls == [first, second, third]
    for url in urls:
        assert "$skip=" not in url and "$orderby" not in url and "$top" not in url


def test_missing_value_key_is_an_empty_page():
    handler = pages_handler({BASE + "/users": {"@odata.context": "ctx"}})
    client, _, _ = make_client(handler)
    pages = list(client.iter_pages("users"))
    assert len(pages) == 1 and pages[0].records == []


def test_non_list_value_is_an_error():
    client, _, _ = make_client(pages_handler({BASE + "/users": {"value": {"id": "a"}}}))
    with pytest.raises(DataApiError, match="Unexpected response shape"):
        list(client.iter_pages("users"))


def test_repeated_next_link_stops_with_error():
    url = BASE + "/users"
    handler = pages_handler({url: {"value": [{"id": "a"}], "@odata.nextLink": url}})
    client, _, _ = make_client(handler)
    with pytest.raises(DataApiError, match="same next-page link"):
        list(client.iter_pages("users"))


def test_unknown_entity_rejected():
    client, _, _ = make_client(pages_handler({}))
    with pytest.raises(ValueError):
        list(client.iter_pages("not-an-entity"))


def test_retries_429_then_succeeds():
    calls = {"n": 0}

    def handler(url):
        calls["n"] += 1
        if calls["n"] <= 2:
            return FakeResponse(429, {"error": "Rate limit exceeded"})
        return FakeResponse(200, {"value": [{"id": "x"}]})

    client, _, clock = make_client(handler)
    pages = list(client.iter_pages("users"))
    assert pages[0].records == [{"id": "x"}]
    assert calls["n"] == 3
    assert len(clock.sleeps) == 2 and all(s >= 7 for s in clock.sleeps)


def test_honors_retry_after_header_when_present():
    calls = {"n": 0}

    def handler(url):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResponse(429, text="slow down", headers={"Retry-After": "3"})
        return FakeResponse(200, {"value": []})

    client, _, clock = make_client(handler)
    list(client.iter_pages("users"))
    assert clock.sleeps == [3.0]


def test_429_retries_are_capped():
    client, session, _ = make_client(lambda url: FakeResponse(429, text="{}"), max_retries=3)
    with pytest.raises(DataApiError, match="HTTP 429 after 3 retries"):
        list(client.iter_pages("users"))
    assert len(session.gets) == 4


def test_5xx_retried_then_fails():
    client, session, _ = make_client(lambda url: FakeResponse(503, text="unavailable"), max_retries=2)
    with pytest.raises(DataApiError) as err:
        list(client.iter_pages("conversations"))
    assert err.value.status == 503
    assert len(session.gets) == 3


@pytest.mark.parametrize("status", [400, 403, 404])
def test_config_errors_fail_fast(status):
    client, session, _ = make_client(lambda url: FakeResponse(status, text="nope"))
    with pytest.raises(DataApiError) as err:
        list(client.iter_pages("users"))
    assert err.value.status == status
    assert len(session.gets) == 1


def test_401_refreshes_token_once_then_fails():
    client, session, _ = make_client(lambda url: FakeResponse(401, text="unauthorized"))
    with pytest.raises(DataApiError) as err:
        list(client.iter_pages("users"))
    assert err.value.status == 401
    assert len(session.gets) == 2
    assert session.tokens_issued == 2


def test_401_with_api_key_fails_fast():
    config = load_config(environ={"MOVEWORKS_DATA_API_BASE_URL": BASE, "MOVEWORKS_DATA_API_KEY": "key"})
    session = FakeSession(lambda url: FakeResponse(401, text="unauthorized"))
    client = DataApiClient(config, session=session, sleep=lambda s: None)
    with pytest.raises(DataApiError):
        list(client.iter_pages("users"))
    assert len(session.gets) == 1
    assert session.gets[0][1]["Authorization"] == "Bearer key"


def test_token_refreshed_before_expiry():
    session = FakeSession(lambda url: FakeResponse(200, {"value": []}), token_ttl=3600)
    clock = FakeClock()
    auth = OAuthClientCredentials("https://api.example.com/oauth/v1/token", "id", "secret", session, clock)
    assert auth.header() == "Bearer token-1"
    clock.now += 3000
    assert auth.header() == "Bearer token-1"
    clock.now += 400
    assert auth.header() == "Bearer token-2"
    body = session.posts[0]["body"]
    assert body == {"grant_type": "client_credentials", "client_id": "id", "client_secret": "secret"}
    assert session.posts[0]["url"] == "https://api.example.com/oauth/v1/token"


def test_throttle_limits_requests_per_window():
    clock = FakeClock()
    throttle = Throttle(3, window=60, clock=clock, sleep=clock.sleep)
    for _ in range(3):
        throttle.acquire()
    assert clock.sleeps == []
    throttle.acquire()
    assert clock.sleeps == [60]


def test_throttle_shared_across_entities():
    handler = pages_handler({BASE + "/users": {"value": []}, BASE + "/conversations": {"value": []}})
    client, _, clock = make_client(handler, rpm=1)
    list(client.iter_pages("users"))
    list(client.iter_pages("conversations"))
    assert clock.sleeps == [60]


def test_count_parses_plain_text():
    url = BASE + "/users/$count?$filter=last_updated_time%20ge%20'2026-11-01T00:00:00Z'"
    client, _, _ = make_client(lambda u: FakeResponse(200, text="1234\n") if u == url else FakeResponse(404))
    assert client.count("users", "last_updated_time ge '2026-11-01T00:00:00Z'") == 1234


def test_region_and_token_url():
    config = load_config(environ={"MOVEWORKS_DATA_API_REGION": "eu", "MOVEWORKS_DATA_API_KEY": "k"})
    assert config.base_url == "https://api.am-eu-central.moveworks.ai/export/v1/records"
    assert config.token_url == "https://api.am-eu-central.moveworks.ai/oauth/v1/token"


def test_secrets_not_in_repr():
    config = load_config(
        environ={"MOVEWORKS_DATA_API_CLIENT_ID": "my-id", "MOVEWORKS_DATA_API_CLIENT_SECRET": "s3cr3t"}
    )
    assert "s3cr3t" not in repr(config) and "my-id" not in repr(config)


def test_next_link_to_another_host_is_not_followed():
    first = BASE + "/users"
    handler = pages_handler(
        {
            first: {
                "value": [{"id": "a"}],
                "@odata.nextLink": "https://elsewhere.example.net/users?$skiptoken=x",
            }
        }
    )
    client, session, _ = make_client(handler)
    with pytest.raises(DataApiError, match="elsewhere.example.net"):
        list(client.iter_pages("users"))
    assert [u for u, _ in session.gets] == [first]


@pytest.mark.parametrize("status", [429, 503])
def test_token_endpoint_429_and_5xx_are_retried(monkeypatch, status):
    monkeypatch.setattr("moveworks_data_api.client.time.sleep", lambda s: None)
    replies = [
        FakeResponse(status, text="busy"),
        FakeResponse(200, {"access_token": "t", "expires_in": 3600}),
    ]
    session = FakeSession(lambda url: FakeResponse(200, {"value": []}))
    session.post = lambda url, json=None, timeout=None: replies.pop(0)
    auth = OAuthClientCredentials("https://api.example.com/oauth/v1/token", "id", "secret", session)
    assert auth.header() == "Bearer t"


def test_debug_logs_show_requests_without_credentials(caplog):
    handler = pages_handler({BASE + "/users": {"value": [{"id": "a"}]}})
    client, _, _ = make_client(handler)
    with caplog.at_level("DEBUG", logger="moveworks_data_api"):
        list(client.iter_pages("users"))
    text = caplog.text
    assert "GET /export/v1/records/users" in text and "page 1, 1 records" in text
    assert "token-" not in text and "secret" not in text


def _paged(first_link):
    first = BASE + "/users"
    return {first: {"value": [{"id": "a"}], "@odata.nextLink": first_link}}


@pytest.mark.parametrize(
    "link",
    [
        "https://api.example.com:443/export/v1/records/users?$skiptoken=x",
        "https://api.example.com./export/v1/records/users?$skiptoken=x",
        "https://API.EXAMPLE.COM/export/v1/records/users?$skiptoken=x",
        "/export/v1/records/users?$skiptoken=x",
    ],
)
def test_next_link_on_the_same_origin_is_followed(link):
    first = BASE + "/users"

    def handler(url):
        if url == first:
            return FakeResponse(200, {"value": [{"id": "a"}], "@odata.nextLink": link})
        return FakeResponse(200, {"value": [{"id": "b"}]})

    client, session, _ = make_client(handler)
    assert [r["id"] for p in client.iter_pages("users") for r in p.records] == ["a", "b"]
    assert session.gets[1][0].endswith("/export/v1/records/users?$skiptoken=x")


@pytest.mark.parametrize(
    "link",
    [
        "http://api.example.com/export/v1/records/users?$skiptoken=x",
        "https://api.example.com:8443/export/v1/records/users?$skiptoken=x",
        "https://other.example.com/export/v1/records/users?$skiptoken=x",
    ],
)
def test_next_link_on_another_origin_is_rejected(link):
    client, session, _ = make_client(pages_handler(_paged(link)))
    with pytest.raises(DataApiError, match="not the configured API"):
        list(client.iter_pages("users"))
    assert len(session.gets) == 1


def test_token_retry_honors_retry_after_and_reports_the_last_status(monkeypatch):
    sleeps = []
    monkeypatch.setattr("moveworks_data_api.client.time.sleep", sleeps.append)
    session = FakeSession(lambda url: FakeResponse(200, {"value": []}))
    session.post = lambda url, json=None, timeout=None: FakeResponse(
        429, text="slow", headers={"Retry-After": "7"}
    )
    auth = OAuthClientCredentials("https://api.example.com/oauth/v1/token", "id", "secret", session)
    with pytest.raises(DataApiError) as err:
        auth.header()
    assert err.value.status == 429
    assert sleeps == [7.0, 7.0, 7.0]
