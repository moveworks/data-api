"""OAuth client credentials against a local HTTP server: token fetch and refresh."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from moveworks_data_api.client import DataApiClient, OAuthClientCredentials
from moveworks_data_api.config import load_config
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import run_sync

from .fakes import FakeClock

TTL = 600


class FakeMoveworks:
    """Token endpoint plus a paged interactions endpoint. Advances the test clock on each data page."""

    def __init__(self, clock: FakeClock, seconds_per_page: float, revoke_token: str | None = None):
        self.clock = clock
        self.seconds_per_page = seconds_per_page
        self.revoke_token = revoke_token
        self.tokens: list[str] = []
        self.token_bodies: list[dict] = []
        self.data_auth: list[str] = []


def make_handler(state: FakeMoveworks, base: list[str]):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            state.token_bodies.append(body)
            if self.path != "/oauth/v1/token" or body.get("client_secret") != "secret":
                return self._json(401, {"error": "invalid_client"})
            token = f"token-{len(state.tokens) + 1}"
            state.tokens.append(token)
            self._json(200, {"access_token": token, "expires_in": TTL, "token_type": "Bearer"})

        def do_GET(self) -> None:
            auth = self.headers.get("Authorization", "")
            if auth != f"Bearer {state.tokens[-1]}" or auth == f"Bearer {state.revoke_token}":
                return self._json(401, {"code": "UNAUTHORIZED"})
            state.data_auth.append(auth)
            page = int(self.path.rsplit("page=", 1)[1]) if "page=" in self.path else 0
            state.clock.now += state.seconds_per_page
            nxt = f"{base[0]}/export/v1/records/interactions?page={page + 1}" if page < 3 else None
            record = {
                "id": f"i{page}",
                "conversation_id": "c1",
                "user_id": "u1",
                "actor": "user",
                "type": "INTERACTION_TYPE_FREE_TEXT",
                "created_time": "2026-11-10T10:00:00Z",
                "last_updated_time": "2026-11-11T03:41:00Z",
            }
            self._json(200, {"@odata.context": "ctx", "value": [record], "@odata.nextLink": nxt})

        def _json(self, status: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args) -> None:
            pass

    return Handler


@pytest.fixture
def server():
    def start(state: FakeMoveworks):
        base: list[str] = []
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(state, base))
        base.append(f"http://127.0.0.1:{httpd.server_address[1]}")
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        servers.append(httpd)
        return base[0]

    servers: list[ThreadingHTTPServer] = []
    yield start
    for httpd in servers:
        httpd.shutdown()
        httpd.server_close()


def client_for(base: str, clock: FakeClock) -> DataApiClient:
    config = load_config(
        environ={
            "MOVEWORKS_DATA_API_BASE_URL": base,
            "MOVEWORKS_DATA_API_CLIENT_ID": "client",
            "MOVEWORKS_DATA_API_CLIENT_SECRET": "secret",
        }
    )
    assert config.token_url == f"{base}/oauth/v1/token"
    client = DataApiClient(config, sleep=lambda s: None)
    client.auth = OAuthClientCredentials(config.token_url, "client", "secret", client.session, clock=clock)
    return client


def test_token_refreshes_when_it_expires_mid_sync(server):
    clock = FakeClock()
    state = FakeMoveworks(clock, seconds_per_page=200)
    client = client_for(server(state), clock)
    sink = DuckDBSink(":memory:")
    result = run_sync(client, sink, entities=["interactions"])
    assert result.ok and result.entities[0].rows_fetched == 4
    # 600 s tokens are refreshed 300 s before expiry: pages 1-2 use the first token, later pages a new one.
    assert state.data_auth[:2] == ["Bearer token-1", "Bearer token-1"]
    assert state.data_auth[-1] == "Bearer token-2"
    assert state.token_bodies[0] == {
        "grant_type": "client_credentials",
        "client_id": "client",
        "client_secret": "secret",
    }
    sink.close()


def test_rejected_token_is_replaced_once(server):
    clock = FakeClock()
    state = FakeMoveworks(clock, seconds_per_page=0, revoke_token="token-1")
    client = client_for(server(state), clock)
    pages = list(client.iter_pages("interactions"))
    assert len(pages) == 4
    assert state.tokens == ["token-1", "token-2"]
    assert set(state.data_auth) == {"Bearer token-2"}


def test_wrong_secret_fails_with_a_clear_error(server):
    clock = FakeClock()
    state = FakeMoveworks(clock, seconds_per_page=0)
    client = client_for(server(state), clock)
    client.auth = OAuthClientCredentials(
        client.config.token_url, "client", "wrong", client.session, clock=clock
    )
    sink = DuckDBSink(":memory:")
    result = run_sync(client, sink, entities=["interactions"])
    assert not result.ok and "Token request failed with HTTP 401" in result.entities[0].error
    sink.close()
