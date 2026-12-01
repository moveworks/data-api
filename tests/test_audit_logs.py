"""Opt-in audit-logs entity: v1beta2 URL, ingested_time cursor, and a 403 meaning not enabled."""

from __future__ import annotations

from datetime import datetime

import pytest

from moveworks_data_api import schema
from moveworks_data_api.client import DataApiClient, DataApiError
from moveworks_data_api.config import load_config
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import run_sync

from .fakes import FakeResponse, FakeSession

NOW = datetime(2026, 11, 20, 12, 0, 0)
HOST = "https://api.example.com"
V1 = HOST + "/export/v1/records"
V1BETA2 = HOST + "/export/v1beta2/records"


def audit(id_, ingested):
    return {
        "id": id_,
        "created_time": "2026-11-10T10:00:00Z",
        "ingested_time": ingested,
        "type": "AUTHENTICATION",
        "severity": "INFO",
        "source": "MOVEWORKS",
        "data": {"result": "SUCCESS"},
    }


def user(id_):
    return {"id": id_, "email_addr": f"{id_}@example.com", "last_updated_time": "2026-11-10T03:41:00Z"}


def client_for(handler) -> tuple[DataApiClient, FakeSession]:
    config = load_config(environ={"MOVEWORKS_DATA_API_BASE_URL": HOST, "MOVEWORKS_DATA_API_KEY": "k"})
    session = FakeSession(handler)
    return DataApiClient(config, session=session, sleep=lambda s: None), session


def test_happy_path_against_a_fake_server():
    pages = {
        f"{V1BETA2}/audit-logs": {
            "value": [audit("a1", "2026-11-10T10:00:05Z"), audit("a2", "2026-11-10T10:01:00Z")],
            "@odata.nextLink": f"{V1BETA2}/audit-logs?$skiptoken=1",
        },
        f"{V1BETA2}/audit-logs?$skiptoken=1": {
            "value": [audit("a2", "2026-11-10T10:01:00Z"), audit("a3", "2026-11-10T11:00:00Z")]
        },
    }

    def handler(url):
        if "$filter=" in url:
            return FakeResponse(200, {"value": []})
        return FakeResponse(200, pages[url]) if url in pages else FakeResponse(404, text="not found")

    client, session = client_for(handler)
    sink = DuckDBSink(":memory:")
    result = run_sync(client, sink, entities=["audit-logs"], now=lambda: NOW, reconcile=True)
    assert result.ok and result.entities[0].rows_fetched == 4 and result.entities[0].api_count is None
    assert sink.query("SELECT id FROM v_audit_logs ORDER BY id")[1] == [("a1",), ("a2",), ("a3",)]
    assert sink.query("SELECT watermark FROM sync_state")[1] == [(datetime(2026, 11, 10, 11, 0),)]
    assert not any("$count" in url for url, _ in session.gets)

    run_sync(client, sink, entities=["audit-logs"], now=lambda: NOW)
    assert session.gets[-1][0] == f"{V1BETA2}/audit-logs?$filter=ingested_time%20ge%20'2026-11-07T11:00:00Z'"
    sink.close()


def test_403_skips_audit_logs_and_the_run_still_succeeds():
    def handler(url):
        if url.startswith(V1BETA2):
            return FakeResponse(403, {"code": "REQUEST_ACCESS_DENIED"})
        return FakeResponse(200, {"value": [user("u1")]})

    client, _ = client_for(handler)
    sink = DuckDBSink(":memory:")
    result = run_sync(client, sink, entities=["users", "audit-logs"], now=lambda: NOW)
    assert result.ok
    assert [(e.entity, e.status) for e in result.entities] == [
        ("users", "success"),
        ("audit-logs", "skipped"),
    ]
    runs = dict(sink.query("SELECT entity, status FROM sync_runs")[1])
    assert runs == {"users": "success", "audit-logs": "skipped"}
    sink.close()


def test_403_on_a_default_entity_still_fails():
    client, _ = client_for(lambda url: FakeResponse(403, {"code": "REQUEST_ACCESS_DENIED"}))
    sink = DuckDBSink(":memory:")
    result = run_sync(client, sink, entities=["users"], now=lambda: NOW)
    assert not result.ok and result.entities[0].status == "failed"
    sink.close()


def test_audit_logs_are_opt_in_and_have_no_count():
    assert "audit-logs" not in schema.DEFAULT_ENTITY_ORDER and "audit-logs" in schema.ALL_ENTITIES
    client, _ = client_for(lambda url: FakeResponse(200, {"value": []}))
    assert client.entity_url("audit-logs") == f"{V1BETA2}/audit-logs"
    assert client.entity_url("interactions") == f"{V1}/interactions"
    with pytest.raises(DataApiError):
        client.count("audit-logs")
