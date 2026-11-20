"""Client, sync and DuckDB together, against a fake server that pages the sample data."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from moveworks_data_api.client import DataApiClient, Throttle
from moveworks_data_api.config import load_config
from moveworks_data_api.schema import DEFAULT_ENTITY_ORDER
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import read_sample_payload, run_sync

from .fakes import FakeClock, FakeResponse, FakeSession

BASE = "https://api.example.com/export/v1/records"
SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
PAGE_SIZE = 500


def paging_server():
    pages: dict[str, dict] = {}
    totals = {}
    for entity in DEFAULT_ENTITY_ORDER:
        rows = read_sample_payload(SAMPLE, entity)["value"]
        totals[entity] = len(rows)
        chunks = [rows[i : i + PAGE_SIZE] for i in range(0, len(rows), PAGE_SIZE)]
        for n, chunk in enumerate(chunks):
            url = f"{BASE}/{entity}" if n == 0 else f"{BASE}/{entity}?$skiptoken=t{n}"
            nxt = f"{BASE}/{entity}?$skiptoken=t{n + 1}" if n + 1 < len(chunks) else ""
            pages[url] = {"@odata.context": "ctx", "value": chunk, "@odata.nextLink": nxt}

    def handler(url: str) -> FakeResponse:
        if "$filter=" in url:
            return FakeResponse(200, {"@odata.context": "ctx", "value": []})
        return FakeResponse(200, pages[url]) if url in pages else FakeResponse(404, text="API not found")

    return handler, totals


def test_full_sync_then_incremental(tmp_path):
    handler, totals = paging_server()
    config = load_config(environ={"MOVEWORKS_DATA_API_BASE_URL": BASE, "MOVEWORKS_DATA_API_KEY": "test-key"})
    clock = FakeClock()
    session = FakeSession(handler)
    client = DataApiClient(
        config, session=session, throttle=Throttle(200, clock=clock, sleep=clock.sleep), sleep=clock.sleep
    )
    sink = DuckDBSink(str(tmp_path / "e2e.duckdb"))
    try:
        result = run_sync(client, sink, now=lambda: datetime(2026, 11, 20))
        assert result.ok
        for entity in result.entities:
            assert entity.rows_fetched == totals[entity.entity]
        _, rows = sink.query("SELECT count(*) FROM interactions")
        assert rows[0][0] == totals["interactions"]

        second = run_sync(client, sink, now=lambda: datetime(2026, 11, 21))
        assert second.ok and all(e.rows_fetched == 0 for e in second.entities)
        filtered = [u for u, _ in session.gets if "$filter=" in u]
        assert len(filtered) == len(DEFAULT_ENTITY_ORDER)
        assert all("last_updated_time%20ge%20'" in u for u in filtered)
        _, rows = sink.query("SELECT count(*) FROM interactions")
        assert rows[0][0] == totals["interactions"]
    finally:
        sink.close()


def test_query_on_a_new_duckdb_file_returns_no_rows(tmp_path, capsys):
    from moveworks_data_api.cli import main

    path = str(tmp_path / "new.duckdb")
    assert main(["query", "sql/01_plugin_failures.sql", "--duckdb-path", path]) == 0
    assert "plugin_name" in capsys.readouterr().out
