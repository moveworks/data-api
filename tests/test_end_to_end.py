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


def test_query_without_synced_data_fails_and_creates_nothing(tmp_path, capsys):
    from moveworks_data_api.cli import main

    path = tmp_path / "missing.duckdb"
    assert main(["query", "sql/01_plugin_failures.sql", "--duckdb-path", str(path)]) == 2
    assert f"No synced data at {path}. Run sync or load-sample first." in capsys.readouterr().err
    assert not path.exists()

    DuckDBSink(str(path)).close()
    assert main(["query", "sql/01_plugin_failures.sql", "--duckdb-path", str(path)]) == 2
    assert "No synced data" in capsys.readouterr().err


def test_query_formats_and_escapes_newlines(tmp_path, capsys):
    import csv
    import io
    import json

    from moveworks_data_api.cli import main

    path = str(tmp_path / "s.duckdb")
    assert main(["load-sample", "--duckdb-path", path]) == 0
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT 'line one' || chr(10) || 'line two' AS reply, 2 AS n")
    capsys.readouterr()

    assert main(["query", str(sql), "--duckdb-path", path]) == 0
    assert "line one\\nline two" in capsys.readouterr().out

    assert main(["query", str(sql), "--duckdb-path", path, "--format", "csv"]) == 0
    assert list(csv.reader(io.StringIO(capsys.readouterr().out))) == [
        ["reply", "n"],
        ["line one\nline two", "2"],
    ]

    assert main(["query", str(sql), "--duckdb-path", path, "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out) == [{"reply": "line one\nline two", "n": 2}]


def test_verbose_flag_before_or_after_the_command():
    from moveworks_data_api.cli import build_parser

    parser = build_parser()
    assert parser.parse_args(["-v", "status"]).verbose
    assert parser.parse_args(["status", "-v"]).verbose
    assert not parser.parse_args(["status"]).verbose


def test_query_json_types_and_limit_validation(tmp_path, capsys):
    import json

    import pytest

    from moveworks_data_api.cli import main

    path = str(tmp_path / "s.duckdb")
    assert main(["load-sample", "--duckdb-path", path]) == 0
    sql = tmp_path / "q.sql"
    sql.write_text(
        "SELECT CAST(1.5 AS DECIMAL(5, 1)) AS d, CAST('nan' AS DOUBLE) AS x, external_ids "
        "FROM v_users WHERE external_ids IS NOT NULL LIMIT 1"
    )
    capsys.readouterr()
    assert main(["query", str(sql), "--duckdb-path", path, "--format", "json"]) == 0
    record = json.loads(capsys.readouterr().out)[0]
    assert record["d"] == 1.5 and record["x"] is None
    assert isinstance(record["external_ids"], list)

    with pytest.raises(SystemExit):
        main(["query", str(sql), "--duckdb-path", path, "--limit", "-3"])


def test_query_on_an_outdated_database_asks_for_views(tmp_path, capsys):
    from moveworks_data_api.cli import main

    path = str(tmp_path / "old.duckdb")
    assert main(["load-sample", "--duckdb-path", path]) == 0
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT column_from_a_newer_version FROM v_interactions")
    capsys.readouterr()
    assert main(["query", str(sql), "--duckdb-path", path]) == 2
    err = capsys.readouterr().err
    assert "moveworks-data-api views" in err and "Traceback" not in err
