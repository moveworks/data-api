from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from moveworks_data_api.client import DataApiError, Page
from moveworks_data_api.schema import ENTITIES
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import incremental_filter, run_sync

NOW = datetime(2026, 11, 20, 12, 0, 0)


class ScriptedClient:
    """Returns canned pages per entity and records the filters it was asked for."""

    def __init__(self, data: dict[str, list[list[dict]]], fail: dict[str, int] | None = None):
        self.data = data
        self.fail = fail or {}
        self.filters: dict[str, list[str | None]] = {}
        self.request_count = 0

    def iter_pages(self, entity, filter_expr=None):
        self.filters.setdefault(entity, []).append(filter_expr)
        for n, records in enumerate(self.data.get(entity, [[]])):
            if self.fail.get(entity) == n:
                raise DataApiError("HTTP 503 after 6 retries", 503)
            yield Page(records, None, None)

    def count(self, entity, filter_expr=None):
        return sum(len(p) for p in self.data.get(entity, [[]]))


@pytest.fixture
def sink():
    s = DuckDBSink(":memory:")
    yield s
    s.close()


def conv(id_, lut, route="DM"):
    return {
        "id": id_,
        "user_id": "u1",
        "route": route,
        "created_time": "2026-11-10T10:00:00Z",
        "last_updated_time": lut,
    }


def table(sink, sql):
    return sink.query(sql)[1]


def test_incremental_filter():
    assert incremental_filter(ENTITIES["interactions"], None, 48) is None
    assert (
        incremental_filter(ENTITIES["interactions"], datetime(2026, 11, 10, 3, 41, 22), 48)
        == "last_updated_time ge '2026-11-08T03:41:22Z'"
    )


def test_first_run_reads_everything_then_overlaps(sink):
    client = ScriptedClient({"conversations": [[conv("c1", "2026-11-10T03:41:00Z")]]})
    result = run_sync(client, sink, entities=["conversations"], now=lambda: NOW)
    assert result.ok
    assert client.filters["conversations"] == [None]

    run_sync(client, sink, entities=["conversations"], now=lambda: NOW)
    assert client.filters["conversations"][1] == "last_updated_time ge '2026-11-07T03:41:00Z'"


def test_upsert_keeps_greatest_last_updated_time(sink):
    first = ScriptedClient({"conversations": [[conv("c1", "2026-11-10T03:41:00Z", route="DM")]]})
    run_sync(first, sink, entities=["conversations"], now=lambda: NOW)

    newer = ScriptedClient(
        {
            "conversations": [
                [conv("c1", "2026-11-11T03:41:00Z", route="Channel"), conv("c2", "2026-11-11T03:41:00Z")]
            ]
        }
    )
    run_sync(newer, sink, entities=["conversations"], now=lambda: NOW)
    assert table(sink, "SELECT id, route FROM conversations ORDER BY id") == [("c1", "Channel"), ("c2", "DM")]

    older = ScriptedClient({"conversations": [[conv("c1", "2026-11-09T03:41:00Z", route="Ticket")]]})
    run_sync(older, sink, entities=["conversations"], now=lambda: NOW)
    assert table(sink, "SELECT route FROM conversations WHERE id = 'c1'") == [("Channel",)]
    assert table(sink, "SELECT watermark FROM sync_state") == [(datetime(2026, 11, 11, 3, 41),)]


def test_duplicate_ids_in_one_batch_are_deduped(sink):
    users = [
        {"id": "u1", "email_addr": "old@example.com", "last_updated_time": "2026-11-01T03:00:00Z"},
        {"id": "u1", "email_addr": "new@example.com", "last_updated_time": "2026-11-03T03:00:00Z"},
        {"id": "u1", "email_addr": "mid@example.com", "last_updated_time": "2026-11-02T03:00:00Z"},
    ]
    client = ScriptedClient({"users": [users[:2], users[2:]]})
    result = run_sync(client, sink, entities=["users"], now=lambda: NOW)
    assert result.entities[0].rows_fetched == 3
    assert result.entities[0].rows_merged == 1
    assert table(sink, "SELECT email_addr FROM users") == [("new@example.com",)]


def test_failed_entity_commits_nothing_and_marks_run_failed(sink):
    good = ScriptedClient({"conversations": [[conv("c1", "2026-11-10T03:41:00Z")]]})
    run_sync(good, sink, entities=["conversations"], now=lambda: NOW)

    flaky = ScriptedClient(
        {
            "conversations": [[conv("c9", "2026-11-12T03:41:00Z")], [conv("c10", "2026-11-12T03:41:00Z")]],
            "users": [[{"id": "u1", "last_updated_time": "2026-11-12T03:41:00Z"}]],
        },
        fail={"conversations": 1},
    )
    result = run_sync(flaky, sink, entities=["conversations", "users"], now=lambda: NOW)
    assert not result.ok
    statuses = {e.entity: e.status for e in result.entities}
    assert statuses == {"conversations": "failed", "users": "success"}
    assert table(sink, "SELECT id FROM conversations") == [("c1",)]
    assert table(sink, "SELECT watermark FROM sync_state WHERE entity = 'conversations'") == [
        (datetime(2026, 11, 10, 3, 41),)
    ]
    runs = table(sink, "SELECT entity, status, error FROM sync_runs WHERE status = 'failed'")
    assert runs[0][0] == "conversations" and "503" in runs[0][2]


def test_sentinels_stored_as_null(sink):
    client = ScriptedClient(
        {
            "plugin-calls": [
                [
                    {
                        "id": "p1",
                        "plugin_name": "",
                        "served": False,
                        "used": False,
                        "plugin_update_time": "1970-01-01T00:00:00",
                        "created_time": "2026-11-10T10:00:00Z",
                        "last_updated_time": "2026-11-11T03:41:00Z",
                    }
                ]
            ]
        }
    )
    run_sync(client, sink, entities=["plugin-calls"], now=lambda: NOW)
    assert table(sink, "SELECT plugin_name, plugin_update_time FROM plugin_calls") == [(None, None)]


def test_reconcile_records_api_count(sink):
    client = ScriptedClient({"conversations": [[conv("c1", "2026-11-10T03:41:00Z")]]})
    result = run_sync(client, sink, entities=["conversations"], reconcile=True, now=lambda: NOW)
    assert result.entities[0].api_count == 1
    assert table(sink, "SELECT api_count FROM sync_runs") == [(1,)]


def test_empty_result_keeps_watermark(sink):
    run_sync(
        ScriptedClient({"conversations": [[conv("c1", "2026-11-10T03:41:00Z")]]}),
        sink,
        entities=["conversations"],
        now=lambda: NOW,
    )
    run_sync(ScriptedClient({"conversations": [[]]}), sink, entities=["conversations"], now=lambda: NOW)
    assert table(sink, "SELECT watermark FROM sync_state") == [(datetime(2026, 11, 10, 3, 41),)]


def interaction(id_, created):
    return {"id": id_, "created_time": created, "last_updated_time": "2026-11-19T03:41:00Z"}


def test_missing_day_check(sink):
    days = ["2026-11-10", "2026-11-11", "2026-11-13", "2026-11-14", "2026-11-15", "2026-11-17"]
    client = ScriptedClient(
        {"interactions": [[interaction(f"i{n}", f"{d}T12:00:00Z") for n, d in enumerate(days)]]}
    )
    result = run_sync(client, sink, entities=["interactions"], now=lambda: datetime(2026, 11, 18, 6, 0))
    # 11-12 and 11-16 are missing; 11-17 is not due until 23:00 UTC on 11-18.
    assert [d.isoformat() for d in result.entities[0].missing_days] == ["2026-11-12", "2026-11-16"]
    assert result.ok
    assert table(sink, "SELECT missing_days FROM sync_runs") == [("2026-11-12,2026-11-16",)]


def test_missing_day_check_ignores_days_before_first_data(sink):
    client = ScriptedClient({"interactions": [[interaction("i1", "2026-11-15T12:00:00Z")]]})
    result = run_sync(client, sink, entities=["interactions"], now=lambda: datetime(2026, 11, 17, 0, 0))
    assert result.entities[0].missing_days == []


def _day(n):
    return datetime(2026, 10, 1, 6, 0) + timedelta(days=n)


def test_first_run_has_no_gap_check(sink):
    client = ScriptedClient({"conversations": [[conv("c1", "2026-01-01T03:41:00Z")]]})
    assert run_sync(client, sink, entities=["conversations"], now=lambda: NOW).ok


def test_quiet_entity_never_trips_the_gap_check(sink):
    first = ScriptedClient({"conversations": [[conv("c1", "2026-10-01T03:41:00Z")]]})
    assert run_sync(first, sink, entities=["conversations"], now=lambda: _day(0)).ok
    for n in range(1, 41):
        result = run_sync(ScriptedClient({}), sink, entities=["conversations"], now=lambda n=n: _day(n))
        assert result.ok, n


def test_stopped_syncs_trip_the_gap_check(sink):
    first = ScriptedClient({"conversations": [[conv("c1", "2026-10-01T03:41:00Z")]]})
    run_sync(first, sink, entities=["conversations"], now=lambda: _day(0))
    client = ScriptedClient({"conversations": [[conv("c2", "2026-11-01T03:41:00Z")]]})
    result = run_sync(client, sink, entities=["conversations"], now=lambda: _day(31))
    assert not result.ok
    assert result.entities[0].status == "gap"
    assert "--accept-gap" in result.entities[0].error
    assert "conversations" not in client.filters
    assert table(sink, "SELECT id FROM conversations") == [("c1",)]
    runs = table(sink, "SELECT status, error FROM sync_runs ORDER BY started_at DESC LIMIT 1")
    assert runs[0][0] == "gap" and "30 days" in runs[0][1]


def test_accept_gap_then_the_next_run_is_clean(sink):
    run_sync(
        ScriptedClient({"conversations": [[conv("c1", "2026-10-01T03:41:00Z")]]}),
        sink,
        entities=["conversations"],
        now=lambda: _day(0),
    )
    accepted = run_sync(
        ScriptedClient({}), sink, entities=["conversations"], accept_gap=True, now=lambda: _day(31)
    )
    assert accepted.ok
    runs = table(sink, "SELECT status, error FROM sync_runs ORDER BY started_at DESC LIMIT 1")
    assert runs[0][0] == "success" and runs[0][1].startswith("Gap accepted")
    assert run_sync(ScriptedClient({}), sink, entities=["conversations"], now=lambda: _day(32)).ok


def test_sync_exits_non_zero_on_a_gap(tmp_path, monkeypatch):
    from moveworks_data_api import cli

    path = str(tmp_path / "gap.duckdb")
    seeded = DuckDBSink(path)
    run_sync(
        ScriptedClient({"conversations": [[conv("c1", "2026-01-01T03:41:00Z")]]}),
        seeded,
        entities=["conversations"],
        now=lambda: datetime(2026, 1, 2),
    )
    seeded.close()
    monkeypatch.setattr(cli, "DataApiClient", lambda config: ScriptedClient({}))
    env = {"MOVEWORKS_DATA_API_KEY": "k", "MOVEWORKS_DATA_API_DUCKDB_PATH": path}
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    assert cli.main(["sync", "--entities", "conversations"]) == 1
