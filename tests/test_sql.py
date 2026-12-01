"""Every query in sql/ runs on the synthetic sample data and returns rows."""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pytest

from moveworks_data_api.schema import ENTITIES
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import load_sample, read_sample_payload, run_sync

REPO = Path(__file__).resolve().parent.parent
SQL_FILES = sorted((REPO / "sql").glob("[0-9][0-9]_*.sql"))
SAMPLE = REPO / "sample_data"


@pytest.fixture(scope="module")
def sample_sink():
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    yield sink
    sink.close()


def sample_texts():
    return [json.dumps(read_sample_payload(SAMPLE, name)) for name in ENTITIES]


def test_use_case_queries():
    assert len(SQL_FILES) == 10


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda p: p.name)
def test_query_returns_rows(sample_sink, path):
    columns, rows = sample_sink.query(path.read_text().strip().rstrip(";"))
    assert columns
    assert rows, f"{path.name} returned no rows on sample data"


def test_views_reload_idempotently(sample_sink):
    load_sample(sample_sink, SAMPLE)
    _, rows = sample_sink.query("SELECT count(*), count(DISTINCT id) FROM interactions")
    assert rows[0][0] == rows[0][1]


def test_sample_files_match_schema():
    for name, entity in ENTITIES.items():
        payload = read_sample_payload(SAMPLE, name)
        assert "@odata.context" in payload and payload["value"]
        for record in payload["value"]:
            assert set(record) == set(entity.column_names), name


def test_sample_has_no_real_email_domains():
    emails = set()
    for text in sample_texts():
        emails |= set(re.findall(r"[\w.+-]+@([\w-]+(?:\.[\w-]+)+)", text))
    assert emails == {"example.com"}


def test_sample_urls_use_example_domains():
    hosts = set()
    for text in sample_texts():
        hosts |= set(re.findall(r"https?://([^/\"]+)", text))
    assert hosts and all(h == "example.com" or h.endswith(".example.com") for h in hosts)


def test_sample_data_is_reproducible(tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "make_sample_data", REPO / "scripts" / "make_sample_data.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    gen = module.Generator()
    gen.build()
    gen.write(tmp_path)
    for name in ENTITIES:
        assert read_sample_payload(tmp_path, name) == read_sample_payload(SAMPLE, name), name


def test_sample_data_stays_small():
    assert sum(p.stat().st_size for p in SAMPLE.iterdir()) < 10 * 1024 * 1024


class _StaticClient:
    def __init__(self, data):
        self.data = data

    def iter_pages(self, entity, filter_expr=None):
        from moveworks_data_api.client import Page

        yield Page(self.data.get(entity, []), None, None)


def _row(id_, actor, type_, parent=None, label=None, detail=None):
    return {
        "id": id_,
        "conversation_id": "c1",
        "user_id": "u1",
        "parent_interaction_id": parent,
        "actor": actor,
        "label": label,
        "type": type_,
        "platform": "slack",
        "detail": detail or {},
        "created_time": "2026-11-10T10:00:00Z",
        "last_updated_time": "2026-11-11T03:00:00Z",
    }


@pytest.fixture
def server_shaped_sink():
    """Forms point at the bot message that showed them, the way the API returns them."""
    interactions = [
        _row("t1", "user", "INTERACTION_TYPE_FREE_TEXT", detail={"content": "vpn down", "domain": "IT"}),
        _row("b1", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="t1", detail={"content": "No answer."}),
        _row(
            "f1",
            "user",
            "INTERACTION_TYPE_UIFORM_SUBMISSION",
            parent="b1",
            label="handoff",
            detail={"detail": "File IT Ticket"},
        ),
        _row("t2", "user", "INTERACTION_TYPE_FREE_TEXT", detail={"content": "laptop", "domain": "IT"}),
        _row("b2", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="t2", detail={"content": "Opened."}),
        _row(
            "f2",
            "user",
            "INTERACTION_TYPE_UIFORM_SUBMISSION",
            parent="b2",
            label="file_ticket",
            detail={"detail": "INC0000001"},
        ),
        _row("t3", "user", "INTERACTION_TYPE_FREE_TEXT", detail={"content": "pto", "domain": "HR"}),
        _row("b3", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="t3", detail={"content": "10 days."}),
    ]
    calls = [
        {
            "id": f"p{n}",
            "conversation_id": "c1",
            "interaction_id": turn,
            "user_id": "u1",
            "plugin_name": "Knowledge Base",
            "served": False,
            "used": False,
            "created_time": "2026-11-10T10:00:00Z",
            "last_updated_time": "2026-11-11T03:00:00Z",
        }
        for n, turn in enumerate(["t1", "t2", "t3"])
    ]
    sink = DuckDBSink(":memory:")
    client = _StaticClient({"interactions": interactions, "plugin-calls": calls})
    run_sync(client, sink, entities=["interactions", "plugin-calls"], now=lambda: datetime(2026, 11, 12))
    yield sink
    sink.close()


def _run(sink, name):
    columns, rows = sink.query((REPO / "sql" / name).read_text().strip().rstrip(";"))
    return [dict(zip(columns, row, strict=True)) for row in rows]


def test_forms_resolve_through_the_bot_reply_to_the_turn(server_shaped_sink):
    _, rows = server_shaped_sink.query("SELECT id, turn_interaction_id FROM v_form_submissions ORDER BY id")
    assert rows == [("f1", "t1"), ("f2", "t2")]


def test_escalations_count_forms_shown_by_a_bot_reply(server_shaped_sink):
    totals = {r["domain"]: r for r in _run(server_shaped_sink, "04_escalations_and_deflection.sql")}
    assert totals["IT"]["ticket_forms"] == 1
    assert totals["IT"]["in_chat_ticket_forms"] == 1
    assert totals["IT"]["deflected"] == 1
    assert totals["HR"]["deflected"] == 1

    ranked = _run(server_shaped_sink, "05_where_to_invest.sql")
    assert sum(r["escalated"] for r in ranked) == 2


def test_sample_forms_point_at_bot_replies(sample_sink):
    _, rows = sample_sink.query(
        "SELECT DISTINCT p.actor FROM v_form_submissions f "
        "JOIN v_interactions p ON p.id = f.parent_interaction_id"
    )
    assert rows == [("bot",)]


def test_sample_feedback_values_are_uppercase(sample_sink):
    _, rows = sample_sink.query(
        "SELECT DISTINCT detail_detail FROM v_interactions WHERE label = 'feedback' "
        "UNION SELECT DISTINCT detail_resource_id FROM v_interactions "
        "WHERE type = 'INTERACTION_TYPE_LINK_CLICK' AND UPPER(detail_resource_id) IN ('HELPFUL', 'UNHELPFUL')"
    )
    assert {r[0] for r in rows} == {"HELPFUL", "UNHELPFUL"}


def test_forms_resolve_to_the_nearest_free_text_turn():
    interactions = [
        _row("t1", "user", "INTERACTION_TYPE_FREE_TEXT", detail={"content": "laptop", "domain": "IT"}),
        _row("b1", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="t1"),
        _row("k1", "user", "INTERACTION_TYPE_BUTTON_CLICK", parent="b1", detail={"content": "Confirm"}),
        _row("b2", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="k1"),
        _row(
            "f1",
            "user",
            "INTERACTION_TYPE_UIFORM_SUBMISSION",
            parent="b2",
            label="handoff",
            detail={"detail": "File IT Ticket"},
        ),
    ]
    sink = DuckDBSink(":memory:")
    try:
        run_sync(
            _StaticClient({"interactions": interactions}),
            sink,
            entities=["interactions"],
            now=lambda: datetime(2026, 11, 12),
        )
        assert sink.query("SELECT turn_interaction_id FROM v_form_submissions")[1] == [("t1",)]
        assert _run(sink, "04_escalations_and_deflection.sql")[0]["ticket_forms"] == 1
    finally:
        sink.close()
