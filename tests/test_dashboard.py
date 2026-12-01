"""Dashboard query layer and API: every view's queries, filters, parameter safety and partial data."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from moveworks_data_api.dashboard import (
    EMPTY_NOTE,
    Dashboard,
    ParamError,
    make_server,
    parse_params,
    query_names,
)
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import load_sample

SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
DRILL_PARAMS = {"plugin": "Knowledge Base", "topic": "vpn"}


def rows_of(result: dict) -> list[dict]:
    return [dict(zip(result["columns"], row, strict=True)) for row in result["rows"]]


@pytest.fixture(scope="module")
def sample():
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    dashboard = Dashboard(sink)
    yield dashboard
    sink.close()


@pytest.fixture(scope="module")
def conversation_id(sample):
    return sample.run("escalations_questions")["rows"][0][-1]


def params_for(name: str, conversation_id: str) -> dict:
    params = dict(DRILL_PARAMS)
    if name in ("conversation_header", "conversation_timeline"):
        params["conversation_id"] = conversation_id
    return params


@pytest.mark.parametrize("name", query_names())
def test_every_query_returns_rows_on_sample(sample, conversation_id, name):
    result = sample.run(name, params_for(name, conversation_id))
    assert result["columns"], name
    assert result["rows"], f"{name} returned no rows on sample data"
    json.dumps(result)


@pytest.mark.parametrize("name", query_names())
def test_every_query_handles_an_empty_period(sample, conversation_id, name):
    params = {
        **params_for(name, conversation_id),
        **parse_params({"start": ["2001-01-01"], "end": ["2001-01-07"]}),
    }
    result = sample.run(name, params)
    json.dumps(result)
    if not result["rows"]:
        assert result["note"] == EMPTY_NOTE


def test_unknown_query(sample):
    with pytest.raises(KeyError):
        sample.run("../views")


def test_kpis_compare_with_prior_period(sample):
    range_row = rows_of(sample.run("meta_range"))[0]
    params = parse_params({"start": ["2026-10-19"], "end": [range_row["last_day"]]})
    assert params["prev_start"] == "2026-09-21" and params["prev_end"] == "2026-10-18"
    periods = {r["period"]: r for r in rows_of(sample.run("overview_kpis", params))}
    assert set(periods) == {"current", "prior"}
    assert periods["current"]["questions"] > 0 and periods["prior"]["questions"] > 0


def test_kpis_without_dates_have_no_prior_row(sample):
    assert [r["period"] for r in rows_of(sample.run("overview_kpis"))] == ["current"]


def test_platform_filter_narrows_every_scoped_count(sample):
    everything = rows_of(sample.run("adoption_mix"))
    slack_users = next(
        r["users"] for r in everything if r["dimension"] == "platform" and r["value"] == "slack"
    )
    narrowed = rows_of(sample.run("adoption_mix", {"platform": "slack"}))
    platforms = [r for r in narrowed if r["dimension"] == "platform"]
    assert platforms == [
        {
            "dimension": "platform",
            "value": "slack",
            "users": slack_users,
            "interactions": platforms[0]["interactions"],
        }
    ]
    for row in rows_of(sample.run("conversation_list", {"platform": "slack"})):
        assert row["platform"] == "slack"


def test_domain_and_route_filters(sample):
    for row in rows_of(sample.run("escalations_by_domain", {"domain": "HR"})):
        assert row["domain"] == "HR"
    routes = {r["route"] for r in rows_of(sample.run("conversation_list", {"route": "Notification"}))}
    assert routes == {"Notification"}


def test_assistant_filter(sample):
    rows = rows_of(
        sample.run("plugin_breakdown", {"plugin": "Knowledge Base", "assistant": "Benefits Assistant"})
    )
    assistants = {r["value"] for r in rows if r["dimension"] == "assistant"}
    assert assistants == {"Benefits Assistant"}


def test_drill_down_reaches_the_conversation(sample):
    call = rows_of(sample.run("plugin_calls", {"plugin": "Knowledge Base", "outcome": "failed"}))[0]
    assert call["outcome"] == "failed"
    timeline = rows_of(sample.run("conversation_timeline", {"conversation_id": call["conversation_id"]}))
    calls = [r for r in timeline if r["item"] == "plugin_call" and r["plugin_name"] == "Knowledge Base"]
    assert any(c["type"] == "failed" for c in calls)
    assert any(r["item"] == "interaction" and r["text"] == call["question"] for r in timeline)


def test_topic_narrows_knowledge_views(sample):
    for row in rows_of(sample.run("knowledge_gap_questions", {"topic": "vpn"})):
        assert row["topic"] == "vpn"
    articles = rows_of(sample.run("knowledge_articles", {"topic": "vpn"}))
    assert articles and all("vpn" in r["topics"] for r in articles)
    assert any(r["cited"] == 0 for r in articles)


def test_names_only_when_asked(sample):
    hidden = rows_of(sample.run("adoption_top_users"))
    shown = rows_of(sample.run("adoption_top_users", {"show_names": True}))
    assert all(r["name"] is None for r in hidden)
    assert all(r["name"] for r in shown)


@pytest.mark.parametrize(
    "value", ["'; DROP TABLE interactions; --", "x' OR '1'='1", "%' UNION SELECT * FROM users --", "$start"]
)
def test_request_values_are_parameters_not_sql(sample, value):
    for name, key in (
        ("conversation_list", "search"),
        ("plugin_calls", "plugin"),
        ("conversation_list", "domain"),
    ):
        result = sample.run(name, parse_params({key: [value]}))
        assert result["rows"] == []
    assert sample.sink.query("SELECT COUNT(*) FROM interactions")[1][0][0] > 0


def test_parse_params_rejects_bad_input():
    with pytest.raises(ParamError):
        parse_params({"start": ["2026-13-01"]})
    with pytest.raises(ParamError):
        parse_params({"start": ["2026-11-02"], "end": ["2026-11-01"]})
    with pytest.raises(ParamError):
        parse_params({"limit": ["5"]})
    with pytest.raises(ParamError):
        parse_params({"outcome": ["success; DROP"]})
    with pytest.raises(ParamError):
        parse_params({"search": ["x" * 201]})


def test_parse_params_treats_blank_as_no_filter():
    assert parse_params({"platform": [""], "domain": ["  "]}) == {}
    assert parse_params({"show_names": ["1"]}) == {"show_names": True}


def test_empty_database():
    sink = DuckDBSink(":memory:")
    try:
        dashboard = Dashboard(sink)
        for name in query_names():
            result = dashboard.run(name, {"conversation_id": "x", "plugin": "y"})
            assert result["rows"] == [] or name == "overview_kpis"
            json.dumps(result)
    finally:
        sink.close()


@pytest.mark.parametrize("missing", ["empty", "dropped"])
def test_only_conversations_and_interactions_synced(missing):
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    for table in ("users", "plugin_calls", "plugin_resources"):
        sink.con.execute(f"DELETE FROM {table}" if missing == "empty" else f"DROP TABLE {table}")
    try:
        dashboard = Dashboard(sink)
        results = {name: dashboard.run(name) for name in query_names()}
        for name in (
            "overview_daily",
            "adoption_daily",
            "adoption_weekly",
            "escalations_trend",
            "feedback_csat",
        ):
            assert results[name]["rows"], name
        for name in ("plugins_list", "knowledge_articles", "overview_attention"):
            assert results[name]["rows"] == [] and results[name]["note"] == EMPTY_NOTE
    finally:
        sink.close()


@pytest.fixture
def server(sample):
    httpd = make_server(sample, 0, "test")
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


def fetch(url: str) -> tuple[int, bytes]:
    try:
        with urllib.request.urlopen(url) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def test_server_binds_to_loopback(sample):
    httpd = make_server(sample, 0, "test")
    try:
        assert httpd.server_address[0] == "127.0.0.1"
    finally:
        httpd.server_close()


def test_server_routes(server):
    status, body = fetch(f"{server}/api/plugins_list?start=2026-10-19&end=2026-11-15&platform=slack")
    assert status == 200 and json.loads(body)["rows"]
    assert fetch(f"{server}/")[0] == 200
    assert fetch(f"{server}/app.js")[0] == 200
    assert fetch(f"{server}/api/plugins_list?start=nope")[0] == 400
    assert fetch(f"{server}/api/plugins_list?sql=SELECT")[0] == 400
    assert fetch(f"{server}/api/_macros")[0] == 404
    assert fetch(f"{server}/../pyproject.toml")[0] == 404


def test_database_without_views(tmp_path):
    path = str(tmp_path / "empty.duckdb")
    DuckDBSink(path).setup()
    sink = DuckDBSink(path, read_only=True)
    try:
        dashboard = Dashboard(sink)
        assert dashboard.run("plugins_list") == {"columns": [], "rows": [], "note": EMPTY_NOTE}
    finally:
        sink.close()


def test_plugins_list_is_option_a(sample):
    result = sample.run("plugins_list")
    assert result["columns"][:6] == [
        "plugin_name",
        "calls",
        "success_rate",
        "success",
        "incomplete",
        "failed",
    ]
    rows = rows_of(result)
    rates = [r["success_rate"] for r in rows]
    assert rates == sorted(rates)
    for r in rows:
        assert r["success"] + r["incomplete"] + r["failed"] == r["calls"]
        assert len(r["weekly_success_rate"]) >= 1


def test_custom_knowledge_plugin_is_detected():
    """A plugin not in the name list counts as knowledge once it returns knowledge articles."""
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    sink.con.execute(
        "UPDATE plugin_calls SET plugin_name = 'Policy Finder' WHERE plugin_name = 'Enterprise Search'"
    )
    from moveworks_data_api.sync import apply_views

    apply_views(sink)
    dashboard = Dashboard(sink)
    names = {r[0] for r in sink.con.execute("SELECT plugin_name FROM knowledge_plugins()").fetchall()}
    assert "Policy Finder" in names
    questions = rows_of(dashboard.run("knowledge_gap_questions"))
    assert any(r["plugin_name"] == "Policy Finder" for r in questions)
    sink.close()


def test_handoff_plugins_count_as_escalation_plugins(sample):
    names = {r[0] for r in sample.sink.con.execute("SELECT plugin_name FROM escalation_plugins()").fetchall()}
    assert {"Create Ticket", "Start Live Agent Chat"} <= names


def test_knowledge_topics_report_answered_searches(sample):
    rows = rows_of(sample.run("knowledge_topics"))
    assert sum(r["answered"] for r in rows) > 0


def test_escalations_count_forms_shown_by_a_bot_reply():
    from datetime import datetime

    from moveworks_data_api.client import Page
    from moveworks_data_api.sync import run_sync

    def row(id_, actor, type_, parent=None, label=None, detail=None):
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

    form = "INTERACTION_TYPE_UIFORM_SUBMISSION"
    interactions = [
        row("t1", "user", "INTERACTION_TYPE_FREE_TEXT", detail={"content": "vpn down", "domain": "IT"}),
        row("b1", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="t1"),
        row("f1", "user", form, parent="b1", label="handoff", detail={"detail": "Live Agent chat request"}),
        row("t2", "user", "INTERACTION_TYPE_FREE_TEXT", detail={"content": "laptop", "domain": "IT"}),
        row("b2", "bot", "INTERACTION_TYPE_BOT_MESSAGE", parent="t2"),
        row("f2", "user", form, parent="b2", label="file_ticket", detail={"detail": "INC0000001"}),
    ]

    class Client:
        def iter_pages(self, entity, filter_expr=None):
            yield Page(interactions if entity == "interactions" else [], None, None)

    sink = DuckDBSink(":memory:")
    try:
        run_sync(Client(), sink, entities=["interactions"], now=lambda: datetime(2026, 11, 12))
        totals = rows_of(Dashboard(sink).run("escalations_trend"))
        assert sum(r["ticket"] for r in totals) == 1
        assert sum(r["live_agent"] for r in totals) == 1
        assert sum(r["deflected"] for r in totals) == 0
    finally:
        sink.close()
