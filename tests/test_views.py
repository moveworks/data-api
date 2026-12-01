"""One view source rendered for DuckDB and Snowflake; surface mapping; Power BI star schema."""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path

import pytest

from moveworks_data_api.cli import main
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import load_sample
from moveworks_data_api.views import render, render_all

SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
POWER_BI = ["fact_conversations", "fact_interactions", "fact_plugin_calls", "fact_plugin_resources",
            "dim_users", "dim_plugin", "dim_date"]  # fmt: skip


@pytest.fixture(scope="module")
def sample():
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    yield sink
    sink.close()


def code_only(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def test_render_detail_keys_per_dialect():
    sql = "SELECT {{text(detail, 'ticket_id')}}, {{json(detail, 'file_types')}}"
    assert (
        render(sql, "duckdb")
        == "SELECT json_extract_string(detail, '$.ticket_id'), json_extract(detail, '$.file_types')"
    )
    assert render(sql, "snowflake") == "SELECT detail:ticket_id::VARCHAR, detail:file_types"
    with pytest.raises(ValueError):
        render("{{unknown(x)}}", "duckdb")


def test_snowflake_views_use_no_duckdb_functions():
    sql = code_only(render_all("snowflake"))
    for duckdb_only in ("json_extract", "generate_series", "strftime", "INTERVAL 1 DAY", "{{"):
        assert duckdb_only not in sql
    assert "TABLE(GENERATOR(" in sql and "detail:channel_name::VARCHAR" in sql
    assert sql.count("CREATE OR REPLACE VIEW") == render_all("duckdb").count("CREATE OR REPLACE VIEW")


def test_every_view_is_created(sample):
    names = {r[0] for r in sample.query("SELECT view_name FROM duckdb_views() WHERE NOT internal")[1]}
    expected = set(re.findall(r"CREATE OR REPLACE VIEW (\w+)", render_all("duckdb")))
    assert expected <= names


@pytest.mark.parametrize("view", POWER_BI)
def test_power_bi_views_return_rows(sample, view):
    assert sample.query(f"SELECT count(*) FROM {view}")[1][0][0] > 0


def test_facts_keep_one_row_per_source_row(sample):
    pairs = {
        "fact_interactions": "interactions",
        "fact_plugin_calls": "plugin_calls",
        "fact_conversations": "conversations",
        "fact_plugin_resources": "plugin_resources",
    }
    for fact, table in pairs.items():
        assert (
            sample.query(f"SELECT count(*) FROM {fact}")[1]
            == sample.query(f"SELECT count(*) FROM {table}")[1]
        )


def test_dim_date_is_contiguous_and_covers_facts(sample):
    days = [r[0] for r in sample.query("SELECT date FROM dim_date ORDER BY date")[1]]
    assert all(b - a == timedelta(days=1) for a, b in zip(days, days[1:], strict=False))
    lo, hi = sample.query("SELECT MIN(created_date), MAX(created_date) FROM fact_interactions")[1][0]
    assert days[0] <= lo and days[-1] >= hi


def test_surface_mapping_passes_unknown_values_through():
    sink = DuckDBSink(":memory:")
    sink.setup()
    sink.con.execute(
        "INSERT INTO interactions (id, conversation_id, platform) VALUES "
        "('1', 'c', 'slack'), ('2', 'c', 'msteams'), ('3', 'c', 'web'), ('4', 'c', 'movewebchat'), "
        "('5', 'c', 'employeeworks'), ('6', 'c', 'conversationsrestapi'), ('7', 'c', 'webex'), "
        "('8', 'c', NULL)"
    )
    from moveworks_data_api.sync import apply_views

    apply_views(sink)
    mapped = dict(sink.query("SELECT id, surface FROM v_interactions")[1])
    assert mapped == {
        "1": "Slack", "2": "Microsoft Teams", "3": "Web app", "4": "Embedded web chat",
        "5": "EmployeeWorks web app", "6": "Conversations API", "7": "webex", "8": None,
    }  # fmt: skip
    sink.close()


def test_conversation_surface_comes_from_interactions(sample):
    rows = sample.query(
        "SELECT s.surface, count(*) FROM v_conversation_surface s GROUP BY 1 ORDER BY 2 DESC"
    )[1]
    surfaces = {r[0] for r in rows}
    assert {"Slack", "Microsoft Teams", "Conversations API"} <= surfaces
    capi = sample.query(
        "SELECT DISTINCT assistant_name FROM v_conversation_surface WHERE surface = 'Conversations API'"
    )[1]
    assert len(capi) > 1


def test_new_detail_columns(sample):
    assert sample.query("SELECT count(*) FROM v_conversations WHERE detail_content IS NOT NULL")[1][0][0] > 0
    assert sample.query("SELECT count(*) FROM v_conversations WHERE detail_source IS NOT NULL")[1][0][0] > 0
    assert (
        sample.query("SELECT count(*) FROM v_interactions WHERE detail_file_types IS NOT NULL")[1][0][0] > 0
    )
    assert (
        sample.query("SELECT count(*) FROM v_plugin_resources WHERE detail_snippet IS NOT NULL")[1][0][0] > 0
    )
    assert (
        sample.query(
            "SELECT count(*) FROM v_plugin_resources "
            "WHERE type = 'RESOURCE_TYPE_HANDOFF' AND detail_external_system IS NOT NULL"
        )[1][0][0]
        > 0
    )


def test_views_print_command(capsys):
    assert main(["views", "--print", "--dialect", "snowflake"]) == 0
    out = capsys.readouterr().out
    assert "CREATE OR REPLACE VIEW fact_interactions" in out and "json_extract" not in code_only(out)
