"""One view source rendered for DuckDB and Snowflake; Power BI star schema."""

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


def test_views_print_command(capsys):
    assert main(["views", "--print", "--dialect", "snowflake"]) == 0
    out = capsys.readouterr().out
    assert "CREATE OR REPLACE VIEW fact_interactions" in out and "json_extract" not in code_only(out)
