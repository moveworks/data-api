"""One view source rendered for DuckDB and Snowflake; Power BI star schema."""

from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path

import pytest

from moveworks_data_api.cli import main
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import load_sample
from moveworks_data_api.views import FACTS, POWER_BI_RELATIONSHIPS, render, render_all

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


def test_plugin_call_outcomes_match_served_and_used(sample):
    rows = sample.query(
        "SELECT outcome, served, used, is_served, is_used, is_unsuccessful, count(*) "
        "FROM fact_plugin_calls GROUP BY ALL ORDER BY outcome"
    )[1]
    assert [r[:6] for r in rows] == [
        ("served_not_used", True, False, 1, 0, 0),
        ("unsuccessful", False, False, 0, 0, 1),
        ("used", True, True, 1, 1, 0),
    ]


def test_dim_date_is_contiguous_and_covers_facts(sample):
    days = [r[0] for r in sample.query("SELECT date FROM dim_date ORDER BY date")[1]]
    assert all(b - a == timedelta(days=1) for a, b in zip(days, days[1:], strict=False))
    for fact in FACTS:
        lo, hi = sample.query(f"SELECT MIN(created_date), MAX(created_date) FROM {fact}")[1][0]
        assert days[0] <= lo and days[-1] >= hi, fact


def test_dim_date_starts_at_a_conversation_older_than_every_interaction():
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    sink.con.execute(
        "INSERT INTO conversations (id, user_id, created_time, last_updated_time) "
        "VALUES ('old-conv', 'u-old', TIMESTAMP '2026-08-01 09:00:00', TIMESTAMP '2026-11-10 09:00:00')"
    )
    first_day = sink.query("SELECT MIN(date) FROM dim_date")[1][0][0]
    assert first_day == date(2026, 8, 1)
    assert sink.query(
        "SELECT count(*) FROM fact_conversations f LEFT JOIN dim_date d ON d.date = f.created_date "
        "WHERE d.date IS NULL"
    )[1] == [(0,)]
    sink.close()


def test_dim_date_weeks_start_monday_and_weekends_are_iso(sample):
    rows = sample.query(
        "SELECT date, week_start, day_of_week, is_weekend FROM dim_date "
        "WHERE date IN (DATE '2026-11-09', DATE '2026-11-14', DATE '2026-11-15') ORDER BY date"
    )[1]
    monday = date(2026, 11, 9)
    assert rows == [
        (monday, monday, 1, 0),
        (date(2026, 11, 14), monday, 6, 1),
        (date(2026, 11, 15), monday, 7, 1),
    ]


def test_power_bi_relationships_resolve(sample):
    for fact, column, dim, key, nullable in POWER_BI_RELATIONSHIPS:
        orphans, nulls = sample.query(
            f"SELECT COUNT(CASE WHEN f.{column} IS NOT NULL AND d.{key} IS NULL THEN 1 END), "
            f"COUNT(CASE WHEN f.{column} IS NULL THEN 1 END) "
            f"FROM {fact} f LEFT JOIN {dim} d ON d.{key} = f.{column}"
        )[1][0]
        assert orphans == 0 and (nullable or nulls == 0), (fact, column)


def test_week_start_does_not_depend_on_the_snowflake_session():
    snowflake = render_all("snowflake")
    assert "DATEADD(day, 1 - DAYOFWEEKISO(d), CAST(d AS DATE)) AS week_start" in snowflake
    assert "DATE_TRUNC('week'" not in code_only(snowflake)
    assert "CAST(DATE_TRUNC('week', d) AS DATE) AS week_start" in render_all("duckdb")


def test_views_print_command(capsys):
    assert main(["views", "--print", "--dialect", "snowflake"]) == 0
    out = capsys.readouterr().out
    assert "CREATE OR REPLACE VIEW fact_interactions" in out and "json_extract" not in code_only(out)
