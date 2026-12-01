"""The Snowflake sink's real DDL, MERGE, views and queries, run on fakesnow (a Snowflake emulator on DuckDB).

Skipped unless fakesnow is installed: pip install -e '.[emulators]'. fakesnow cannot render
TO_CHAR(date, 'MMMM'), so dim_date.month_name is checked on DuckDB only.
"""

from __future__ import annotations

import datetime
import decimal
from pathlib import Path

import pytest

from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sinks.parquet_sink import ParquetSink
from moveworks_data_api.sinks.snowflake_sink import SnowflakeSink
from moveworks_data_api.sync import load_sample, run_sync


def _fakesnow_version() -> tuple[int, ...]:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return tuple(int(p) for p in version("fakesnow").split(".")[:2])
    except (PackageNotFoundError, ValueError):
        return (0,)


if _fakesnow_version() < (0, 13):
    pytest.skip("needs fakesnow 0.13 or later: pip install -e '.[emulators]'", allow_module_level=True)
fakesnow = pytest.importorskip("fakesnow")
snowflake_connector = pytest.importorskip("snowflake.connector")

SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
SQL_FILES = sorted((Path(__file__).resolve().parent.parent / "sql").glob("[0-9][0-9]_*.sql"))
# ANY_VALUE picks an arbitrary example, so it can differ between databases.
NONDETERMINISTIC = {"example_question"}

# Power BI relationships: (fact, column, dimension, key, nullable). Nullable keys are documented.
RELATIONSHIPS = [
    ("fact_conversations", "created_date", "dim_date", "date", False),
    ("fact_interactions", "created_date", "dim_date", "date", False),
    ("fact_plugin_calls", "created_date", "dim_date", "date", False),
    ("fact_plugin_resources", "created_date", "dim_date", "date", False),
    ("fact_conversations", "user_id", "dim_users", "user_id", False),
    ("fact_interactions", "user_id", "dim_users", "user_id", False),
    ("fact_plugin_calls", "user_id", "dim_users", "user_id", False),
    ("fact_plugin_calls", "plugin_name", "dim_plugin", "plugin_name", False),
    ("fact_interactions", "conversation_id", "fact_conversations", "conversation_id", False),
    ("fact_plugin_calls", "conversation_id", "fact_conversations", "conversation_id", False),
    ("fact_plugin_resources", "conversation_id", "fact_conversations", "conversation_id", False),
    ("fact_plugin_resources", "plugin_call_id", "fact_plugin_calls", "plugin_call_id", True),
]
DIMENSION_KEYS = [
    ("dim_date", "date"),
    ("dim_users", "user_id"),
    ("dim_plugin", "plugin_name"),
    ("fact_conversations", "conversation_id"),
    ("fact_plugin_calls", "plugin_call_id"),
]


def norm(value):
    if isinstance(value, datetime.datetime) and value.time() == datetime.time():
        return value.date().isoformat()
    if isinstance(value, datetime.date | datetime.datetime):
        return value.isoformat()
    if isinstance(value, int | float | decimal.Decimal) and not isinstance(value, bool):
        return round(float(value), 1)
    return value


def rows(sink, sql):
    columns, data = sink.query(sql)
    keep = [i for i, c in enumerate(columns) if c.lower() not in NONDETERMINISTIC]
    return sorted((tuple(norm(r[i]) for i in keep) for r in data), key=repr)


@pytest.fixture(scope="module")
def snowflake():
    with fakesnow.patch():
        conn = snowflake_connector.connect(database="DATA_API", schema="MOVEWORKS")
        sink = SnowflakeSink({}, connection=conn)
        load_sample(sink, SAMPLE)
        yield sink
        sink.close()


@pytest.fixture(scope="module")
def duckdb_sample():
    sink = DuckDBSink(":memory:")
    load_sample(sink, SAMPLE)
    yield sink
    sink.close()


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    sink = ParquetSink(str(tmp_path_factory.mktemp("lake")))
    load_sample(sink, SAMPLE)
    yield sink
    sink.close()


def test_tables_load_through_merge(snowflake, duckdb_sample):
    for table in ("users", "conversations", "interactions", "plugin_calls", "plugin_resources"):
        assert (
            snowflake.query(f"SELECT COUNT(*) FROM {table}")[1]
            == duckdb_sample.query(f"SELECT COUNT(*) FROM {table}")[1]
        )


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda p: p.name)
def test_queries_match_duckdb(snowflake, duckdb_sample, path):
    sql = path.read_text().strip().rstrip(";")
    result = rows(snowflake, sql)
    assert result and result == rows(duckdb_sample, sql)


def test_merge_keeps_the_newest_version(snowflake):
    # The snowflake fixture keeps fakesnow's patch active.
    class OneShot:
        def __init__(self, records):
            self.records = records

        def iter_pages(self, entity, filter_expr=None):
            yield type("Page", (), {"records": self.records})()

    def conv(route, lut):
        return {
            "id": "c1",
            "user_id": "u1",
            "route": route,
            "created_time": "2026-11-10T10:00:00Z",
            "last_updated_time": lut,
        }

    sink = SnowflakeSink({}, connection=snowflake_connector.connect(database="MERGE_TEST", schema="S"))
    for route, lut in (
        ("DM", "2026-11-10T03:41:00Z"),
        ("Channel", "2026-11-11T03:41:00Z"),
        ("Ticket", "2026-11-09"),
    ):
        run_sync(OneShot([conv(route, lut)]), sink, entities=["conversations"])
    assert sink.query("SELECT id, route FROM conversations")[1] == [("c1", "Channel")]
    assert sink.query("SELECT detail_ticket_id FROM v_conversations")[1] == [(None,)]


@pytest.mark.parametrize("backend", ["snowflake", "lake", "duckdb_sample"])
def test_power_bi_keys(request, backend):
    sink = request.getfixturevalue(backend)
    for view, key in DIMENSION_KEYS:
        total, distinct, nulls = sink.query(
            f"SELECT COUNT(*), COUNT(DISTINCT {key}), COUNT(*) - COUNT({key}) FROM {view}"
        )[1][0]
        assert total == distinct and nulls == 0, (view, key)
    for fact, column, dim, key, nullable in RELATIONSHIPS:
        missing, nulls = sink.query(
            f"SELECT COUNT(CASE WHEN f.{column} IS NOT NULL AND d.{key} IS NULL THEN 1 END), "
            f"COUNT(CASE WHEN f.{column} IS NULL THEN 1 END) "
            f"FROM {fact} f LEFT JOIN {dim} d ON d.{key} = f.{column}"
        )[1][0]
        assert missing == 0, (fact, column)
        assert nullable or nulls == 0, (fact, column)
