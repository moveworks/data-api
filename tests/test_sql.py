"""Every query in sql/ runs on the synthetic sample data and returns rows."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from moveworks_data_api.schema import ENTITIES
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sync import load_sample, read_sample_payload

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


def test_eight_use_case_queries():
    assert len(SQL_FILES) == 8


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
