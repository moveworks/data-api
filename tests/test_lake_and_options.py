"""Parquet lake sink, raw landing, personal data handling and adding entities."""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from moveworks_data_api import schema
from moveworks_data_api.client import DataApiError
from moveworks_data_api.config import ConfigError, load_config
from moveworks_data_api.normalize import hash_pii, protect_pii
from moveworks_data_api.schema import ENTITIES, STRING, TIMESTAMP, Column, Entity
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sinks.parquet_sink import ParquetSink
from moveworks_data_api.sync import LoadOptions, apply_views, load_sample, run_sync

SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
NOW = datetime(2026, 11, 20, 12, 0, 0)
BASE = "https://api.example.com/export/v1/records"


class ScriptedClient:
    def __init__(self, data: dict[str, list[list[dict]]], fail: dict[str, Exception] | None = None):
        self.data = data
        self.fail = fail or {}
        self.filters: dict[str, list[str | None]] = {}

    def iter_pages(self, entity, filter_expr=None):
        self.filters.setdefault(entity, []).append(filter_expr)
        if entity in self.fail:
            raise self.fail[entity]
        for records in self.data.get(entity, [[]]):
            yield type("Page", (), {"records": records})()

    def count(self, entity, filter_expr=None):
        return sum(len(p) for p in self.data.get(entity, [[]]))


def user(id_, lut, email="Pat.Lee@Example.com", **extra):
    return {
        "id": id_,
        "first_name": "Pat",
        "last_name": "Lee",
        "email_addr": email,
        "user_preferred_language": "en",
        "access_to_bot": True,
        "external_ids": [],
        "first_interaction_time": None,
        "latest_interaction_time": None,
        "last_updated_time": lut,
        **extra,
    }


def audit(id_, ingested):
    return {
        "id": id_,
        "created_time": "2026-11-10T10:00:00Z",
        "ingested_time": ingested,
        "type": "AUTHENTICATION",
        "severity": "INFO",
        "source": "MOVEWORKS",
        "data": {"result": "SUCCESS"},
    }


# ----- personal data -----


def test_hash_is_salted_sha256_and_normalizes_email():
    expected = hashlib.sha256(b"s3cretpat.lee@example.com").hexdigest()
    assert hash_pii("email_addr", "  Pat.Lee@Example.com ", "s3cret") == expected
    assert hash_pii("first_name", "Pat", "a") != hash_pii("first_name", "Pat", "b")


def test_protect_pii_modes():
    record = user("u1", "2026-11-10T03:41:00Z")
    assert protect_pii(ENTITIES["users"], record, "keep") is record
    dropped = protect_pii(ENTITIES["users"], record, "drop")
    assert dropped["first_name"] is None and dropped["email_addr"] is None and dropped["id"] == "u1"
    hashed = protect_pii(ENTITIES["users"], record, "hash", "salt")
    assert hashed["last_name"] == hash_pii("last_name", "Lee", "salt")
    assert protect_pii(ENTITIES["interactions"], {"detail": {}}, "drop") == {"detail": {}}


@pytest.mark.parametrize("mode", ["hash", "drop"])
def test_pii_applies_to_columns_and_raw(mode):
    sink = DuckDBSink(":memory:")
    client = ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]})
    options = LoadOptions(keep_raw=True, pii=mode, pii_salt="salt")
    run_sync(client, sink, entities=["users"], now=lambda: NOW, options=options)
    first, email, raw = sink.query("SELECT first_name, email_addr, _raw FROM users")[1][0]
    raw = json.loads(raw)
    assert "Pat" not in json.dumps(raw) and "Example.com" not in json.dumps(raw)
    if mode == "hash":
        assert first == hash_pii("first_name", "Pat", "salt") == raw["first_name"]
        assert email == hash_pii("email_addr", "Pat.Lee@Example.com", "salt")
    else:
        assert first is None and email is None and raw["first_name"] is None
    sink.close()


def test_pii_config_validation():
    env = {"MOVEWORKS_DATA_API_KEY": "k"}
    assert load_config(environ=env).pii == "keep"
    with pytest.raises(ConfigError):
        load_config(environ={**env, "MOVEWORKS_DATA_API_PII": "hash"})
    with pytest.raises(ConfigError):
        load_config(environ={**env, "MOVEWORKS_DATA_API_PII": "mask"})
    config = load_config(
        environ={**env, "MOVEWORKS_DATA_API_PII": "hash", "MOVEWORKS_DATA_API_PII_SALT": "s3cret-salt"}
    )
    assert config.pii == "hash" and "s3cret-salt" not in repr(config)


# ----- raw landing and new fields -----


def test_raw_landing_is_opt_in_for_warehouse_sinks():
    sink = DuckDBSink(":memory:")
    client = ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]})
    run_sync(client, sink, entities=["users"], now=lambda: NOW)
    assert sink.query("SELECT _raw FROM users")[1] == [(None,)]
    sink.close()


def test_new_top_level_fields_are_kept_in_raw_and_reported(caplog):
    sink = DuckDBSink(":memory:")
    client = ScriptedClient(
        {"users": [[user("u1", "2026-11-10T03:41:00Z", platform_details={"device": "web"})]]}
    )
    with caplog.at_level(logging.WARNING):
        run_sync(client, sink, entities=["users"], now=lambda: NOW, options=LoadOptions(keep_raw=True))
    assert "platform_details" in caplog.text
    raw = json.loads(sink.query("SELECT _raw FROM users")[1][0][0])
    assert raw["platform_details"] == {"device": "web"}
    sink.close()


def test_existing_tables_gain_the_raw_column():
    con = duckdb.connect(":memory:")
    sink = DuckDBSink.__new__(DuckDBSink)
    sink.path, sink.con = ":memory:", con
    con.execute("CREATE TABLE users (id VARCHAR, _loaded_at TIMESTAMP)")
    sink.setup()
    assert "_raw" in [r[0] for r in con.execute("DESCRIBE users").fetchall()]


def test_keep_raw_config_defaults():
    env = {"MOVEWORKS_DATA_API_KEY": "k"}
    assert load_config(environ=env).keep_raw is False
    lake = load_config(
        environ={**env, "MOVEWORKS_DATA_API_SINK": "parquet", "MOVEWORKS_DATA_API_LAKE_ROOT": "/x"}
    )
    assert lake.keep_raw is True and lake.lake_root == "/x"
    with pytest.raises(ConfigError):
        load_config(environ={**env, "MOVEWORKS_DATA_API_SINK": "parquet"})
    off = load_config(
        environ={
            **env,
            "MOVEWORKS_DATA_API_SINK": "parquet",
            "MOVEWORKS_DATA_API_LAKE_ROOT": "s3://bucket/moveworks",
            "MOVEWORKS_DATA_API_KEEP_RAW": "false",
            "MOVEWORKS_DATA_API_LAKE_S3_REGION": "eu-west-1",
        }
    )
    assert off.keep_raw is False and off.lake == {"s3_region": "eu-west-1"}


# ----- Parquet lake -----


def test_lake_layout_append_only_and_dedup(tmp_path):
    root = tmp_path / "lake"
    sink = ParquetSink(str(root))
    first = ScriptedClient(
        {"users": [[user("u1", "2026-11-10T03:41:00Z"), user("u2", "2026-11-11T03:41:00Z")]]}
    )
    result = run_sync(first, sink, entities=["users"], now=lambda: NOW, options=LoadOptions(keep_raw=True))
    assert result.ok
    files = sorted(p.relative_to(root).as_posix() for p in root.rglob("*.parquet"))
    run_id = result.run_id
    assert f"users/dt=2026-11-10/part-{run_id}.parquet" in files
    assert f"users/dt=2026-11-11/part-{run_id}.parquet" in files
    assert "_state/sync_state.parquet" in files
    assert f"_state/sync_runs/{run_id}-users.parquet" in files

    second = ScriptedClient({"users": [[user("u1", "2026-11-12T03:41:00Z", email="new@example.com")]]})
    run_sync(second, sink, entities=["users"], now=lambda: NOW)
    assert second.filters["users"] == ["last_updated_time ge '2026-11-08T03:41:00Z'"]
    raw_rows = (
        duckdb.connect()
        .execute(f"SELECT count(*) FROM read_parquet('{root}/users/*/*.parquet')")
        .fetchall()[0][0]
    )
    assert raw_rows == 3
    assert sink.query("SELECT id, email_addr FROM users ORDER BY id")[1] == [
        ("u1", "new@example.com"),
        ("u2", "Pat.Lee@Example.com"),
    ]
    sink.close()

    reopened = ParquetSink(str(root))
    reopened.setup()
    assert reopened.get_watermark(ENTITIES["users"]) == datetime(2026, 11, 12, 3, 41)
    reopened.close()


def test_lake_watermark_does_not_move_when_a_fetch_fails(tmp_path):
    sink = ParquetSink(str(tmp_path))
    run_sync(
        ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]}),
        sink,
        entities=["users"],
        now=lambda: NOW,
    )
    failing = ScriptedClient({}, fail={"users": DataApiError("HTTP 503", 503)})
    result = run_sync(failing, sink, entities=["users"], now=lambda: NOW)
    assert not result.ok
    assert sink.get_watermark(ENTITIES["users"]) == datetime(2026, 11, 10, 3, 41)
    runs = sink.query("SELECT status FROM sync_runs ORDER BY started_at, status")[1]
    assert ("failed",) in runs and ("success",) in runs
    sink.close()


def test_lake_sample_supports_views_and_power_bi(tmp_path):
    sink = ParquetSink(str(tmp_path))
    load_sample(sink, SAMPLE, options=LoadOptions(keep_raw=True))
    assert sink.query("SELECT count(*) FROM fact_plugin_calls")[1][0][0] > 0
    assert sink.query("SELECT count(*) FROM interactions WHERE _raw IS NULL")[1][0][0] == 0
    sink.close()


def test_lake_writes_through_an_fsspec_filesystem():
    memory = pytest.importorskip("fsspec.implementations.memory")

    class FakeGCS(memory.MemoryFileSystem):
        protocol = ("gs", "gcs")

    fs = FakeGCS()
    sink = ParquetSink("gs://bucket/moveworks", filesystem=fs)
    run_sync(
        ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]}),
        sink,
        entities=["users"],
        now=lambda: NOW,
    )
    written = list(fs.store)
    assert any(p.startswith("gs://bucket/moveworks/users/dt=2026-11-10/part-") for p in written)
    assert "gs://bucket/moveworks/_state/sync_state.parquet" in written
    assert sink.query("SELECT id FROM users")[1] == [("u1",)]
    sink.close()


def test_lake_s3_setup_uses_the_credential_chain(monkeypatch):
    statements = []
    monkeypatch.setattr(ParquetSink, "_setup_s3", lambda self: statements.append(self.settings))
    ParquetSink("s3://bucket/prefix", {"s3_region": "eu-west-1"}).close()
    assert statements == [{"s3_region": "eu-west-1"}]


def test_lake_roots_needing_extras_explain_how(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def no_extras(name, *args, **kwargs):
        if name in ("gcsfs", "adlfs"):
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_extras)
    with pytest.raises(RuntimeError, match=r"\[gcs\]"):
        ParquetSink("gs://bucket")
    with pytest.raises(RuntimeError, match=r"\[azure\]"):
        ParquetSink("az://container")


# ----- adding an entity is a schema.py change -----


@pytest.fixture
def extra_entity(monkeypatch):
    entity = Entity(
        "widgets",
        "widgets",
        (
            Column("id", STRING),
            Column("name", STRING),
            Column("created_time", TIMESTAMP),
            Column("last_updated_time", TIMESTAMP),
        ),
    )
    monkeypatch.setitem(schema.ENTITIES, "widgets", entity)
    return entity


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
def test_new_entity_needs_only_a_schema_entry(extra_entity, kind, tmp_path):
    sink = DuckDBSink(":memory:") if kind == "duckdb" else ParquetSink(str(tmp_path))
    record = {
        "id": "w1",
        "name": "x",
        "created_time": "2026-11-10T00:00:00Z",
        "last_updated_time": "2026-11-10T03:00:00Z",
    }
    result = run_sync(ScriptedClient({"widgets": [[record]]}), sink, entities=["widgets"], now=lambda: NOW)
    assert result.ok
    assert sink.query("SELECT id, name FROM widgets")[1] == [("w1", "x")]
    sink.close()


def test_views_apply_on_every_sink_after_sync(tmp_path):
    for sink in (DuckDBSink(":memory:"), ParquetSink(str(tmp_path))):
        sink.setup()
        apply_views(sink)
        assert sink.query("SELECT count(*) FROM dim_date")[1][0][0] >= 1
        sink.close()
