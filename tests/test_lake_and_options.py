"""Parquet lake sink, raw landing, personal data handling and adding entities."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from moveworks_data_api import schema
from moveworks_data_api.cli import main
from moveworks_data_api.client import DataApiError
from moveworks_data_api.config import ConfigError, load_config
from moveworks_data_api.normalize import hash_pii, protect_pii
from moveworks_data_api.schema import ENTITIES, STRING, TIMESTAMP, Column, Entity
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sinks.parquet_sink import LakeAccessError, ParquetSink, is_local_path
from moveworks_data_api.sync import LoadOptions, apply_views, load_sample, run_sync
from moveworks_data_api.views import POWER_BI_RELATIONSHIPS, power_bi_views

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


# ----- personal data -----


def test_hash_is_salted_sha256_and_normalizes_email():
    expected = hashlib.sha256(b"s3cretpat.lee@example.com").hexdigest()
    assert hash_pii("email_addr", "  Pat.Lee@Example.com ", "s3cret") == expected
    assert hash_pii("first_name", "Pat", "a") != hash_pii("first_name", "Pat", "b")


@pytest.mark.parametrize(
    "email",
    [
        "  Pat.Lee@Example.com  ",
        "\tPat.Lee@Example.com",
        "Pat.Lee@Example.com\n",
        " \tPat.Lee@Example.com\n",
        " \tPat.Lee@Example.com\n ",
    ],
)
def test_email_hash_matches_the_documented_sql_recipe(email):
    con = duckdb.connect()
    documented = con.execute("SELECT sha256(? || lower(trim(?)))", ["s3cret", email]).fetchall()[0][0]
    assert hash_pii("email_addr", email, "s3cret") == documented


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


def dedup_by_documented_rule(con: duckdb.DuckDBPyConnection, root: Path, table: str) -> int:
    """The README rule, as the Power Query snippet applies it: sort, then keep the first row per id."""
    return con.execute(
        f"""
        SELECT count(*) FROM (
            SELECT * FROM read_parquet('{root}/{table}/*/*.parquet')
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY id ORDER BY last_updated_time DESC NULLS LAST, _loaded_at DESC
            ) = 1
        )
        """
    ).fetchall()[0][0]


def test_lake_synced_twice_over_the_same_window_dedups(tmp_path):
    for _ in range(2):
        sink = ParquetSink(str(tmp_path))
        load_sample(sink, SAMPLE)
        sink.close()
    con = duckdb.connect()
    sink = ParquetSink(str(tmp_path))
    sink.setup()
    for entity in ENTITIES.values():
        files, distinct = con.execute(
            f"SELECT count(*), count(DISTINCT id) FROM read_parquet('{tmp_path}/{entity.table}/*/*.parquet')"
        ).fetchall()[0]
        assert files == 2 * distinct
        assert dedup_by_documented_rule(con, tmp_path, entity.table) == distinct
        assert sink.query(f"SELECT count(*) FROM {entity.table}")[1][0][0] == distinct
    sink.close()


def test_export_views_writes_deduplicated_star_schema(tmp_path, capsys):
    root = tmp_path / "lake"
    for _ in range(2):
        assert main(["load-sample", "--parquet-root", str(root)]) == 0
    assert main(["export-views", "--parquet-root", str(root)]) == 0
    assert f"Wrote {len(power_bi_views())} views to {root}/powerbi" in capsys.readouterr().out

    reference = DuckDBSink(":memory:")
    load_sample(reference, SAMPLE)
    con = duckdb.connect()
    for view in power_bi_views():
        con.execute(f"CREATE VIEW {view} AS SELECT * FROM read_parquet('{root}/powerbi/{view}.parquet')")
        exported = con.execute(f"SELECT count(*) FROM {view}").fetchall()[0][0]
        assert exported == reference.query(f"SELECT count(*) FROM {view}")[1][0][0], view
    for fact, column, dim, key, nullable in POWER_BI_RELATIONSHIPS:
        orphans, nulls = con.execute(
            f"SELECT COUNT(CASE WHEN f.{column} IS NOT NULL AND d.{key} IS NULL THEN 1 END), "
            f"COUNT(CASE WHEN f.{column} IS NULL THEN 1 END) "
            f"FROM {fact} f LEFT JOIN {dim} d ON d.{key} = f.{column}"
        ).fetchall()[0]
        assert orphans == 0 and (nullable or nulls == 0), (fact, column)
    reference.close()

    # A second export replaces the files rather than adding to them.
    assert main(["export-views", "--parquet-root", str(root), "--out", str(tmp_path / "bi")]) == 0
    assert sorted(p.name for p in (tmp_path / "bi").iterdir()) == sorted(
        f"{v}.parquet" for v in power_bi_views()
    )


def test_export_views_needs_a_lake_root(capsys, monkeypatch):
    monkeypatch.delenv("MOVEWORKS_DATA_API_LAKE_ROOT", raising=False)
    assert main(["export-views"]) == 2
    assert "--parquet-root" in capsys.readouterr().err


def test_export_views_writes_nothing_for_a_wrong_root(tmp_path, capsys):
    assert main(["export-views", "--parquet-root", str(tmp_path / "typo")]) == 2
    assert "No synced data" in capsys.readouterr().err
    assert not (tmp_path / "typo").exists()


@pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="needs POSIX permissions as a normal user")
def test_export_views_keeps_the_last_export_when_a_table_is_unreadable(tmp_path, capsys):
    root = tmp_path / "lake"
    assert main(["load-sample", "--parquet-root", str(root)]) == 0
    assert main(["export-views", "--parquet-root", str(root)]) == 0
    exported = {p.name: p.read_bytes() for p in (root / "powerbi").iterdir()}
    capsys.readouterr()
    (root / "users").chmod(0)
    try:
        assert main(["export-views", "--parquet-root", str(root)]) == 2
        assert "users" in capsys.readouterr().err
    finally:
        (root / "users").chmod(0o755)
    assert {p.name: p.read_bytes() for p in (root / "powerbi").iterdir()} == exported


@pytest.mark.parametrize("mode", ["hash", "drop"])
def test_load_sample_honors_the_personal_data_setting(tmp_path, monkeypatch, mode):
    monkeypatch.setenv("MOVEWORKS_DATA_API_PII", mode)
    monkeypatch.setenv("MOVEWORKS_DATA_API_PII_SALT", "salt")
    root = tmp_path / "lake"
    assert main(["load-sample", "--parquet-root", str(root)]) == 0
    con = duckdb.connect()
    names, emails, raw_at = con.execute(
        f"SELECT count(first_name), count(CASE WHEN email_addr LIKE '%@%' THEN 1 END), "
        f"count(CASE WHEN _raw LIKE '%@%' THEN 1 END) FROM read_parquet('{root}/users/*/*.parquet')"
    ).fetchall()[0]
    assert emails == 0 and raw_at == 0
    assert (names > 0) == (mode == "hash")


def test_load_sample_hash_needs_a_salt(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("MOVEWORKS_DATA_API_PII", "hash")
    monkeypatch.delenv("MOVEWORKS_DATA_API_PII_SALT", raising=False)
    assert main(["load-sample", "--duckdb-path", str(tmp_path / "s.duckdb")]) == 2
    assert "PII_SALT" in capsys.readouterr().err
    with pytest.raises(ValueError):
        LoadOptions(pii="hash")


@pytest.mark.parametrize("mode", ["hash", "drop"])
def test_unknown_person_fields_never_reach_raw_in_clear(mode):
    record = user(
        "u1",
        "2026-11-10T03:41:00Z",
        display_name="Jane Doe",
        manager_email="Boss@Example.com",
        manager={"fullName": "Sam Roe", "id": "m1"},
        external_ids=[
            {"connector_name": "okta", "external_id": "jane.doe@example.com", "source": "IDP"},
            {"connector_name": "workday", "external_id": "E1234", "source": "HRIS"},
        ],
    )
    sink = DuckDBSink(":memory:")
    options = LoadOptions(keep_raw=True, pii=mode, pii_salt="salt")
    run_sync(
        ScriptedClient({"users": [[record]]}), sink, entities=["users"], now=lambda: NOW, options=options
    )
    raw_text, external = sink.query("SELECT _raw, external_ids FROM users")[1][0]
    for clear in ("Jane", "Doe", "Boss", "Sam Roe", "@", "Pat", "Lee"):
        assert clear not in raw_text and clear not in external, clear
    raw = json.loads(raw_text)
    assert raw["external_ids"][0]["connector_name"] == "okta"
    assert raw["external_ids"][1]["external_id"] == "E1234"
    assert raw["manager"]["id"] == "m1"
    if mode == "hash":
        assert raw["manager_email"] == hash_pii("email_addr", "Boss@Example.com", "salt")
        assert raw["display_name"] == hash_pii("display_name", "Jane Doe", "salt")
    else:
        assert raw["manager_email"] is None and raw["display_name"] is None
    sink.close()


class CrashMidWrite:
    """Wraps a DuckDB connection: the first COPY into the users folder writes half a file, then fails."""

    def __init__(self, con):
        self.con = con
        self.crashed = False

    def __getattr__(self, name):
        return getattr(self.con, name)

    def execute(self, sql, *args):
        if not self.crashed and sql.startswith("COPY") and "/users/" in sql:
            self.crashed = True
            Path(sql.rsplit(" TO '", 1)[1].split("'", 1)[0]).write_bytes(b"PAR1 truncated")
            raise OSError("disk full")
        return self.con.execute(sql, *args)


def test_lake_crash_mid_write_leaves_no_partial_file(tmp_path):
    first = ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]})
    sink = ParquetSink(str(tmp_path))
    run_sync(first, sink, entities=["users"], now=lambda: NOW)
    sink.close()

    sink = ParquetSink(str(tmp_path))
    sink.con = CrashMidWrite(sink.con)
    second = ScriptedClient({"users": [[user("u2", "2026-11-12T03:41:00Z")]]})
    assert not run_sync(second, sink, entities=["users"], now=lambda: NOW).ok
    assert sink.con.crashed
    sink.close()
    leftovers = [p.name for p in tmp_path.rglob("*") if p.is_file() and not p.name.endswith(".parquet")]
    assert leftovers == []

    reader = ParquetSink(str(tmp_path))
    reader.setup()
    assert reader.query("SELECT id FROM users")[1] == [("u1",)]
    assert reader.get_watermark(ENTITIES["users"]) == datetime(2026, 11, 10, 3, 41)
    assert run_sync(second, reader, entities=["users"], now=lambda: NOW).ok
    assert reader.query("SELECT id FROM users ORDER BY id")[1] == [("u1",), ("u2",)]
    reader.close()


class ListingFails:
    """Wraps a DuckDB connection so every lake listing (glob) raises the given error."""

    def __init__(self, con, error):
        self.con, self.error = con, error

    def __getattr__(self, name):
        return getattr(self.con, name)

    def execute(self, sql, *args):
        if "glob(" in sql:
            raise self.error
        return self.con.execute(sql, *args)


def http_error(status: int) -> duckdb.HTTPException:
    error = duckdb.HTTPException(f"HTTP GET error (HTTP {status})")
    error.status_code = status
    return error


def lake_files(root: Path) -> list[str]:
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*.parquet"))


@pytest.mark.parametrize(
    "error", [http_error(403), duckdb.IOException("Connection timed out")], ids=["403", "timeout"]
)
def test_lake_listing_error_fails_the_run_instead_of_rereading(tmp_path, error):
    first = ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]})
    sink = ParquetSink(str(tmp_path))
    run_sync(first, sink, entities=["users"], now=lambda: NOW)
    sink.close()
    before = lake_files(tmp_path)

    sink = ParquetSink(str(tmp_path))
    sink.con = ListingFails(sink.con, error)
    client = ScriptedClient({"users": [[user("u2", "2026-11-12T03:41:00Z")]]})
    with pytest.raises(LakeAccessError, match="Could not check"):
        run_sync(client, sink, entities=["users"], now=lambda: NOW)
    sink.close()
    assert client.filters == {} and lake_files(tmp_path) == before

    reopened = ParquetSink(str(tmp_path))
    reopened.setup()
    assert reopened.get_watermark(ENTITIES["users"]) == datetime(2026, 11, 10, 3, 41)
    reopened.close()


def test_lake_listing_not_found_counts_as_missing(tmp_path):
    sink = ParquetSink(str(tmp_path))
    sink.con = ListingFails(sink.con, http_error(404))
    assert not sink._exists(sink.path("_state", "sync_state.parquet"))
    sink.close()


def test_fsspec_listing_error_fails_the_run_but_not_found_is_missing():
    memory = pytest.importorskip("fsspec.implementations.memory")

    class FlakyGCS(memory.MemoryFileSystem):
        protocol = ("gs", "gcs")
        error: Exception = TimeoutError("read timed out")

        def info(self, path, **kwargs):
            raise self.error

        def exists(self, path, **kwargs):
            raise self.error

        def glob(self, path, **kwargs):
            raise self.error

    fs = FlakyGCS()
    sink = ParquetSink("gs://bucket/moveworks", filesystem=fs)
    client = ScriptedClient({"users": [[user("u1", "2026-11-10T03:41:00Z")]]})
    with pytest.raises(LakeAccessError, match="read timed out"):
        run_sync(client, sink, entities=["users"], now=lambda: NOW)
    assert client.filters == {}
    FlakyGCS.error = FileNotFoundError("gs://bucket/moveworks/_state/sync_state.parquet")
    assert not sink._exists(sink.path("_state", "sync_state.parquet"))
    sink.close()


def test_personal_data_matching_leaves_other_fields_alone():
    record = user(
        "u1",
        "2026-11-10T03:41:00Z",
        department_name="Finance",
        company_name="Acme Corp",
        location_name="Austin",
        email_domain="acme.com",
        namespace="prod",
        support_mailbox="it-help@acme.com",
        profile_url="https://svc@intranet.acme.com/profile",
        preferredName="Jo",
        manager_display_name="Sam Roe",
        work_email="Jo@Acme.com",
        mail="jo2@acme.com",
        external_ids=[
            {"connector_name": "okta", "external_id": "Jo@Acme.com", "source": "IDP"},
            {"system_name": "workday", "external_id": "E1", "source": "HRIS"},
            {"name": "servicenow", "external_id": "abc", "source": "SNOW"},
        ],
    )
    out = protect_pii(ENTITIES["users"], record, "drop")
    for key in ("department_name", "company_name", "location_name", "email_domain", "namespace",
                "support_mailbox", "profile_url"):  # fmt: skip
        assert out[key] == record[key], key
    for key in ("first_name", "last_name", "email_addr", "preferredName", "manager_display_name",
                "work_email", "mail"):  # fmt: skip
        assert out[key] is None, key
    assert out["external_ids"] == [
        {"connector_name": "okta", "external_id": None, "source": "IDP"},
        {"system_name": "workday", "external_id": "E1", "source": "HRIS"},
        {"name": "servicenow", "external_id": "abc", "source": "SNOW"},
    ]
    hashed = protect_pii(ENTITIES["users"], record, "hash", "salt")
    assert hashed["external_ids"][0]["external_id"] == hash_pii("email_addr", "jo@acme.com", "salt")


@pytest.mark.parametrize(
    ("root", "local"),
    [
        ("C:\\lake", True),
        ("C:/lake", True),
        ("lake", True),
        ("/data/lake", True),
        ("file:///data/lake", True),
        ("s3://bucket/lake", False),
        ("az://container/lake", False),
        ("abfss://container@account.dfs.core.windows.net/lake", False),
        ("gs://bucket/lake", False),
    ],
)
def test_lake_root_classification(root, local):
    assert is_local_path(root) is local


@pytest.mark.skipif(os.name == "nt", reason="drive-letter folders are real drives on Windows")
def test_drive_letter_root_creates_its_folders(tmp_path, monkeypatch):
    # On POSIX "x:" is an ordinary folder name, so the Windows form can be exercised here.
    monkeypatch.chdir(tmp_path)
    sink = ParquetSink("x:/lake")
    sink._copy("SELECT 1 AS a", sink.path("users", "dt=2026-11-10", "part-r1.parquet"))
    sink.close()
    assert (tmp_path / "x:" / "lake" / "users" / "dt=2026-11-10" / "part-r1.parquet").is_file()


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
