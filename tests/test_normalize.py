from __future__ import annotations

import json
from datetime import datetime

import pytest

from moveworks_data_api.config import ConfigError, load_config, read_env_file
from moveworks_data_api.normalize import format_timestamp, normalize_record, parse_timestamp
from moveworks_data_api.schema import ENTITIES


@pytest.mark.parametrize(
    "text, expected",
    [
        ("2026-09-15T09:12:04.118Z", datetime(2026, 9, 15, 9, 12, 4, 118000)),
        ("2026-09-15T09:12:04Z", datetime(2026, 9, 15, 9, 12, 4)),
        ("2026-09-15T09:12:04.1234567Z", datetime(2026, 9, 15, 9, 12, 4, 123456)),
        ("2026-09-15T09:12:04", datetime(2026, 9, 15, 9, 12, 4)),
        ("2026-09-15T11:12:04+02:00", datetime(2026, 9, 15, 9, 12, 4)),
        ("2026-09-15 09:12:04.5", datetime(2026, 9, 15, 9, 12, 4, 500000)),
    ],
)
def test_parse_timestamp(text, expected):
    assert parse_timestamp(text) == expected


@pytest.mark.parametrize("text", ["1970-01-01T00:00:00", "1970-01-01T00:00:00.000Z", "", None])
def test_placeholder_timestamps_are_null(text):
    assert parse_timestamp(text) is None


def test_bad_timestamp_raises():
    with pytest.raises(ValueError):
        parse_timestamp("yesterday")


def test_format_timestamp():
    assert format_timestamp(datetime(2026, 11, 1, 3, 4, 5, 999)) == "2026-11-01T03:04:05Z"


def test_normalize_plugin_call_sentinels():
    entity = ENTITIES["plugin-calls"]
    row = dict(
        zip(
            entity.column_names,
            normalize_record(
                entity,
                {
                    "id": "p1",
                    "plugin_name": "",
                    "served": True,
                    "used": "false",
                    "created_time": "2026-11-01T00:00:00Z",
                    "plugin_update_time": "1970-01-01T00:00:00",
                    "last_updated_time": "2026-11-02T03:41:00Z",
                    "unexpected_new_field": "ignored",
                },
            ),
            strict=True,
        )
    )
    assert row["plugin_name"] is None
    assert row["plugin_update_time"] is None
    assert row["served"] is True and row["used"] is False
    assert row["conversation_id"] is None


def test_normalize_json_fields():
    entity = ENTITIES["interactions"]
    cols = entity.column_names
    row = normalize_record(entity, {"id": "i1", "detail": {"content": "hi", "domain": "IT"}})
    assert json.loads(row[cols.index("detail")]) == {"content": "hi", "domain": "IT"}
    assert normalize_record(entity, {"id": "i2", "detail": {}})[cols.index("detail")] is None
    as_text = normalize_record(entity, {"id": "i3", "detail": '{"content": "x"}'})
    assert json.loads(as_text[cols.index("detail")]) == {"content": "x"}


def test_env_file_parsing(tmp_path):
    path = tmp_path / "x.env"
    path.write_text(
        "# comment\nexport MOVEWORKS_DATA_API_KEY='abc'\nMOVEWORKS_DATA_API_REGION=uk\n\nNOEQUALS\n"
    )
    assert read_env_file(path) == {"MOVEWORKS_DATA_API_KEY": "abc", "MOVEWORKS_DATA_API_REGION": "uk"}
    config = load_config(env_file=path, environ={})
    assert config.base_url.startswith("https://api.uk.moveworks.com/")
    assert config.auth_mode == "api_key"


def test_environment_overrides_env_file(tmp_path):
    path = tmp_path / "x.env"
    path.write_text("MOVEWORKS_DATA_API_KEY=file\nMOVEWORKS_DATA_API_REQUESTS_PER_MINUTE=50\n")
    config = load_config(env_file=path, environ={"MOVEWORKS_DATA_API_REQUESTS_PER_MINUTE": "20"})
    assert config.requests_per_minute == 20
    assert config.api_key == "file"


def test_host_only_base_url_gets_records_path():
    config = load_config(
        environ={"MOVEWORKS_DATA_API_BASE_URL": "https://api.moveworks.ai/", "MOVEWORKS_DATA_API_KEY": "k"}
    )
    assert config.base_url == "https://api.moveworks.ai/export/v1/records"
    assert config.token_url == "https://api.moveworks.ai/oauth/v1/token"


def test_defaults():
    config = load_config(environ={"MOVEWORKS_DATA_API_KEY": "k"})
    assert config.base_url == "https://api.moveworks.ai/export/v1/records"
    assert config.requests_per_minute == 100
    assert config.overlap_hours == 72
    assert config.sink == "duckdb"


@pytest.mark.parametrize(
    "environ",
    [
        {},
        {"MOVEWORKS_DATA_API_CLIENT_ID": "id"},
        {"MOVEWORKS_DATA_API_KEY": "k", "MOVEWORKS_DATA_API_REGION": "mars"},
        {"MOVEWORKS_DATA_API_KEY": "k", "MOVEWORKS_DATA_API_REQUESTS_PER_MINUTE": "0"},
        {"MOVEWORKS_DATA_API_KEY": "k", "MOVEWORKS_DATA_API_SINK": "excel"},
    ],
)
def test_invalid_config(environ):
    with pytest.raises(ConfigError):
        load_config(environ=environ)
