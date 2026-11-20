"""Checks the SQL the Snowflake sink sends, using a recording connection."""

from __future__ import annotations

from datetime import datetime

import pytest

from moveworks_data_api.config import ConfigError
from moveworks_data_api.schema import ENTITIES
from moveworks_data_api.sinks.snowflake_sink import SnowflakeSink


class RecordingCursor:
    def __init__(self, log):
        self.log = log
        self.description = [("X",)]

    def execute(self, sql, params=None):
        self.log.append((sql, params))
        return self

    def executemany(self, sql, rows):
        self.log.append((sql, rows))

    def fetchone(self):
        return (2,)

    def fetchall(self):
        return []


class RecordingConnection:
    def __init__(self):
        self.log = []

    def cursor(self):
        return RecordingCursor(self.log)

    def close(self):
        pass


def test_merge_parses_json_and_keeps_newest():
    sink = SnowflakeSink({}, connection=RecordingConnection())
    sql = sink.merge_sql(ENTITIES["interactions"])
    assert "PARSE_JSON(detail) AS detail" in sql
    assert "PARTITION BY id ORDER BY last_updated_time DESC" in sql
    assert "s.last_updated_time >= t.last_updated_time" in sql
    assert "WHEN NOT MATCHED THEN INSERT" in sql


def test_commit_stage_is_transactional():
    con = RecordingConnection()
    sink = SnowflakeSink({}, connection=con)
    entity = ENTITIES["users"]
    sink.start_stage(entity)
    sink.stage_rows(entity, [tuple([None] * len(entity.columns))])
    merged = sink.commit_stage(entity, datetime(2026, 11, 10))
    statements = [s.strip().split()[0].upper() for s, _ in con.log]
    assert merged == 2
    assert statements.index("BEGIN") < statements.index("COMMIT")
    assert statements[-1] == "DROP"
    assert sum(1 for s, _ in con.log if s.strip().startswith("MERGE INTO users")) == 1
    assert sum(1 for s, _ in con.log if s.strip().startswith("MERGE INTO sync_state")) == 1


def test_setup_creates_variant_columns():
    con = RecordingConnection()
    SnowflakeSink({}, connection=con).setup()
    ddl = "\n".join(s for s, _ in con.log)
    assert "detail VARIANT" in ddl and "external_ids VARIANT" in ddl
    assert "CREATE OR REPLACE TABLE" not in ddl


def test_missing_settings_raise_config_error():
    pytest.importorskip("snowflake.connector")
    with pytest.raises(ConfigError, match="SNOWFLAKE_ACCOUNT"):
        SnowflakeSink({"user": "u"})
