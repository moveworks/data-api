"""DuckDB sink: a single local file, no server. Good for evaluation and small teams."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import duckdb

from ..schema import BOOLEAN, ENTITIES, JSON, RAW_COLUMN, STRING, TIMESTAMP, Entity
from .base import RunRecord, Sink, split_sql

_TYPES = {STRING: "VARCHAR", BOOLEAN: "BOOLEAN", TIMESTAMP: "TIMESTAMP", JSON: "JSON"}

STATE_DDL = """
CREATE TABLE IF NOT EXISTS sync_state (
    entity VARCHAR PRIMARY KEY,
    watermark TIMESTAMP,
    updated_at TIMESTAMP
)
"""

RUNS_DDL = """
CREATE TABLE IF NOT EXISTS sync_runs (
    run_id VARCHAR,
    entity VARCHAR,
    started_at TIMESTAMP,
    ended_at TIMESTAMP,
    status VARCHAR,
    rows_fetched BIGINT,
    rows_merged BIGINT,
    watermark_before TIMESTAMP,
    watermark_after TIMESTAMP,
    filter_expr VARCHAR,
    api_count BIGINT,
    error VARCHAR,
    missing_days VARCHAR
)
"""


def _stage(entity: Entity) -> str:
    return f"stage_{entity.table}"


class DuckDBSink(Sink):
    dialect = "duckdb"

    def __init__(self, path: str = "moveworks_data_api.duckdb", read_only: bool = False):
        self.path = path
        self.con = duckdb.connect(path, read_only=read_only)

    def setup(self) -> None:
        for entity in ENTITIES.values():
            cols = ",\n    ".join(f"{c.name} {_TYPES[c.kind]}" for c in entity.stored_columns)
            self.con.execute(
                f"CREATE TABLE IF NOT EXISTS {entity.table} (\n    {cols},\n    _loaded_at TIMESTAMP\n)"
            )
            raw = f"{RAW_COLUMN.name} {_TYPES[RAW_COLUMN.kind]}"
            self.con.execute(f"ALTER TABLE {entity.table} ADD COLUMN IF NOT EXISTS {raw}")
        self.con.execute(STATE_DDL)
        self.con.execute(RUNS_DDL)

    def get_watermark(self, entity: Entity) -> datetime | None:
        row = self.con.execute("SELECT watermark FROM sync_state WHERE entity = ?", [entity.name]).fetchone()
        return row[0] if row else None

    def start_stage(self, entity: Entity) -> None:
        self.con.execute(f"DROP TABLE IF EXISTS {_stage(entity)}")
        self.con.execute(
            f"CREATE TEMP TABLE {_stage(entity)} AS "
            f"SELECT {', '.join(c.name for c in entity.stored_columns)} FROM {entity.table} LIMIT 0"
        )

    def stage_rows(self, entity: Entity, rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        placeholders = ", ".join("?" for _ in entity.stored_columns)
        self.con.executemany(f"INSERT INTO {_stage(entity)} VALUES ({placeholders})", list(rows))

    def commit_stage(self, entity: Entity, watermark: datetime | None) -> int:
        stage, table, wm = _stage(entity), entity.table, entity.cursor
        cols = ", ".join(c.name for c in entity.stored_columns)
        con = self.con
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {stage}_dedup AS
                SELECT * FROM {stage}
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY id ORDER BY {wm} DESC NULLS LAST
                ) = 1
                """
            )
            con.execute(
                f"""
                DELETE FROM {table} USING {stage}_dedup s
                WHERE {table}.id = s.id
                  AND ({table}.{wm} IS NULL OR s.{wm} IS NULL OR s.{wm} >= {table}.{wm})
                """
            )
            con.execute(
                f"""
                INSERT INTO {table} ({cols}, _loaded_at)
                SELECT {cols}, (now() AT TIME ZONE 'UTC') FROM {stage}_dedup s
                WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE t.id = s.id)
                """
            )
            merged = con.execute(f"SELECT count(*) FROM {stage}_dedup").fetchone()[0]
            if watermark is not None:
                con.execute(
                    """
                    INSERT INTO sync_state VALUES (?, ?, (now() AT TIME ZONE 'UTC'))
                    ON CONFLICT (entity) DO UPDATE SET
                        watermark = greatest(sync_state.watermark, excluded.watermark),
                        updated_at = excluded.updated_at
                    """,
                    [entity.name, watermark],
                )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.execute(f"DROP TABLE IF EXISTS {stage}_dedup")
            con.execute(f"DROP TABLE IF EXISTS {stage}")
        return merged

    def abort_stage(self, entity: Entity) -> None:
        self.con.execute(f"DROP TABLE IF EXISTS {_stage(entity)}")

    def log_run(self, record: RunRecord) -> None:
        self.con.execute(
            "INSERT INTO sync_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                record.run_id,
                record.entity,
                record.started_at,
                record.ended_at,
                record.status,
                record.rows_fetched,
                record.rows_merged,
                record.watermark_before,
                record.watermark_after,
                record.filter_expr,
                record.api_count,
                record.error,
                record.missing_days,
            ],
        )

    def execute_script(self, sql: str) -> None:
        for statement in split_sql(sql):
            self.con.execute(statement)

    def query(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        cur = self.con.execute(sql)
        columns = [d[0] for d in cur.description]
        return columns, cur.fetchall()

    def json_columns(self, sql: str, columns: list[str]) -> set[str]:
        types = self.con.execute(f"DESCRIBE {sql}").fetchall()
        return {row[0] for row in types if str(row[1]) == "JSON"}

    def close(self) -> None:
        self.con.close()
