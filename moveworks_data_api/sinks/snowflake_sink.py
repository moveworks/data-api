"""Snowflake sink. Requires the ``snowflake`` extra: ``pip install -e '.[snowflake]'``."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from ..schema import BOOLEAN, ENTITIES, JSON, RAW_COLUMN, STRING, TIMESTAMP, Entity
from .base import RunRecord, Sink, split_sql

_TYPES = {STRING: "VARCHAR", BOOLEAN: "BOOLEAN", TIMESTAMP: "TIMESTAMP_NTZ", JSON: "VARIANT"}
# Staging holds JSON as text; MERGE parses it into VARIANT.
_STAGE_TYPES = {**_TYPES, JSON: "VARCHAR"}

CONNECT_KEYS = (
    "account",
    "user",
    "password",
    "authenticator",
    "private_key_file",
    "private_key_file_pwd",
    "role",
    "warehouse",
    "database",
    "schema",
)


def _stage(entity: Entity) -> str:
    return f"stage_{entity.table}"


class SnowflakeSink(Sink):
    dialect = "snowflake"

    def __init__(self, settings: dict[str, str], connection: Any | None = None):
        if connection is None:
            try:
                import snowflake.connector
            except ImportError as exc:
                raise RuntimeError(
                    "The Snowflake sink needs the optional dependency. "
                    "Install it with: pip install -e '.[snowflake]'"
                ) from exc
            params = {k: v for k, v in settings.items() if k in CONNECT_KEYS}
            missing = [k for k in ("account", "user", "warehouse", "database", "schema") if k not in params]
            if missing:
                raise RuntimeError(
                    "Missing Snowflake settings: " + ", ".join(f"SNOWFLAKE_{k.upper()}" for k in missing)
                )
            connection = snowflake.connector.connect(**params, autocommit=True)
        self.con = connection

    def _exec(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        cur = self.con.cursor()
        cur.execute(sql, params)
        return cur

    def setup(self) -> None:
        for entity in ENTITIES.values():
            cols = ",\n    ".join(f"{c.name} {_TYPES[c.kind]}" for c in entity.stored_columns)
            self._exec(
                f"CREATE TABLE IF NOT EXISTS {entity.table} (\n    {cols},\n    _loaded_at TIMESTAMP_NTZ\n)"
            )
            raw = f"{RAW_COLUMN.name} {_TYPES[RAW_COLUMN.kind]}"
            self._exec(f"ALTER TABLE {entity.table} ADD COLUMN IF NOT EXISTS {raw}")
        self._exec(
            "CREATE TABLE IF NOT EXISTS sync_state ("
            "entity VARCHAR, watermark TIMESTAMP_NTZ, updated_at TIMESTAMP_NTZ)"
        )
        self._exec(
            "CREATE TABLE IF NOT EXISTS sync_runs ("
            "run_id VARCHAR, entity VARCHAR, started_at TIMESTAMP_NTZ, ended_at TIMESTAMP_NTZ, "
            "status VARCHAR, rows_fetched NUMBER, rows_merged NUMBER, "
            "watermark_before TIMESTAMP_NTZ, watermark_after TIMESTAMP_NTZ, "
            "filter_expr VARCHAR, api_count NUMBER, error VARCHAR, missing_days VARCHAR)"
        )

    def get_watermark(self, entity: Entity) -> datetime | None:
        row = self._exec("SELECT watermark FROM sync_state WHERE entity = %s", [entity.name]).fetchone()
        return row[0] if row else None

    def start_stage(self, entity: Entity) -> None:
        cols = ", ".join(f"{c.name} {_STAGE_TYPES[c.kind]}" for c in entity.stored_columns)
        self._exec(f"CREATE OR REPLACE TEMPORARY TABLE {_stage(entity)} ({cols})")

    def stage_rows(self, entity: Entity, rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        placeholders = ", ".join("%s" for _ in entity.stored_columns)
        cur = self.con.cursor()
        cur.executemany(f"INSERT INTO {_stage(entity)} VALUES ({placeholders})", list(rows))

    def merge_sql(self, entity: Entity) -> str:
        wm = entity.cursor
        names = [c.name for c in entity.stored_columns]
        source_cols = ", ".join(
            f"PARSE_JSON({c.name}) AS {c.name}" if c.kind == JSON else c.name for c in entity.stored_columns
        )
        updates = ", ".join(f"{c} = s.{c}" for c in names if c != "id")
        insert_cols = ", ".join(names)
        insert_vals = ", ".join(f"s.{c}" for c in names)
        return f"""
MERGE INTO {entity.table} t
USING (
    SELECT {source_cols} FROM {_stage(entity)}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY {wm} DESC NULLS LAST) = 1
) s
ON t.id = s.id
WHEN MATCHED AND (t.{wm} IS NULL OR s.{wm} IS NULL OR s.{wm} >= t.{wm}) THEN UPDATE SET
    {updates}, _loaded_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
WHEN NOT MATCHED THEN INSERT ({insert_cols}, _loaded_at)
    VALUES ({insert_vals}, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ)
""".strip()

    def commit_stage(self, entity: Entity, watermark: datetime | None) -> int:
        self._exec("BEGIN")
        try:
            merged = self._exec(f"SELECT COUNT(DISTINCT id) FROM {_stage(entity)}").fetchone()[0]
            self._exec(self.merge_sql(entity))
            if watermark is not None:
                self._exec(
                    """
MERGE INTO sync_state t USING (SELECT %s AS entity, %s::TIMESTAMP_NTZ AS watermark) s
ON t.entity = s.entity
WHEN MATCHED THEN UPDATE SET
    watermark = GREATEST(COALESCE(t.watermark, s.watermark), s.watermark),
    updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
WHEN NOT MATCHED THEN INSERT (entity, watermark, updated_at)
    VALUES (s.entity, s.watermark, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ)
""".strip(),
                    [entity.name, watermark],
                )
            self._exec("COMMIT")
        except Exception:
            self._exec("ROLLBACK")
            raise
        finally:
            self._exec(f"DROP TABLE IF EXISTS {_stage(entity)}")
        return int(merged)

    def abort_stage(self, entity: Entity) -> None:
        self._exec(f"DROP TABLE IF EXISTS {_stage(entity)}")

    def log_run(self, record: RunRecord) -> None:
        self._exec(
            "INSERT INTO sync_runs VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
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
            self._exec(statement)

    def query(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        cur = self._exec(sql)
        columns = [d[0].lower() for d in cur.description]
        return columns, cur.fetchall()

    def close(self) -> None:
        self.con.close()
