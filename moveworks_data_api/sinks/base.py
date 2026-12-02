"""The interface every sink implements.

A sync writes each entity into a staging area first. Only after every page of
an entity has been fetched does ``commit_stage`` merge it into the target table
and move the watermark, in one transaction. A failed fetch calls
``abort_stage`` and leaves the table and watermark as they were.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from ..schema import Entity


@dataclass
class RunRecord:
    run_id: str
    entity: str
    started_at: datetime
    ended_at: datetime
    status: str
    rows_fetched: int = 0
    rows_merged: int = 0
    watermark_before: datetime | None = None
    watermark_after: datetime | None = None
    filter_expr: str | None = None
    api_count: int | None = None
    error: str | None = None
    missing_days: str | None = None


class Sink(ABC):
    dialect: str

    def begin_run(self, run_id: str) -> None:  # noqa: B027
        """Called once at the start of a sync with its run ID. Optional."""

    @abstractmethod
    def setup(self) -> None:
        """Create tables if they do not exist. Never drops data."""

    @abstractmethod
    def get_watermark(self, entity: Entity) -> datetime | None: ...

    @abstractmethod
    def start_stage(self, entity: Entity) -> None: ...

    @abstractmethod
    def stage_rows(self, entity: Entity, rows: Sequence[tuple[Any, ...]]) -> None: ...

    @abstractmethod
    def commit_stage(self, entity: Entity, watermark: datetime | None) -> int:
        """Merge staged rows into the table and save the watermark. Returns rows merged."""

    @abstractmethod
    def abort_stage(self, entity: Entity) -> None: ...

    @abstractmethod
    def log_run(self, record: RunRecord) -> None: ...

    @abstractmethod
    def execute_script(self, sql: str) -> None: ...

    @abstractmethod
    def query(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]: ...

    def json_columns(self, sql: str, columns: list[str]) -> set[str]:
        """Columns of a query's result that hold JSON documents. Sinks that can tell override this."""
        return set()

    @abstractmethod
    def close(self) -> None: ...


def split_sql(script: str) -> list[str]:
    """Split a SQL script on semicolons that end a line. Comment-only chunks are dropped."""
    statements = []
    current: list[str] = []
    for line in script.splitlines():
        current.append(line)
        if line.rstrip().endswith(";"):
            statements.append("\n".join(current))
            current = []
    if current:
        statements.append("\n".join(current))
    cleaned = []
    for stmt in statements:
        body = "\n".join(
            ln for ln in stmt.splitlines() if ln.strip() and not ln.strip().startswith("--")
        ).strip()
        if body:
            cleaned.append(stmt.strip().rstrip(";"))
    return cleaned
