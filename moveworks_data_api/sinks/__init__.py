from __future__ import annotations

from ..config import Config
from .base import RunRecord, Sink

__all__ = ["RunRecord", "Sink", "open_sink"]


def open_sink(config: Config) -> Sink:
    if config.sink == "snowflake":
        from .snowflake_sink import SnowflakeSink

        return SnowflakeSink(config.snowflake)
    from .duckdb_sink import DuckDBSink

    return DuckDBSink(config.duckdb_path)
