"""Command line entry point: ``moveworks-data-api <command>``."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import sys
from decimal import Decimal
from pathlib import Path

import duckdb

from .client import DataApiClient, DataApiError
from .config import ConfigError, load_config
from .dashboard import Dashboard, make_server
from .schema import ALL_ENTITIES
from .sinks import open_sink
from .sinks.base import Sink
from .sinks.duckdb_sink import DuckDBSink
from .sinks.parquet_sink import ParquetSink
from .sync import SQL_DIR, LoadOptions, apply_views, load_sample, run_sync
from .views import DIALECTS, render_all

REPO_DIR = Path(__file__).resolve().parent.parent
DESCRIPTION = "Sync the Moveworks Data API into DuckDB, Parquet or Snowflake and run analysis queries."
TABLE_ROWS = 25


def _env_file(path: str | None) -> str | None:
    if path and not Path(path).is_file():
        raise ConfigError(f"Env file not found: {path}")
    return path


def _cell(value: object) -> str:
    if value is None:
        return ""
    return str(value).replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t")


def _print_table(columns: list[str], rows: list[tuple], limit: int) -> None:
    shown = [tuple(_cell(v) for v in row) for row in rows[:limit]]
    widths = [min(60, max([len(c)] + [len(r[i]) for r in shown])) for i, c in enumerate(columns)]
    print("  ".join(c.ljust(w)[:w] for c, w in zip(columns, widths, strict=True)))
    print("  ".join("-" * w for w in widths))
    for row in shown:
        print("  ".join(v.ljust(w)[:w] for v, w in zip(row, widths, strict=True)))
    if len(rows) > limit:
        print(f"... {len(rows) - limit} more rows")


def _non_negative_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        value = -1
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be 0 or a positive integer, not {text!r}")
    return value


def _json_value(value: object, is_json: bool) -> object:
    if is_json and isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _print_rows(
    columns: list[str], rows: list[tuple], fmt: str, limit: int | None, json_columns: set[str] = frozenset()
) -> None:
    if fmt == "table":
        _print_table(columns, rows, TABLE_ROWS if limit is None else (limit or len(rows)))
        return
    shown = rows[:limit] if limit else rows
    if fmt == "csv":
        writer = csv.writer(sys.stdout)
        writer.writerow(columns)
        writer.writerows(["" if v is None else v for v in row] for row in shown)
    else:
        records = [
            {c: _json_value(v, c in json_columns) for c, v in zip(columns, row, strict=True)} for row in shown
        ]
        print(json.dumps(records, default=str, indent=2, allow_nan=False))


def cmd_sync(args: argparse.Namespace) -> int:
    config = load_config(_env_file(args.env_file))
    client = DataApiClient(config)
    sink = open_sink(config)
    try:
        result = run_sync(
            client,
            sink,
            entities=args.entities,
            overlap_hours=config.overlap_hours,
            reconcile=args.reconcile,
            accept_gap=args.accept_gap,
            options=LoadOptions.from_config(config),
        )
    finally:
        sink.close()
    for e in result.entities:
        line = f"{e.entity:<17} {e.status:<8} fetched={e.rows_fetched} merged={e.rows_merged}"
        if e.api_count is not None:
            line += f" api_count={e.api_count}"
        if e.missing_days:
            line += f"\n    days with no interactions: {', '.join(d.isoformat() for d in e.missing_days)}"
        if e.error:
            line += f"\n    {e.error}"
        print(line)
    print(f"run {result.run_id}: {'success' if result.ok else 'FAILED'} ({client.request_count} requests)")
    return 0 if result.ok else 1


def cmd_status(args: argparse.Namespace) -> int:
    config = load_config(_env_file(args.env_file), require_credentials=False)
    sink = open_sink(config)
    try:
        sink.setup()
        cols, rows = sink.query("SELECT entity, watermark, updated_at FROM sync_state ORDER BY entity")
        _print_table(cols, rows, 50)
        print()
        cols, rows = sink.query(
            "SELECT run_id, entity, status, started_at, rows_fetched, rows_merged, missing_days, error "
            "FROM sync_runs ORDER BY started_at DESC LIMIT 20"
        )
        _print_table(cols, rows, 20)
    finally:
        sink.close()
    return 0


def _open_synced_duckdb(path: str) -> DuckDBSink:
    """Open a DuckDB file read-only. Never creates it."""
    missing = ConfigError(f"No synced data at {path}. Run sync or load-sample first.")
    if not Path(path).is_file():
        raise missing
    sink = DuckDBSink(path, read_only=True)
    _, rows = sink.query("SELECT count(*) FROM information_schema.tables WHERE table_name = 'sync_runs'")
    if not rows[0][0]:
        sink.close()
        raise missing
    return sink


def _open_for_reading(config, duckdb_path: str | None) -> Sink:
    if duckdb_path or config.sink == "duckdb":
        return _open_synced_duckdb(duckdb_path or config.duckdb_path)
    sink = open_sink(config)
    if isinstance(sink, ParquetSink):
        # A Parquet lake has no tables or views until they are created in memory over its files.
        sink.setup()
        apply_views(sink, SQL_DIR)
    return sink


def cmd_query(args: argparse.Namespace) -> int:
    config = load_config(_env_file(args.env_file), require_credentials=False)
    sink = _open_for_reading(config, args.duckdb_path)
    sql = Path(args.sql_file).read_text(encoding="utf-8").strip().rstrip(";")
    try:
        cols, rows = sink.query(sql)
        json_columns = sink.json_columns(sql, cols) if args.format == "json" else set()
    except duckdb.Error as exc:
        raise ConfigError(
            f"The query failed: {exc}\nIf the database was created by an older version of this starter, "
            "run `moveworks-data-api views` (or sync) to update its tables and views."
        ) from None
    finally:
        sink.close()
    _print_rows(cols, rows, args.format, args.limit, json_columns)
    return 0


def cmd_views(args: argparse.Namespace) -> int:
    if args.print:
        print(render_all(args.dialect or "duckdb"))
        return 0
    config = load_config(_env_file(args.env_file), require_credentials=False)
    sink = open_sink(config)
    try:
        sink.setup()
        apply_views(sink, SQL_DIR)
    finally:
        sink.close()
    print("Tables and views are up to date.")
    return 0


def cmd_load_sample(args: argparse.Namespace) -> int:
    target = args.parquet_root or args.duckdb_path
    sink: Sink = ParquetSink(args.parquet_root) if args.parquet_root else DuckDBSink(args.duckdb_path)
    options = LoadOptions(keep_raw=bool(args.parquet_root))
    try:
        result = load_sample(sink, Path(args.sample_dir), options=options)
    finally:
        sink.close()
    for e in result.entities:
        print(f"{e.entity:<17} {e.rows_merged} rows")
    print(f"Loaded synthetic sample data into {target}")
    return 0


def cmd_dashboard(args: argparse.Namespace) -> int:
    sink: Sink
    if args.sample:
        sink = DuckDBSink(":memory:")
        load_sample(sink, Path(args.sample_dir))
        source = "Synthetic sample data"
    elif args.parquet_root:
        config = load_config(_env_file(args.env_file), require_credentials=False)
        sink = ParquetSink(args.parquet_root, config.lake)
        sink.setup()
        apply_views(sink, SQL_DIR)
        source = args.parquet_root
    else:
        config = load_config(_env_file(args.env_file), require_credentials=False)
        path = args.duckdb_path or config.duckdb_path
        sink = _open_synced_duckdb(path)
        source = Path(path).name
    try:
        server = make_server(Dashboard(sink), args.port, source)
    except OSError as exc:
        sink.close()
        raise ConfigError(f"Could not listen on port {args.port}: {exc}") from exc
    host, port = server.server_address[:2]
    print(f"Dashboard for {source}: http://{host}:{port}/  (Ctrl+C to stop)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        sink.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="moveworks-data-api", description=DESCRIPTION)
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_parser(name: str, **kwargs) -> argparse.ArgumentParser:
        p = sub.add_parser(name, **kwargs)
        # SUPPRESS keeps a -v given before the command when none is given after it.
        p.add_argument(
            "-v", "--verbose", action="store_true", default=argparse.SUPPRESS, help="debug logging"
        )
        return p

    def with_env(p: argparse.ArgumentParser) -> argparse.ArgumentParser:
        p.add_argument(
            "--env-file", help="KEY=value file with settings; environment variables take precedence"
        )
        return p

    p = with_env(add_parser("sync", help="incremental sync of every entity"))
    p.add_argument(
        "--entities",
        nargs="+",
        choices=ALL_ENTITIES,
        help="entities to sync; audit-logs is synced only when named",
    )
    p.add_argument("--reconcile", action="store_true", help="compare row counts with $count")
    p.add_argument(
        "--accept-gap",
        action="store_true",
        help="sync even when the last sync is older than the API's 30-day window, accepting the lost days",
    )
    p.set_defaults(func=cmd_sync)

    p = with_env(add_parser("status", help="watermarks and recent runs"))
    p.set_defaults(func=cmd_status)

    p = with_env(add_parser("views", help="create tables and (re)create views"))
    p.add_argument("--print", action="store_true", help="print the view SQL instead of applying it")
    p.add_argument("--dialect", choices=DIALECTS, help="database to render the SQL for, with --print")
    p.set_defaults(func=cmd_views)

    p = with_env(add_parser("query", help="run a SQL file and print the result"))
    p.add_argument("sql_file")
    p.add_argument("--duckdb-path", help="query this DuckDB file instead of the configured sink")
    p.add_argument("--format", choices=("table", "csv", "json"), default="table", help="output format")
    p.add_argument(
        "--limit",
        type=_non_negative_int,
        help=f"rows to print; table default {TABLE_ROWS}, csv and json default all; 0 for all",
    )
    p.set_defaults(func=cmd_query)

    p = add_parser("load-sample", help="load synthetic sample data into a DuckDB file or Parquet folder")
    p.add_argument("--duckdb-path", default="sample.duckdb")
    p.add_argument("--parquet-root", help="write Parquet lake files under this folder instead")
    p.add_argument("--sample-dir", default=str(REPO_DIR / "sample_data"))
    p.set_defaults(func=cmd_load_sample)

    p = with_env(add_parser("dashboard", help="local stats page over the DuckDB file"))
    p.add_argument("--duckdb-path", help="DuckDB file to read instead of the configured one")
    p.add_argument("--parquet-root", help="read a Parquet lake (folder or s3://, gs://, az:// URL) instead")
    p.add_argument("--sample", action="store_true", help="load the synthetic sample data in memory instead")
    p.add_argument("--sample-dir", default=str(REPO_DIR / "sample_data"))
    p.add_argument("--port", type=int, default=8050)
    p.set_defaults(func=cmd_dashboard)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    # urllib3 debug logs include full request lines; keep them quiet.
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    try:
        return args.func(args)
    except (ConfigError, DataApiError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
