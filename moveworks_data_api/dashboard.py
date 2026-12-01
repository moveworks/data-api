"""Local drill-down dashboard over the DuckDB file: ``moveworks-data-api dashboard``.

Each view's queries live in ``sql/dashboard/<name>.sql`` and are served read-only at
``/api/<name>``. Request values reach DuckDB only as named parameters (``$start``,
``$plugin`` ...), never as SQL text.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import duckdb

from .sinks.base import split_sql
from .sync import SQL_DIR

HOST = "127.0.0.1"
DASHBOARD_SQL = SQL_DIR / "dashboard"
STATIC_DIR = Path(__file__).resolve().parent / "static"
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/app.css": ("app.css", "text/css; charset=utf-8"),
}
EMPTY_NOTE = "No data in the synced range."
MAX_VALUE_LENGTH = 200

GLOBAL_FILTERS = ("start", "end", "platform", "route", "domain", "assistant")
TEXT_PARAMS = (
    "platform",
    "route",
    "domain",
    "assistant",
    "plugin",
    "topic",
    "search",
    "user_id",
    "conversation_id",
)
CHOICE_PARAMS = {
    "outcome": ("incomplete", "failed"),
    "kind": ("ticket", "live_agent"),
}
ALLOWED_PARAMS = frozenset((*GLOBAL_FILTERS, *TEXT_PARAMS, *CHOICE_PARAMS, "show_names"))
QUERY_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
PARAM_NAME = re.compile(r"\$([a-z_][a-z0-9_]*)")
SQL_COMMENT = re.compile(r"--[^\n]*")

log = logging.getLogger(__name__)


class ParamError(ValueError):
    """A request parameter was unknown or malformed."""


def query_names(sql_dir: Path = DASHBOARD_SQL) -> list[str]:
    return sorted(p.stem for p in sql_dir.glob("*.sql") if not p.stem.startswith("_"))


def parse_params(raw: dict[str, list[str]]) -> dict[str, Any]:
    """Validate request parameters. Empty values mean no filter."""
    params: dict[str, Any] = {}
    for key, values in raw.items():
        if key not in ALLOWED_PARAMS:
            raise ParamError(f"unknown parameter: {key}")
        value = values[-1].strip() if values else ""
        if len(value) > MAX_VALUE_LENGTH:
            raise ParamError(f"{key} is too long")
        if not value:
            continue
        if key in ("start", "end"):
            try:
                params[key] = date.fromisoformat(value).isoformat()
            except ValueError:
                raise ParamError(f"{key} must be a date (YYYY-MM-DD)") from None
        elif key in CHOICE_PARAMS:
            if value not in CHOICE_PARAMS[key]:
                raise ParamError(f"{key} must be one of {', '.join(CHOICE_PARAMS[key])}")
            params[key] = value
        elif key == "show_names":
            params[key] = value.lower() in ("1", "true", "yes")
        else:
            params[key] = value
    if "start" in params and "end" in params:
        start, end = date.fromisoformat(params["start"]), date.fromisoformat(params["end"])
        if start > end:
            raise ParamError("start must not be after end")
        length = end - start + timedelta(days=1)
        params["prev_start"] = (start - length).isoformat()
        params["prev_end"] = (start - timedelta(days=1)).isoformat()
    return params


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, list | tuple):
        return [_json_value(v) for v in value]
    return value


class Dashboard:
    """Runs the dashboard queries against one DuckDB connection (a DuckDB file or a Parquet lake)."""

    def __init__(self, sink: Any, sql_dir: Path = DASHBOARD_SQL):
        self.sink = sink
        self.sql_dir = sql_dir
        self.names = set(query_names(sql_dir))
        # One statement at a time: a macro over a missing view (an entity not synced yet) must
        # not stop the others from loading. Queries that need it show their empty state.
        for statement in split_sql((sql_dir / "_macros.sql").read_text(encoding="utf-8")):
            try:
                sink.con.execute(statement)
            except duckdb.Error as exc:
                log.debug("dashboard macro unavailable: %s", exc)

    def run(self, name: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Run ``sql/dashboard/<name>.sql`` and return ``{"columns", "rows"}``, plus ``note`` when empty."""
        if name not in self.names or not QUERY_NAME.match(name):
            raise KeyError(name)
        sql = (self.sql_dir / f"{name}.sql").read_text(encoding="utf-8")
        params = params or {}
        wanted = set(PARAM_NAME.findall(SQL_COMMENT.sub("", sql)))
        bound = {key: params.get(key, False if key == "show_names" else None) for key in wanted}
        try:
            cur = self.sink.con.execute(sql, bound)
            columns = [d[0] for d in cur.description]
            rows = cur.fetchall()
        except duckdb.Error as exc:
            log.debug("query %s unavailable: %s", name, exc)
            return {"columns": [], "rows": [], "note": EMPTY_NOTE}
        result: dict[str, Any] = {"columns": columns, "rows": [[_json_value(v) for v in r] for r in rows]}
        if not rows:
            result["note"] = EMPTY_NOTE
        return result


def make_server(dashboard: Dashboard, port: int, source: str) -> HTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            if url.path in STATIC_FILES:
                filename, content_type = STATIC_FILES[url.path]
                self._send(200, content_type, (STATIC_DIR / filename).read_bytes())
            elif url.path == "/api/source":
                self._send_json(200, {"source": source})
            elif url.path.startswith("/api/") and url.path[5:] in dashboard.names:
                try:
                    params = parse_params(parse_qs(url.query, keep_blank_values=True))
                except ParamError as exc:
                    self._send_json(400, {"error": str(exc)})
                    return
                self._send_json(200, dashboard.run(url.path[5:], params))
            else:
                self._send(404, "text/plain; charset=utf-8", b"not found")

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            self._send(status, "application/json", json.dumps(body).encode("utf-8"))

        def _send(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            pass

    # Single-threaded on purpose: one DuckDB connection serves every request.
    return HTTPServer((HOST, port), Handler)
