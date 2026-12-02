"""Render the view SQL in ``sql/views/`` for one database.

The files are written once with ``{{ }}`` markers for the few expressions that
differ between DuckDB and Snowflake, and rendered here at apply time.
"""

from __future__ import annotations

import re
from pathlib import Path

VIEWS_DIR = Path(__file__).resolve().parent.parent / "sql" / "views"
DIALECTS = ("duckdb", "snowflake")

_DETAIL = re.compile(r"\{\{\s*(text|json)\(\s*(\w+)\s*,\s*'(\w+)'\s*\)\s*\}\}")
_SPINE = re.compile(r"\{\{\s*date_spine\(\s*(\w+)\s*\)\s*\}\}")
_MONTH = re.compile(r"\{\{\s*month_name\(\s*(\w+)\s*\)\s*\}\}")
_ISODOW = re.compile(r"\{\{\s*iso_day_of_week\(\s*(\w+)\s*\)\s*\}\}")
_WEEK = re.compile(r"\{\{\s*week_start\(\s*(\w+)\s*\)\s*\}\}")
# Days in the Snowflake date spine: enough for decades of history.
SPINE_DAYS = 20000


def _detail(dialect: str, kind: str, column: str, key: str) -> str:
    if dialect == "duckdb":
        fn = "json_extract_string" if kind == "text" else "json_extract"
        return f"{fn}({column}, '$.{key}')"
    return f"{column}:{key}::VARCHAR" if kind == "text" else f"{column}:{key}"


def _spine(dialect: str, bounds: str) -> str:
    if dialect == "duckdb":
        return (
            f"SELECT CAST(g.d AS DATE) AS d FROM {bounds}, "
            f"generate_series({bounds}.lo, {bounds}.hi, INTERVAL 1 DAY) AS g(d)"
        )
    return (
        f"SELECT DATEADD(day, g.n, {bounds}.lo) AS d FROM {bounds}, "
        "(SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS n "
        f"FROM TABLE(GENERATOR(ROWCOUNT => {SPINE_DAYS}))) g "
        f"WHERE DATEADD(day, g.n, {bounds}.lo) <= {bounds}.hi"
    )


def _month(dialect: str, expr: str) -> str:
    return f"strftime({expr}, '%B')" if dialect == "duckdb" else f"TO_CHAR({expr}, 'MMMM')"


def _isodow(dialect: str, expr: str) -> str:
    return f"isodow({expr})" if dialect == "duckdb" else f"DAYOFWEEKISO({expr})"


def _week_start(dialect: str, expr: str) -> str:
    # Monday of the week. Snowflake's DATE_TRUNC('week') follows the reader's WEEK_START setting.
    if dialect == "duckdb":
        return f"CAST(DATE_TRUNC('week', {expr}) AS DATE)"
    return f"DATEADD(day, 1 - DAYOFWEEKISO({expr}), CAST({expr} AS DATE))"


def render(sql: str, dialect: str) -> str:
    if dialect not in DIALECTS:
        raise ValueError(f"Unknown dialect: {dialect}")
    sql = _DETAIL.sub(lambda m: _detail(dialect, *m.groups()), sql)
    sql = _SPINE.sub(lambda m: _spine(dialect, m.group(1)), sql)
    sql = _MONTH.sub(lambda m: _month(dialect, m.group(1)), sql)
    sql = _ISODOW.sub(lambda m: _isodow(dialect, m.group(1)), sql)
    sql = _WEEK.sub(lambda m: _week_start(dialect, m.group(1)), sql)
    if "{{" in sql:
        raise ValueError("Unrendered {{ }} marker in view SQL")
    return sql


def view_files(views_dir: Path = VIEWS_DIR) -> list[Path]:
    return sorted(views_dir.glob("*.sql"))


FACTS = ("fact_conversations", "fact_interactions", "fact_plugin_calls", "fact_plugin_resources")
# Power BI relationships, all many-to-one and active: (fact, column, dimension, key, nullable).
POWER_BI_RELATIONSHIPS = (
    *((fact, "created_date", "dim_date", "date", False) for fact in FACTS),
    *((fact, "user_id", "dim_users", "user_id", False) for fact in FACTS),
    ("fact_plugin_calls", "plugin_name", "dim_plugin", "plugin_name", False),
    ("fact_plugin_resources", "plugin_name", "dim_plugin", "plugin_name", True),
)


def power_bi_views(views_dir: Path = VIEWS_DIR) -> list[str]:
    """The star schema views, fact_* and dim_*, in file order."""
    names = re.findall(r"CREATE OR REPLACE VIEW (\w+)", render_all("duckdb", views_dir))
    return [n for n in names if n.startswith(("fact_", "dim_"))]


def render_all(dialect: str, views_dir: Path = VIEWS_DIR) -> str:
    return "\n\n".join(render(p.read_text(encoding="utf-8"), dialect) for p in view_files(views_dir))
