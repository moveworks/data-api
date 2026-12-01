"""Parquet sink: append-only files in a folder or object storage, for a data lake.

Layout under the lake root::

    <table>/dt=YYYY-MM-DD/part-<run_id>.parquet   one file per run and day
    _state/sync_state.parquet                      watermark per entity
    _state/sync_runs/<run_id>-<table>.parquet      one run log row per entity

Files are never rewritten. A run writes every day's file for an entity first and
only then saves the new watermark, so a failed run leaves the watermark where it
was. The next run re-reads the overlap, which means the same record can appear in
more than one file. Readers keep the latest version of each record: the row with
the greatest ``last_updated_time`` per ``id``, then the greatest ``_loaded_at``.
The ``query`` method and the views apply that rule.

The root can be a local folder, ``s3://`` (DuckDB httpfs with the AWS credential
chain), ``gs://`` (needs the ``gcs`` extra) or ``az://`` / ``abfs://`` (needs the
``azure`` extra). DuckDB cannot write to Azure or authenticate to Google Cloud
Storage with your default credentials on its own, so those go through fsspec.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any
from urllib.parse import urlsplit

import duckdb

from ..config import ConfigError
from ..schema import BOOLEAN, ENTITIES, JSON, STRING, TIMESTAMP, Entity
from .base import RunRecord, Sink, split_sql

_TYPES = {STRING: "VARCHAR", BOOLEAN: "BOOLEAN", TIMESTAMP: "TIMESTAMP", JSON: "JSON"}
STATE_COLUMNS = (("entity", "VARCHAR"), ("watermark", "TIMESTAMP"), ("updated_at", "TIMESTAMP"))
RUN_COLUMNS = (
    ("run_id", "VARCHAR"),
    ("entity", "VARCHAR"),
    ("started_at", "TIMESTAMP"),
    ("ended_at", "TIMESTAMP"),
    ("status", "VARCHAR"),
    ("rows_fetched", "BIGINT"),
    ("rows_merged", "BIGINT"),
    ("watermark_before", "TIMESTAMP"),
    ("watermark_after", "TIMESTAMP"),
    ("filter_expr", "VARCHAR"),
    ("api_count", "BIGINT"),
    ("error", "VARCHAR"),
    ("missing_days", "VARCHAR"),
)


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _empty_select(columns: Sequence[tuple[str, str]]) -> str:
    return "SELECT " + ", ".join(f"CAST(NULL AS {t}) AS {n}" for n, t in columns) + " WHERE false"


def is_local_path(path: str) -> bool:
    """True for a folder path, including Windows drive letters (C:\\lake, C:/lake), or a file:// URL."""
    scheme = urlsplit(path).scheme
    return scheme in ("", "file") or len(scheme) == 1


def local_path(path: str) -> str:
    return path.removeprefix("file://")


def default_filesystem(root: str, settings: dict[str, str]) -> Any | None:
    """fsspec filesystem for roots DuckDB cannot write on its own, else None."""
    scheme = urlsplit(root).scheme
    if scheme in ("gs", "gcs"):
        try:
            import gcsfs
        except ImportError as exc:
            raise RuntimeError("gs:// lake roots need the gcs extra: pip install -e '.[gcs]'") from exc
        return gcsfs.GCSFileSystem(project=settings.get("gcs_project"))
    if scheme in ("az", "abfs", "abfss"):
        try:
            import adlfs
        except ImportError as exc:
            raise RuntimeError("az:// lake roots need the azure extra: pip install -e '.[azure]'") from exc
        return adlfs.AzureBlobFileSystem(account_name=settings.get("azure_account_name"), anon=False)
    return None


class LakeAccessError(ConfigError):
    """The lake could not be listed. Raised instead of treating the files as missing."""

    def __init__(self, pattern: str, exc: BaseException):
        super().__init__(
            f"Could not check {pattern} in the lake: {exc}. "
            "Nothing was written; fix access to the lake and rerun."
        )


class ParquetSink(Sink):
    dialect = "duckdb"

    def __init__(self, root: str, settings: dict[str, str] | None = None, filesystem: Any | None = None):
        self.root = root.rstrip("/")
        self.settings = settings or {}
        self.scheme = urlsplit(self.root).scheme
        self.local = is_local_path(self.root)
        self.con = duckdb.connect(":memory:")
        self.run_id = "manual"
        self.watermarks: dict[str, datetime] = {}
        self.fs = filesystem if filesystem is not None else default_filesystem(self.root, self.settings)
        if self.fs is not None:
            self.con.register_filesystem(self.fs)
        elif self.scheme == "s3":
            self._setup_s3()

    def _setup_s3(self) -> None:
        options = ["TYPE s3", "PROVIDER credential_chain"]
        if self.settings.get("s3_region"):
            options.append(f"REGION {_quote(self.settings['s3_region'])}")
        endpoint = self.settings.get("s3_endpoint")
        if endpoint:
            # S3-compatible storage: host[:port], or a URL; an http:// URL turns TLS off.
            host = endpoint.split("://", 1)[-1].rstrip("/")
            options.append(f"ENDPOINT {_quote(host)}")
            options.append("URL_STYLE 'path'")
            if endpoint.startswith("http://"):
                options.append("USE_SSL false")
        self.con.execute("INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;")
        self.con.execute(f"CREATE OR REPLACE SECRET lake_s3 ({', '.join(options)})")

    # ----- paths -----

    def path(self, *parts: str) -> str:
        return "/".join([self.root, *parts])

    def _prepare_dir(self, file_path: str) -> None:
        if is_local_path(file_path):
            os.makedirs(os.path.dirname(local_path(file_path)), exist_ok=True)

    def _exists(self, pattern: str) -> bool:
        if self.local and not os.path.exists(local_path(self.root)):
            return False
        if self.fs is not None:
            # fsspec resolves every root form, including abfs://container@account.dfs.core.windows.net.
            try:
                # info() rather than exists() or a bare glob(): fsspec's exists() and directory walk
                # turn other errors into "not found". info() raises FileNotFoundError only.
                if "*" not in pattern:
                    return bool(self.fs.info(pattern))
                self.fs.info(pattern.split("*", 1)[0].rstrip("/"))
                return bool(self.fs.glob(pattern))
            except FileNotFoundError:
                return False
            except Exception as exc:
                # A timeout or denied request must not look like an empty lake: that would
                # drop the watermarks and re-read the whole 30-day window.
                raise LakeAccessError(pattern, exc) from exc
        try:
            if "*" in pattern:
                return bool(self.con.execute("SELECT count(*) FROM glob(?)", [pattern]).fetchone()[0])
            # Object stores can echo back a glob with no wildcard, so list the folder instead.
            folder = pattern.rsplit("/", 1)[0]
            found = self.con.execute("SELECT file FROM glob(?)", [folder + "/*"]).fetchall()

            def bare(path: str) -> str:
                return path.split("://", 1)[-1].rstrip("/")

            return any(bare(row[0]) == bare(pattern) for row in found)
        except duckdb.HTTPException as exc:
            if getattr(exc, "status_code", None) == 404:
                return False
            raise LakeAccessError(pattern, exc) from exc
        except duckdb.Error as exc:
            raise LakeAccessError(pattern, exc) from exc

    def _copy(self, select_sql: str, file_path: str) -> None:
        self._prepare_dir(file_path)
        if not is_local_path(file_path):
            # An object store shows a new object only once its upload completes, so a failed
            # write never leaves a partial file in place.
            self.con.execute(f"COPY ({select_sql}) TO {_quote(file_path)} (FORMAT parquet)")
            return
        # Locally, write beside the target and rename it into place, so a crash mid-write
        # never leaves a truncated file that readers would pick up.
        target = local_path(file_path)
        temp = f"{target}.{self.run_id}.tmp"
        try:
            self.con.execute(f"COPY ({select_sql}) TO {_quote(temp)} (FORMAT parquet)")
            os.replace(temp, target)
        except BaseException:
            if os.path.exists(temp):
                os.remove(temp)
            raise

    # ----- Sink -----

    def begin_run(self, run_id: str) -> None:
        self.run_id = run_id

    def setup(self) -> None:
        self.watermarks = {}
        state = self.path("_state", "sync_state.parquet")
        if self._exists(state):
            for entity, watermark, _ in self.con.execute(
                f"SELECT * FROM read_parquet({_quote(state)})"
            ).fetchall():
                if watermark is not None:
                    self.watermarks[entity] = watermark
        self.refresh()

    def refresh(self) -> None:
        """(Re)create one view per table over the lake files, keeping the latest version of each record."""
        for entity in ENTITIES.values():
            pattern = self.path(entity.table, "*", "*.parquet")
            if self._exists(pattern):
                source = (
                    f"SELECT * EXCLUDE (dt, _run_id) FROM read_parquet({_quote(pattern)}, "
                    "hive_partitioning = true, union_by_name = true) "
                    f"QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY {entity.cursor} DESC NULLS LAST, "
                    "_loaded_at DESC) = 1"
                )
            else:
                columns = [(c.name, _TYPES[c.kind]) for c in entity.stored_columns] + [
                    ("_loaded_at", "TIMESTAMP")
                ]
                source = _empty_select(columns)
            self.con.execute(f"CREATE OR REPLACE VIEW {entity.table} AS {source}")
        state = self.path("_state", "sync_state.parquet")
        runs = self.path("_state", "sync_runs", "*.parquet")
        self.con.execute(
            "CREATE OR REPLACE VIEW sync_state AS "
            + (
                f"SELECT * FROM read_parquet({_quote(state)})"
                if self._exists(state)
                else _empty_select(STATE_COLUMNS)
            )
        )
        self.con.execute(
            "CREATE OR REPLACE VIEW sync_runs AS "
            + (
                f"SELECT * FROM read_parquet({_quote(runs)}, union_by_name = true)"
                if self._exists(runs)
                else _empty_select(RUN_COLUMNS)
            )
        )

    def get_watermark(self, entity: Entity) -> datetime | None:
        return self.watermarks.get(entity.name)

    def start_stage(self, entity: Entity) -> None:
        cols = ", ".join(f"{c.name} {_TYPES[c.kind]}" for c in entity.stored_columns)
        self.con.execute(f"CREATE OR REPLACE TEMP TABLE stage_{entity.table} ({cols})")

    def stage_rows(self, entity: Entity, rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        placeholders = ", ".join("?" for _ in entity.stored_columns)
        self.con.executemany(f"INSERT INTO stage_{entity.table} VALUES ({placeholders})", list(rows))

    def commit_stage(self, entity: Entity, watermark: datetime | None) -> int:
        stage = f"stage_{entity.table}"
        try:
            self.con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {stage}_out AS
                SELECT *,
                    (now() AT TIME ZONE 'UTC') AS _loaded_at,
                    {_quote(self.run_id)} AS _run_id,
                    CAST(COALESCE({entity.partition_column}, {entity.cursor}, now()) AS DATE) AS dt
                FROM {stage}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY {entity.cursor} DESC NULLS LAST) = 1
                """
            )
            days: list[date] = [
                r[0] for r in self.con.execute(f"SELECT DISTINCT dt FROM {stage}_out ORDER BY 1").fetchall()
            ]
            for day in days:
                self._copy(
                    f"SELECT * EXCLUDE (dt) FROM {stage}_out WHERE dt = DATE {_quote(day.isoformat())}",
                    self.path(entity.table, f"dt={day.isoformat()}", f"part-{self.run_id}.parquet"),
                )
            written = self.con.execute(f"SELECT count(*) FROM {stage}_out").fetchone()[0]
            if watermark is not None:
                previous = self.watermarks.get(entity.name)
                self.watermarks[entity.name] = max(watermark, previous) if previous else watermark
                self._write_state()
        finally:
            self.con.execute(f"DROP TABLE IF EXISTS {stage}_out")
            self.con.execute(f"DROP TABLE IF EXISTS {stage}")
        self.refresh()
        return int(written)

    def _write_state(self) -> None:
        values = ", ".join(
            f"({_quote(name)}, TIMESTAMP {_quote(wm.isoformat(sep=' '))}, (now() AT TIME ZONE 'UTC'))"
            for name, wm in sorted(self.watermarks.items())
        )
        select = f"SELECT * FROM (VALUES {values}) AS s(entity, watermark, updated_at)"
        self._copy(select, self.path("_state", "sync_state.parquet"))

    def abort_stage(self, entity: Entity) -> None:
        self.con.execute(f"DROP TABLE IF EXISTS stage_{entity.table}")

    def log_run(self, record: RunRecord) -> None:
        self.con.execute(
            "CREATE OR REPLACE TEMP TABLE run_row (" + ", ".join(f"{n} {t}" for n, t in RUN_COLUMNS) + ")"
        )
        self.con.execute(
            "INSERT INTO run_row VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
        table = ENTITIES[record.entity].table if record.entity in ENTITIES else record.entity
        self._copy(
            "SELECT * FROM run_row", self.path("_state", "sync_runs", f"{record.run_id}-{table}.parquet")
        )
        self.con.execute("DROP TABLE run_row")
        self.refresh()

    def check_synced(self) -> None:
        """Raise unless the lake has a saved state and readable files for every entity."""
        state = self.path("_state", "sync_state.parquet")
        if not self._exists(state):
            raise ConfigError(
                f"No synced data at {self.root}: {state} not found. Run sync or load-sample first."
            )
        for entity in ENTITIES.values():
            pattern = self.path(entity.table, "*", "*.parquet")
            if not self._exists(pattern):
                raise ConfigError(
                    f"No {entity.table} files found under {self.root}, or the folder can't be read."
                )
            try:
                self.con.execute(f"SELECT count(*) FROM {entity.table}").fetchone()
            except duckdb.Error as exc:
                raise LakeAccessError(pattern, exc) from exc

    def export(self, views: Sequence[str], out_root: str) -> dict[str, int]:
        """Write each view, deduplicated, as ``<out_root>/<view>.parquet``. Returns rows per view.

        Checks the lake first, so a wrong root or an unreadable folder writes nothing instead of
        replacing a good export with empty files. Each file is written atomically, as in ``_copy``.
        """
        self.check_synced()
        written = {}
        for view in views:
            self._copy(f"SELECT * FROM {view}", f"{out_root.rstrip('/')}/{view}.parquet")
            written[view] = int(self.con.execute(f"SELECT count(*) FROM {view}").fetchone()[0])
        return written

    def execute_script(self, sql: str) -> None:
        for statement in split_sql(sql):
            self.con.execute(statement)

    def query(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        cur = self.con.execute(sql)
        return [d[0] for d in cur.description], cur.fetchall()

    def json_columns(self, sql: str, columns: list[str]) -> set[str]:
        types = self.con.execute(f"DESCRIBE {sql}").fetchall()
        return {row[0] for row in types if str(row[1]) == "JSON"}

    def close(self) -> None:
        self.con.close()
