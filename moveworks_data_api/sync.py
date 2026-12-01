"""Incremental sync: watermark per entity, overlap re-read, upsert by id."""

from __future__ import annotations

import gzip
import json
import logging
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .normalize import format_timestamp, normalize_record, protect_pii, raw_json
from .schema import ALL_ENTITIES, DEFAULT_ENTITY_ORDER, Entity, get_entity
from .sinks.base import RunRecord, Sink
from .views import render_all

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
STAGE_BATCH_ROWS = 5000
WINDOW_DAYS = 30
# A day's data is due by 23:00 UTC the following day; younger days are not checked.
DAY_DUE_AFTER = timedelta(days=1, hours=23)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@dataclass
class EntityResult:
    entity: str
    status: str
    rows_fetched: int = 0
    rows_merged: int = 0
    watermark: datetime | None = None
    api_count: int | None = None
    error: str | None = None
    missing_days: list[date] = field(default_factory=list)


@dataclass
class SyncResult:
    run_id: str
    entities: list[EntityResult] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(e.status in ("success", "skipped") for e in self.entities)


def last_successful_run(sink: Sink, entity: str) -> datetime | None:
    """Start time of the entity's last successful sync run, from sync_runs."""
    _, rows = sink.query(
        f"SELECT MAX(started_at) FROM sync_runs WHERE entity = '{entity}' AND status = 'success'"
    )
    return rows[0][0] if rows and rows[0][0] is not None else None


def retention_gap(last_success: datetime | None, overlap_hours: int, now: datetime) -> str | None:
    """Describe the gap when the last successful sync is too old for the overlap to cover.

    Based on when the entity last synced, not on its data, so an entity with no new
    rows never trips it. No previous successful run means a first sync: no check.
    """
    if last_success is None:
        return None
    limit = timedelta(days=WINDOW_DAYS) - timedelta(hours=overlap_hours)
    if now - last_success <= limit:
        return None
    return (
        f"the last successful sync started at {format_timestamp(last_success)}, more than {WINDOW_DAYS} "
        f"days minus the {overlap_hours}-hour overlap ago. The API keeps only {WINDOW_DAYS} days, so rows "
        "that arrived in between and are now older than that can no longer be fetched."
    )


@dataclass(frozen=True)
class LoadOptions:
    """How records are prepared before they reach a sink."""

    keep_raw: bool = False
    pii: str = "keep"
    pii_salt: str | None = None

    @classmethod
    def from_config(cls, config: Any) -> LoadOptions:
        return cls(keep_raw=config.keep_raw, pii=config.pii, pii_salt=config.pii_salt)


DEFAULT_OPTIONS = LoadOptions()


def incremental_filter(entity: Entity, watermark: datetime | None, overlap_hours: int) -> str | None:
    """Filter for the next read. No filter on the first run: read all the API retains."""
    if watermark is None:
        return None
    since = watermark - timedelta(hours=overlap_hours)
    return f"{entity.cursor} ge '{format_timestamp(since)}'"


def _load_records(
    sink: Sink,
    entity: Entity,
    pages: Iterable[list[dict[str, Any]]],
    previous_watermark: datetime | None,
    options: LoadOptions = DEFAULT_OPTIONS,
) -> tuple[int, int, datetime | None]:
    wm_index = entity.column_names.index(entity.cursor)
    known = set(entity.column_names)
    unknown: set[str] = set()
    new_watermark = previous_watermark
    fetched = 0
    batch: list[tuple[Any, ...]] = []
    sink.start_stage(entity)
    try:
        for records in pages:
            for record in records:
                unknown.update(k for k in record if k not in known)
                record = protect_pii(entity, record, options.pii, options.pii_salt)
                row = (*normalize_record(entity, record), raw_json(record) if options.keep_raw else None)
                fetched += 1
                value = row[wm_index]
                if value is not None and (new_watermark is None or value > new_watermark):
                    new_watermark = value
                batch.append(row)
            if len(batch) >= STAGE_BATCH_ROWS:
                sink.stage_rows(entity, batch)
                batch = []
        sink.stage_rows(entity, batch)
        merged = sink.commit_stage(entity, new_watermark)
    except BaseException:
        sink.abort_stage(entity)
        raise
    if unknown:
        log.warning(
            "%s: the API returned fields this pipeline does not store as columns: %s. "
            "Turn on raw landing (KEEP_RAW) to keep them in _raw, and add them to schema.py.",
            entity.name,
            ", ".join(sorted(unknown)),
        )
    return fetched, merged, new_watermark


def find_missing_days(sink: Sink, now: datetime) -> list[date]:
    """UTC days in the API window, and already due, with no interactions in the table.

    The check starts at the earliest day the table holds inside the window, so a
    new deployment or a short first sync does not flag days before its data begins.
    """
    window_start = (now - timedelta(days=WINDOW_DAYS)).date()
    last_due = (now - DAY_DUE_AFTER).date()
    _, rows = sink.query(
        "SELECT DISTINCT CAST(created_time AS DATE) FROM interactions "
        f"WHERE created_time >= '{window_start.isoformat()}'"
    )
    present = {date.fromisoformat(str(r[0])[:10]) for r in rows if r[0] is not None}
    if not present:
        return []
    day, missing = max(window_start, min(present)), []
    while day <= last_due:
        if day not in present:
            missing.append(day)
        day += timedelta(days=1)
    return missing


def apply_views(sink: Sink, sql_dir: Path = SQL_DIR) -> None:
    sink.execute_script(render_all(sink.dialect, sql_dir / "views"))


def _sync_entity(
    client: Any,
    sink: Sink,
    entity: Entity,
    filter_expr: str | None,
    before: datetime | None,
    reconcile: bool,
    options: LoadOptions,
) -> EntityResult:
    pages = (page.records for page in client.iter_pages(entity.name, filter_expr))
    fetched, merged, after = _load_records(sink, entity, pages, before, options)
    log.debug("%s: new watermark %s", entity.name, after)
    outcome = EntityResult(entity.name, "success", fetched, merged, after)
    if reconcile and entity.supports_count:
        outcome.api_count = client.count(entity.name, filter_expr)
        if outcome.api_count != fetched:
            log.warning(
                "%s: $count returned %s but %s rows were fetched. Rows can land "
                "between the two calls; re-run if the difference is large.",
                entity.name,
                outcome.api_count,
                fetched,
            )
    return outcome


def run_sync(
    client: Any,
    sink: Sink,
    entities: list[str] | None = None,
    overlap_hours: int = 72,
    reconcile: bool = False,
    accept_gap: bool = False,
    now: Callable[[], datetime] = utcnow,
    sql_dir: Path = SQL_DIR,
    options: LoadOptions = DEFAULT_OPTIONS,
) -> SyncResult:
    result = SyncResult(run_id=uuid.uuid4().hex[:12])
    sink.setup()
    sink.begin_run(result.run_id)
    for name in entities or DEFAULT_ENTITY_ORDER:
        entity = get_entity(name)
        started = now()
        before = sink.get_watermark(entity)
        filter_expr = incremental_filter(entity, before, overlap_hours)
        record = RunRecord(
            run_id=result.run_id,
            entity=name,
            started_at=started,
            ended_at=started,
            status="running",
            watermark_before=before,
            filter_expr=filter_expr,
        )
        log.debug("%s: watermark %s, filter %s", name, before, filter_expr)
        outcome = EntityResult(entity=name, status="failed")
        gap = retention_gap(last_successful_run(sink, name), overlap_hours, started)
        if gap and not accept_gap:
            outcome = EntityResult(
                name, "gap", error=f"{gap} Run sync with --accept-gap to load what the API still holds."
            )
            log.error("%s: %s", name, outcome.error)
        else:
            try:
                outcome = _sync_entity(client, sink, entity, filter_expr, before, reconcile, options)
            except Exception as exc:
                if entity.skip_on_forbidden and getattr(exc, "status", None) == 403:
                    outcome = EntityResult(
                        name, "skipped", error="not enabled for this Moveworks instance (HTTP 403)"
                    )
                    log.warning(
                        "%s skipped: not enabled for this Moveworks instance, or no scope (HTTP 403).", name
                    )
                else:
                    outcome.error = str(exc)
                    log.error("%s failed: %s", name, exc)
            if gap and outcome.status == "success":
                outcome.error = f"Gap accepted: {gap}"
                log.warning("%s: %s", name, outcome.error)
        if name == "interactions" and outcome.status == "success":
            try:
                outcome.missing_days = find_missing_days(sink, now())
            except Exception as exc:
                log.warning("Missing-day check skipped: %s", exc)
            if outcome.missing_days:
                log.warning(
                    "interactions: no rows for %s. Data for a day can arrive late; the next run picks it up.",
                    ", ".join(d.isoformat() for d in outcome.missing_days),
                )
        record.ended_at = now()
        record.status = outcome.status
        record.rows_fetched = outcome.rows_fetched
        record.rows_merged = outcome.rows_merged
        record.watermark_after = outcome.watermark if outcome.status == "success" else before
        record.api_count = outcome.api_count
        record.error = outcome.error
        record.missing_days = ",".join(d.isoformat() for d in outcome.missing_days) or None
        sink.log_run(record)
        log.info(
            "%s: %s, %s rows fetched, %s merged",
            name,
            outcome.status,
            outcome.rows_fetched,
            outcome.rows_merged,
        )
        result.entities.append(outcome)
    apply_views(sink, sql_dir)
    return result


def read_sample_payload(sample_dir: Path, entity: str) -> dict[str, Any]:
    """Read one sample response page, gzip-compressed (``<entity>.json.gz``) or plain (``<entity>.json``)."""
    compressed = sample_dir / f"{entity}.json.gz"
    if compressed.is_file():
        return json.loads(gzip.decompress(compressed.read_bytes()).decode("utf-8"))
    return json.loads((sample_dir / f"{entity}.json").read_text(encoding="utf-8"))


def load_sample(
    sink: Sink, sample_dir: Path, sql_dir: Path = SQL_DIR, options: LoadOptions = DEFAULT_OPTIONS
) -> SyncResult:
    """Load the synthetic sample responses through the same path a live sync uses."""
    result = SyncResult(run_id="sample-" + uuid.uuid4().hex[:8])
    sink.setup()
    sink.begin_run(result.run_id)
    for name in ALL_ENTITIES:
        if not any((sample_dir / f"{name}{ext}").is_file() for ext in (".json.gz", ".json")):
            continue
        entity = get_entity(name)
        payload = read_sample_payload(sample_dir, name)
        started = utcnow()
        before = sink.get_watermark(entity)
        fetched, merged, after = _load_records(sink, entity, [payload["value"]], before, options)
        sink.log_run(
            RunRecord(
                run_id=result.run_id,
                entity=name,
                started_at=started,
                ended_at=utcnow(),
                status="success",
                rows_fetched=fetched,
                rows_merged=merged,
                watermark_before=before,
                watermark_after=after,
                filter_expr="sample_data",
            )
        )
        result.entities.append(EntityResult(name, "success", fetched, merged, after))
    apply_views(sink, sql_dir)
    return result
