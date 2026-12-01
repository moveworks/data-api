"""Turn API records into typed rows for a sink.

Rules applied to every value before it is stored:

* Empty strings become NULL.
* Timestamps on or before 1970-01-01T00:00:00 become NULL. Both are placeholder
  values, not data, and treating them as NULL keeps counts and joins honest.
* JSON fields (``detail``, ``external_ids``) are stored as JSON text, unchanged.
* Timestamps are parsed as UTC and stored without a time zone.

Personal data in entities with ``Entity.pii_columns`` can be kept, hashed or
dropped before anything is stored, including the raw record.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from .schema import BOOLEAN, JSON, STRING, TIMESTAMP, Entity

EPOCH = datetime(1970, 1, 1)

_TS_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?"
    r"(Z|[+-]\d{2}:?\d{2})?$"
)


def parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 string into a naive UTC datetime. Returns None for placeholders."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    else:
        text = str(value).strip()
        if not text:
            return None
        match = _TS_RE.match(text)
        if not match:
            raise ValueError(f"Unrecognized timestamp: {text!r}")
        year, month, day, hour, minute, second, fraction, zone = match.groups()
        micros = int((fraction or "0")[:6].ljust(6, "0"))
        parsed = datetime(int(year), int(month), int(day), int(hour), int(minute), int(second or 0), micros)
        if zone and zone != "Z":
            sign = 1 if zone[0] == "+" else -1
            digits = zone[1:].replace(":", "")
            offset = timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
            parsed = parsed - sign * offset
    if parsed <= EPOCH:
        return None
    return parsed


def format_timestamp(value: datetime) -> str:
    """Format a naive UTC datetime for an OData ``$filter`` literal."""
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _string(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"), sort_keys=True)
    text = str(value)
    return text if text != "" else None


def _boolean(value: Any) -> bool | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("true", "1"):
            return True
        if lowered in ("false", "0"):
            return False
    if isinstance(value, (int, float)):
        return bool(value)
    raise ValueError(f"Unrecognized boolean: {value!r}")


def _json(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return json.dumps(value)
        if value in ({}, []):
            return None
    if value in ({}, []):
        return None
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


_CONVERTERS = {STRING: _string, BOOLEAN: _boolean, TIMESTAMP: parse_timestamp, JSON: _json}


def normalize_record(entity: Entity, record: dict[str, Any]) -> tuple[Any, ...]:
    """Return one row in ``entity.columns`` order. Unknown keys are ignored."""
    return tuple(_CONVERTERS[col.kind](record.get(col.name)) for col in entity.columns)


_PERSON_NAME_KEY = re.compile(
    r"^(?:(?:first|last|middle|full|display|given|family|preferred)_name|nickname"
    r"|(?:manager|user|employee|contact)(?:_[a-z]+)*_name)$"
)
_EMAIL_KEY = re.compile(r"^(?:e?mail|email_addr(?:ess)?|[a-z_]+_email)$")
_EMAIL_VALUE = re.compile(r"^[^@\s/:]+@[^@\s/:]+\.[^@\s/:]+$")


def _snake(key: str) -> str:
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", key).lower()


def _is_email(text: str) -> bool:
    return bool(_EMAIL_VALUE.match(text.strip()))


def hash_pii(column: str, value: Any, salt: str) -> str:
    """Salted SHA-256 hex of a value. Emails are trimmed and lowercased first so they join across systems.

    Only spaces are trimmed, as SQL TRIM does in DuckDB and Snowflake, so the documented recipe matches.
    """
    text = str(value).strip(" ")
    if column == "email_addr" or _is_email(text):
        text = text.lower()
    return hashlib.sha256(f"{salt}{text}".encode()).hexdigest()


def _is_personal(key: str | None, parent: str | None, value: str) -> bool:
    if key is None:
        return False
    if _PERSON_NAME_KEY.match(key) or _EMAIL_KEY.match(key):
        return True
    # Identity system IDs are often emails or UPNs; other IDs there are kept for joins.
    return parent == "external_ids" and key == "external_id" and _is_email(value)


def _protect(value: Any, key: str | None, parent: str | None, mode: str, salt: str) -> Any:
    if isinstance(value, dict):
        return {k: _protect(v, _snake(k), key, mode, salt) for k, v in value.items()}
    if isinstance(value, list):
        return [_protect(v, key, parent, mode, salt) for v in value]
    if not isinstance(value, str) or value == "" or not _is_personal(key, parent, value):
        return value
    return None if mode == "drop" else hash_pii(key or "", value, salt)


def protect_pii(entity: Entity, record: dict[str, Any], mode: str, salt: str | None = None) -> dict[str, Any]:
    """Return the record with personal data kept (``keep``), hashed (``hash``) or set to NULL (``drop``).

    For entities with personal data columns, at any depth: person name keys (``first_name``,
    ``display_name``, ``manager_name`` and the like), email keys (``email``, ``mail``,
    ``email_addr``, ``*_email``) and email-shaped ``external_ids[].external_id`` values. So name
    and email fields the schema does not know yet never reach ``_raw`` in clear.
    """
    if mode == "keep" or not entity.pii_columns:
        return record
    return _protect(record, None, None, mode, salt or "")


def raw_json(record: dict[str, Any]) -> str:
    return json.dumps(record, separators=(",", ":"), sort_keys=True)
