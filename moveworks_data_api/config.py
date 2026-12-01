"""Configuration from environment variables, with an optional env file.

Values already set in the environment take precedence over the env file.
Secrets are never included in ``repr`` output.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

PREFIX = "MOVEWORKS_DATA_API_"
CLIENT_ID_VAR = "MOVEWORKS_DATA_API_CLIENT_ID"
CLIENT_SECRET_VAR = "MOVEWORKS_DATA_API_CLIENT_SECRET"
API_KEY_VAR = "MOVEWORKS_DATA_API_KEY"
RECORDS_PATH = "/export/v1/records"

# Base URLs from docs.moveworks.com ("Identify the correct API URL for your environment").
REGIONS: dict[str, str] = {
    "us": "https://api.moveworks.ai/export/v1/records",
    "eu": "https://api.am-eu-central.moveworks.ai/export/v1/records",
    "ca": "https://api.am-ca-central.moveworks.ai/export/v1/records",
    "gov": "https://api.moveworksgov.ai/export/v1/records",
    "au": "https://api.am-ap-southeast.moveworks.ai/export/v1/records",
    "jp": "https://api.jp.moveworks.com/export/v1/records",
    "uk": "https://api.uk.moveworks.com/export/v1/records",
    "us-prod4": "https://api.prod4.us.moveworks.com/export/v1/records",
    "us-prod3": "https://api.prod3.us.moveworks.com/export/v1/records",
}

DEFAULT_REQUESTS_PER_MINUTE = 100
DEFAULT_OVERLAP_HOURS = 72
SINKS = ("duckdb", "snowflake", "parquet")
PII_MODES = ("keep", "hash", "drop")
TRUE_VALUES = ("1", "true", "yes", "on")
FALSE_VALUES = ("0", "false", "no", "off")


class ConfigError(ValueError):
    pass


def read_env_file(path: str | os.PathLike[str]) -> dict[str, str]:
    """Parse KEY=VALUE lines. Blank lines and lines starting with # are skipped."""
    values: dict[str, str] = {}
    for raw in Path(path).read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, sep, value = line.partition("=")
        if not sep:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        values[key.strip()] = value
    return values


@dataclass
class Config:
    base_url: str
    token_url: str
    client_id: str | None = field(default=None, repr=False)
    client_secret: str | None = field(default=None, repr=False)
    api_key: str | None = field(default=None, repr=False)
    requests_per_minute: int = DEFAULT_REQUESTS_PER_MINUTE
    overlap_hours: int = DEFAULT_OVERLAP_HOURS
    sink: str = "duckdb"
    duckdb_path: str = "moveworks_data_api.duckdb"
    snowflake: dict[str, str] = field(default_factory=dict, repr=False)
    lake_root: str | None = None
    lake: dict[str, str] = field(default_factory=dict, repr=False)
    keep_raw: bool = False
    pii: str = "keep"
    pii_salt: str | None = field(default=None, repr=False)

    @property
    def auth_mode(self) -> str:
        return "oauth" if self.client_id else "api_key"

    def records_url(self, api_version: str) -> str:
        """Base URL for an API version: ``.../export/v1/records`` becomes ``.../export/<version>/records``."""
        if api_version == "v1" or not self.base_url.endswith(RECORDS_PATH):
            return self.base_url
        return self.base_url[: -len(RECORDS_PATH)] + f"/export/{api_version}/records"


def _token_url_for(base_url: str) -> str:
    parts = urlsplit(base_url)
    return f"{parts.scheme}://{parts.netloc}/oauth/v1/token"


def load_config(
    env_file: str | os.PathLike[str] | None = None,
    environ: dict[str, str] | None = None,
    require_credentials: bool = True,
) -> Config:
    env: dict[str, str] = {}
    if env_file is not None:
        env.update(read_env_file(env_file))
    env.update(os.environ if environ is None else environ)

    def get(name: str, default: str | None = None) -> str | None:
        value = env.get(PREFIX + name)
        return value if value not in (None, "") else default

    base_url = get("BASE_URL")
    if base_url is None:
        region = (get("REGION", "us") or "us").lower()
        if region not in REGIONS:
            raise ConfigError(
                f"Unknown {PREFIX}REGION '{region}'. Use one of: {', '.join(REGIONS)}, "
                f"or set {PREFIX}BASE_URL."
            )
        base_url = REGIONS[region]
    base_url = base_url.rstrip("/")
    if not urlsplit(base_url).path:
        base_url += RECORDS_PATH

    client_id = env.get(CLIENT_ID_VAR) or None
    client_secret = env.get(CLIENT_SECRET_VAR) or None
    api_key = env.get(API_KEY_VAR) or None
    if require_credentials:
        if client_id and not client_secret:
            raise ConfigError(f"{CLIENT_ID_VAR} is set but {CLIENT_SECRET_VAR} is not.")
        if not client_id and not api_key:
            raise ConfigError(f"Set {API_KEY_VAR}, or {CLIENT_ID_VAR} and {CLIENT_SECRET_VAR} (OAuth 2.0).")

    try:
        rpm = int(get("REQUESTS_PER_MINUTE", str(DEFAULT_REQUESTS_PER_MINUTE)))
        overlap = int(get("OVERLAP_HOURS", str(DEFAULT_OVERLAP_HOURS)))
    except ValueError as exc:
        raise ConfigError(f"Invalid integer setting: {exc}") from None
    if rpm < 1:
        raise ConfigError(f"{PREFIX}REQUESTS_PER_MINUTE must be at least 1.")
    if overlap < 0:
        raise ConfigError(f"{PREFIX}OVERLAP_HOURS must not be negative.")

    sink = (get("SINK", "duckdb") or "duckdb").lower()
    if sink not in SINKS:
        raise ConfigError(f"{PREFIX}SINK must be one of: {', '.join(SINKS)}.")
    lake_root = get("LAKE_ROOT")
    if sink == "parquet" and not lake_root:
        raise ConfigError(
            f"{PREFIX}SINK=parquet needs {PREFIX}LAKE_ROOT (a folder, or s3://, gs:// or az:// URL)."
        )

    keep_raw_text = (get("KEEP_RAW", "true" if sink == "parquet" else "false") or "").lower()
    if keep_raw_text not in TRUE_VALUES + FALSE_VALUES:
        raise ConfigError(f"{PREFIX}KEEP_RAW must be true or false.")

    pii = (get("PII", "keep") or "keep").lower()
    if pii not in PII_MODES:
        raise ConfigError(f"{PREFIX}PII must be one of: {', '.join(PII_MODES)}.")
    pii_salt = get("PII_SALT")
    if pii == "hash" and not pii_salt:
        raise ConfigError(f"{PREFIX}PII=hash needs {PREFIX}PII_SALT, a secret you keep the same across runs.")

    snowflake = {
        key[len("SNOWFLAKE_") :].lower(): value
        for key, value in env.items()
        if key.startswith("SNOWFLAKE_") and value != ""
    }

    return Config(
        base_url=base_url,
        token_url=get("TOKEN_URL") or _token_url_for(base_url),
        client_id=client_id,
        client_secret=client_secret,
        api_key=api_key,
        requests_per_minute=rpm,
        overlap_hours=overlap,
        sink=sink,
        duckdb_path=get("DUCKDB_PATH", "moveworks_data_api.duckdb") or "moveworks_data_api.duckdb",
        snowflake=snowflake,
        lake_root=lake_root.rstrip("/") if lake_root else None,
        lake={
            key[len(PREFIX + "LAKE_") :].lower(): value
            for key, value in env.items()
            if key.startswith(PREFIX + "LAKE_") and key != PREFIX + "LAKE_ROOT" and value != ""
        },
        keep_raw=keep_raw_text in TRUE_VALUES,
        pii=pii,
        pii_salt=pii_salt,
    )
