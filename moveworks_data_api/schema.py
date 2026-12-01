"""Entity and column definitions for the Data API entities.

Everything the pipeline needs to know about an entity lives here: its API version,
columns, the cursor column used for incremental reads, how lake files are
partitioned and which columns hold personal data. Adding an entity means adding
one ``Entity`` below.
"""

from __future__ import annotations

from dataclasses import dataclass

STRING = "string"
BOOLEAN = "boolean"
TIMESTAMP = "timestamp"
JSON = "json"


@dataclass(frozen=True)
class Column:
    name: str
    kind: str


RAW_COLUMN = Column("_raw", JSON)


@dataclass(frozen=True)
class Entity:
    name: str
    table: str
    columns: tuple[Column, ...]
    api_version: str = "v1"
    # Incremental reads filter on this column, and the newest value read becomes the watermark.
    cursor: str = "last_updated_time"
    # Lake files go to dt=<date of this column>.
    partition_column: str = "created_time"
    pii_columns: tuple[str, ...] = ()
    # Opt-in entities are synced only when named with --entities.
    opt_in: bool = False
    supports_count: bool = True
    # A 403 means the entity is not enabled for the Moveworks instance: skip it, don't fail the run.
    skip_on_forbidden: bool = False

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    @property
    def stored_columns(self) -> tuple[Column, ...]:
        """API columns plus ``_raw``, the full API record as JSON when raw landing is on."""
        return (*self.columns, RAW_COLUMN)

    def kind_of(self, column: str) -> str | None:
        for c in self.columns:
            if c.name == column:
                return c.kind
        return None


def _cols(*pairs: tuple[str, str]) -> tuple[Column, ...]:
    return tuple(Column(name, kind) for name, kind in pairs)


CONVERSATIONS = Entity(
    "conversations",
    "conversations",
    _cols(
        ("id", STRING),
        ("user_id", STRING),
        ("route", STRING),
        ("primary_domain", STRING),
        ("type", STRING),
        ("detail", JSON),
        ("created_time", TIMESTAMP),
        ("last_updated_time", TIMESTAMP),
    ),
)

INTERACTIONS = Entity(
    "interactions",
    "interactions",
    _cols(
        ("id", STRING),
        ("conversation_id", STRING),
        ("user_id", STRING),
        ("parent_interaction_id", STRING),
        ("actor", STRING),
        ("label", STRING),
        ("type", STRING),
        ("platform", STRING),
        ("detail", JSON),
        ("created_time", TIMESTAMP),
        ("last_updated_time", TIMESTAMP),
    ),
)

PLUGIN_CALLS = Entity(
    "plugin-calls",
    "plugin_calls",
    _cols(
        ("id", STRING),
        ("conversation_id", STRING),
        ("interaction_id", STRING),
        ("user_id", STRING),
        ("plugin_name", STRING),
        ("served", BOOLEAN),
        ("used", BOOLEAN),
        ("created_time", TIMESTAMP),
        ("plugin_update_time", TIMESTAMP),
        ("last_updated_time", TIMESTAMP),
    ),
)

PLUGIN_RESOURCES = Entity(
    "plugin-resources",
    "plugin_resources",
    _cols(
        ("id", STRING),
        ("resource_id", STRING),
        ("conversation_id", STRING),
        ("interaction_id", STRING),
        ("plugin_call_id", STRING),
        ("user_id", STRING),
        ("cited", BOOLEAN),
        ("type", STRING),
        ("detail", JSON),
        ("created_time", TIMESTAMP),
        ("last_updated_time", TIMESTAMP),
    ),
)

USERS = Entity(
    "users",
    "users",
    _cols(
        ("id", STRING),
        ("first_name", STRING),
        ("last_name", STRING),
        ("email_addr", STRING),
        ("user_preferred_language", STRING),
        ("access_to_bot", BOOLEAN),
        ("external_ids", JSON),
        ("first_interaction_time", TIMESTAMP),
        ("latest_interaction_time", TIMESTAMP),
        ("last_updated_time", TIMESTAMP),
    ),
    partition_column="last_updated_time",
    pii_columns=("first_name", "last_name", "email_addr"),
)

# Controlled Availability, served on v1beta2. No last_updated_time: read on ingested_time, dedupe on id.
AUDIT_LOGS = Entity(
    "audit-logs",
    "audit_logs",
    _cols(
        ("id", STRING),
        ("created_time", TIMESTAMP),
        ("ingested_time", TIMESTAMP),
        ("type", STRING),
        ("severity", STRING),
        ("source", STRING),
        ("data", JSON),
    ),
    api_version="v1beta2",
    cursor="ingested_time",
    opt_in=True,
    supports_count=False,
    skip_on_forbidden=True,
)

ENTITIES: dict[str, Entity] = {
    e.name: e for e in (USERS, CONVERSATIONS, INTERACTIONS, PLUGIN_CALLS, PLUGIN_RESOURCES, AUDIT_LOGS)
}

# Load order matters only for readability of the run log; every entity is independent.
ALL_ENTITIES = list(ENTITIES)
DEFAULT_ENTITY_ORDER = [name for name, e in ENTITIES.items() if not e.opt_in]


def get_entity(name: str) -> Entity:
    try:
        return ENTITIES[name]
    except KeyError:
        valid = ", ".join(ALL_ENTITIES)
        raise ValueError(f"Unknown entity '{name}'. Valid entities: {valid}") from None
