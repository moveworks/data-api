"""Entity and column definitions for the Data API entities.

Everything the pipeline needs to know about an entity lives here: its columns,
the cursor column used for incremental reads, how lake files are partitioned and
which columns hold personal data. Adding an entity means adding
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
    # Incremental reads filter on this column, and the newest value read becomes the watermark.
    cursor: str = "last_updated_time"
    # Lake files go to dt=<date of this column>.
    partition_column: str = "created_time"
    pii_columns: tuple[str, ...] = ()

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

ENTITIES: dict[str, Entity] = {
    e.name: e for e in (USERS, CONVERSATIONS, INTERACTIONS, PLUGIN_CALLS, PLUGIN_RESOURCES)
}

# Load order matters only for readability of the run log; every entity is independent.
DEFAULT_ENTITY_ORDER = list(ENTITIES)


def get_entity(name: str) -> Entity:
    try:
        return ENTITIES[name]
    except KeyError:
        valid = ", ".join(DEFAULT_ENTITY_ORDER)
        raise ValueError(f"Unknown entity '{name}'. Valid entities: {valid}") from None
