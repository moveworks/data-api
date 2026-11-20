"""Entity and column definitions for the Data API v1 entities."""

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


@dataclass(frozen=True)
class Entity:
    name: str
    table: str
    columns: tuple[Column, ...]

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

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
)

ENTITIES: dict[str, Entity] = {
    e.name: e for e in (CONVERSATIONS, INTERACTIONS, PLUGIN_CALLS, PLUGIN_RESOURCES, USERS)
}

# Load order matters only for readability of the run log; every entity is independent.
DEFAULT_ENTITY_ORDER = ["users", "conversations", "interactions", "plugin-calls", "plugin-resources"]

WATERMARK_COLUMN = "last_updated_time"


def get_entity(name: str) -> Entity:
    try:
        return ENTITIES[name]
    except KeyError:
        valid = ", ".join(DEFAULT_ENTITY_ORDER)
        raise ValueError(f"Unknown entity '{name}'. Valid entities: {valid}") from None
