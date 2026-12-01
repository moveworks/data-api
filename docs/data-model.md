# Data model

The five Data API v1 entities, as stored by this pipeline. Column names match the API field names. The [data dictionary](https://docs.moveworks.com/ai-assistant/data-api) on docs.moveworks.com is the reference for field meanings.

Types below are the stored types: `string`, `boolean`, `timestamp` (UTC, no time zone) and `json` (DuckDB `JSON`, Snowflake `VARIANT`, Parquet string with the JSON logical type). Every table also has:

- `_loaded_at`: when the pipeline last wrote the row.
- `_raw`: the full API record as JSON, when raw landing is on (`MOVEWORKS_DATA_API_KEEP_RAW`, on by default for the Parquet sink). It keeps fields this pipeline does not have columns for yet, so you can rebuild tables from it later. NULL when raw landing is off.

With `MOVEWORKS_DATA_API_PII=hash` or `drop`, `users.first_name`, `last_name` and `email_addr` are hashed or emptied before they are stored, in the columns and in `_raw`. See [configuration](configuration.md#personal-data).

## Relationships

```mermaid
erDiagram
    users ||--o{ conversations : "user_id"
    users ||--o{ interactions : "user_id"
    conversations ||--o{ interactions : "conversation_id"
    interactions ||--o{ interactions : "parent_interaction_id"
    interactions ||--o{ plugin_calls : "interaction_id"
    plugin_calls ||--o{ plugin_resources : "plugin_call_id"
    conversations ||--o{ plugin_resources : "conversation_id"
```

Join rules:

- A **user turn** is an interaction with `actor = 'user'` and `type = 'INTERACTION_TYPE_FREE_TEXT'` (view `v_user_turns`).
- `plugin_calls.interaction_id` points at the user turn that triggered the call.
- Bot replies and user follow-ups (button clicks, link clicks, form submissions) point at the earlier interaction through `parent_interaction_id`.
- Join `plugin_resources` to `plugin_calls` with a LEFT JOIN on `plugin_call_id`. Use `conversation_id` when `plugin_call_id` or `interaction_id` is NULL.
- Every entity carries `user_id`; join to `users.id`.
- The API window is 30 days, so a conversation that started near the edge of your first sync can be missing its earliest interactions. Joins across that edge come up short; this goes away as history builds up.
- New fields can appear in the API at any time. The loader logs a warning naming any top-level field it has no column for, and keeps it in `_raw` when raw landing is on; add it to `moveworks_data_api/schema.py` to get a column. Inside `detail`, every key is kept, so add new keys to the views in [`sql/views/01_tables.sql`](../sql/views/01_tables.sql).

## conversations

| Column | Type | Notes |
|---|---|---|
| `id` | string | Conversation ID |
| `user_id` | string | |
| `route` | string | `DM`, `Channel`, `Ticket`, `Notification` |
| `primary_domain` | string | Main domain of the conversation |
| `type` | string | Notification or interception type, for example `CONVERSATION_TYPE_CSAT_NOTIFICATION`. NULL for DMs |
| `detail` | json | Type-specific keys, for example `ticket_id`, `campaign_id`, `campaign_name`, `channel_id`, `channel_name` |
| `created_time` | timestamp | |
| `last_updated_time` | timestamp | Watermark column |

## interactions

| Column | Type | Notes |
|---|---|---|
| `id` | string | Interaction ID |
| `conversation_id` | string | |
| `user_id` | string | |
| `parent_interaction_id` | string | The interaction this one responds to |
| `actor` | string | `user` or `bot` |
| `label` | string | Form submissions only: `feedback`, `file_ticket`, `mw_form`, `handoff` |
| `type` | string | `INTERACTION_TYPE_FREE_TEXT`, `_BOT_MESSAGE`, `_BUTTON_CLICK`, `_LINK_CLICK`, `_CONTENT_UPLOAD`, `_UIFORM_SUBMISSION`, `_USER_ATTESTATION` |
| `platform` | string | Chat surface, for example `slack`, `msteams` |
| `detail` | json | Keys by type: `content`, `domain`, `entity`, `resource_id`, `type`, `detail`, `file_types`, `platform_name`, `agent_id`, `agent_name` |
| `created_time` | timestamp | |
| `last_updated_time` | timestamp | Watermark column |

## plugin_calls (entity `plugin-calls`)

| Column | Type | Notes |
|---|---|---|
| `id` | string | Plugin call ID |
| `conversation_id` | string | |
| `interaction_id` | string | The user turn that triggered the call |
| `user_id` | string | |
| `plugin_name` | string | Native plugins use the product name (for example `Knowledge Base`, `Create Ticket`); custom plugins use the name configured in Tool Studio |
| `served` | boolean | The call produced a result or started a step. False when it errored, found nothing, or a search cited nothing |
| `used` | boolean | The plugin completed. Search plugins count only when they answered with a cited source. It does not say whether the user acted on the result |
| `created_time` | timestamp | |
| `plugin_update_time` | timestamp | Last update of the plugin call |
| `last_updated_time` | timestamp | Watermark column |

### Plugin call outcomes

`v_plugin_calls.outcome` sorts every call into one of three outcomes from the two flags:

| Outcome | `served` | `used` | Meaning |
|---|---|---|---|
| `success` | true | true | The plugin completed. Search plugins count only when they answered with a cited source |
| `incomplete` | true | false | The call started but never finished, because the user didn't confirm or fill in a detail, didn't grant account access, or no result was recorded |
| `failed` | false | false | Failed or no result: it errored, found nothing, or a search cited nothing |

## plugin_resources (entity `plugin-resources`)

| Column | Type | Notes |
|---|---|---|
| `id` | string | Plugin resource ID |
| `resource_id` | string | ID of the resource (article, ticket, form, ...) |
| `conversation_id` | string | |
| `interaction_id` | string | May be NULL |
| `plugin_call_id` | string | May be NULL; use a LEFT JOIN |
| `user_id` | string | |
| `cited` | boolean | Cited in the assistant's response |
| `type` | string | `RESOURCE_TYPE_KNOWLEDGE`, `_FILE`, `_FORM`, `_TICKET`, `_APPROVAL`, `_HANDOFF`, `_RECORD`, `_PERSON`, `_GROUP`, `_SOFTWARE`, `_ROOM`, `_IDENTITY_SYSTEM`, `_INTERNAL_KNOWLEDGE`, `_UPLOADED_CONTENT`, `_UNSPECIFIED`. `_UNSPECIFIED` rows have no detail; label them rather than count them as content |
| `detail` | json | Keys by type: `external_resource_id`, `name`, `url`, `snippet`, `domain`, `ticket_type`, `source`, `type`, `external_system` (handoffs) |
| `created_time` | timestamp | |
| `last_updated_time` | timestamp | Watermark column |

## users

| Column | Type | Notes |
|---|---|---|
| `id` | string | User record ID |
| `first_name`, `last_name`, `email_addr` | string | Personal data; restrict access in your database |
| `user_preferred_language` | string | |
| `access_to_bot` | boolean | |
| `external_ids` | json | Array of `{connector_name, external_id, source}`. Use it, or `email_addr`, to join your HR or identity data |
| `first_interaction_time`, `latest_interaction_time` | timestamp | |
| `last_updated_time` | timestamp | Watermark column |

Users have no department, location or role fields. Bring those from your own systems.

## Views

The views are written once in [`sql/views/`](../sql/views) and rendered for DuckDB or Snowflake when the pipeline applies them (`moveworks-data-api views --print --dialect snowflake` prints them).

| View | Contents |
|---|---|
| `v_users`, `v_conversations`, `v_interactions`, `v_plugin_calls`, `v_plugin_resources` | One per table, with `detail` keys as columns (`detail_<key>`) and `v_plugin_calls.outcome` |
| `v_user_turns`, `v_feedback` | Typed user questions; Helpful and Unhelpful signals tied to the question they rate |
| `fact_conversations`, `fact_interactions`, `fact_plugin_calls`, `fact_plugin_resources`, `dim_users`, `dim_plugin`, `dim_date` | Star schema for Power BI and other BI tools. See the README section on Power BI |

## Pipeline tables

| Table | Contents |
|---|---|
| `sync_state` | One row per entity: the watermark (greatest `last_updated_time` loaded) and when it was saved |
| `sync_runs` | One row per entity per run: `run_id`, `entity`, `started_at`, `ended_at`, `status`, `rows_fetched`, `rows_merged` (distinct IDs in the batch), `watermark_before`, `watermark_after`, `filter_expr`, `api_count` (with `--reconcile`), `error`, `missing_days` (on `interactions` rows: comma-separated UTC days with no interactions) |

## Failure signals

What you can compute from the API today, and what it does not tell you.

| Signal | How | Not available |
|---|---|---|
| Plugin failed or found nothing | `outcome = 'failed'` (`served = false`) | Error reason or code |
| Plugin call incomplete | `outcome = 'incomplete'` (`served = true AND used = false`) | Which step it stopped on, or whether the user is still deciding |
| Negative feedback | `v_feedback.rating = 'UNHELPFUL'`: feedback forms (`label = 'feedback'`) and Helpful / Unhelpful reactions (link clicks) | Comment text on reactions |
| Ticket filed | Form submissions with `label = 'file_ticket'`, or `label` in (`handoff`, `mw_form`) with your ticket form name in `detail.detail`; `RESOURCE_TYPE_TICKET` resources | Ticket outcome |
| Live agent request | Form submissions with your live agent form name in `detail.detail`; `Start Live Agent Chat` plugin calls | Session outcome |
| Content gap | Knowledge plugin calls that failed, returned no resources, or cited none | An explicit "no answer" flag |
| Unresolved conversation | Derived only | A resolution field |
| CSAT | `conversations.type = 'CONVERSATION_TYPE_CSAT_NOTIFICATION'`; rating in the latest button click's `detail.content`; comment in `mw_form` submissions with `detail.detail = 'CSAT Feedback'` | A numeric score |
| Assistant | `interactions.detail.agent_id` (stable) and `agent_name` (display name) | Assistant on plugin calls or conversations |

## Not available in the API

Plan around these; none of them can be derived from the five entities today:

- Plugin error reason, error code and latency
- Live agent session ID, wait time and session outcome
- A numeric CSAT score (the rating is button text)
- The language of each interaction (only `users.user_preferred_language`)
- Device (web, mobile, desktop), expected as a new field in a later release
- Channel on conversations other than channel interception, and channel on interactions
- The outcome of a channel or ticket interception
- Ticket state, approval decisions and notification delivery status
