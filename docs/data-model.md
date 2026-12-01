# Data model

The five Data API v1 entities, plus the opt-in `audit-logs` entity, as stored by this pipeline. Column names match the API field names. The [data dictionary](https://docs.moveworks.com/ai-assistant/data-api) on docs.moveworks.com is the reference for field meanings.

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
- A form submission (ticket, live agent, feedback and other forms) points at the bot message that showed the form, not at the user turn. That message can itself follow a button click or another bot message. To link a form to the question behind it, walk up the parent chain to the nearest free-text user turn. `v_form_submissions.turn_interaction_id` does this, within four hops; use it rather than joining `parent_interaction_id` to a user turn.
- Join `plugin_resources` to `plugin_calls` with a LEFT JOIN on `plugin_call_id`. Use `conversation_id` when `plugin_call_id` or `interaction_id` is NULL.
- Every entity carries `user_id`; join to `users.id`.
- The API window is 30 days, so a conversation that started near the edge of your first sync can be missing its earliest interactions. Joins across that edge come up short; this goes away as history builds up.
- New fields can appear in the API at any time. The loader logs a warning naming any top-level field it has no column for, and keeps it in `_raw` when raw landing is on; add it to `moveworks_data_api/schema.py` to get a column. Inside `detail`, every key is kept, so add new keys to the views in [`sql/views/01_tables.sql`](../sql/views/01_tables.sql). A device field (web, mobile, desktop) is expected in a later API release.

## conversations

| Column | Type | Notes |
|---|---|---|
| `id` | string | Conversation ID |
| `user_id` | string | |
| `route` | string | `DM`, `Channel`, `Ticket`, `Notification` |
| `primary_domain` | string | Main domain of the conversation |
| `type` | string | Notification or interception type, for example `CONVERSATION_TYPE_CSAT_NOTIFICATION`. NULL for DMs |
| `detail` | json | Keys by type: ticket notifications `ticket_id`; comms `campaign_id`, `campaign_name`; events and ambient agent notifications `usecase_id`, `usecase_name`; approval requests `type`, `source`, `domain`; channel interception `channel_id`, `channel_name`, `content` (the message that triggered it); ticket interception `ticket_id`, `content`. Other types have no detail |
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
| `platform` | string | Where the interaction happened, for example `slack`, `msteams`, `web`, `movewebchat`, `employeeworks`, `conversationsrestapi` (the Conversations API). Other values can appear |
| `detail` | json | Keys by type: `content`, `domain`, `entity`, `resource_id`, `type`, `detail`, `file_types` (content uploads, an array), `platform_name` (the name of the assistant, or bot, that served the interaction), `agent_id`, `agent_name` |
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
| `failed` | false | false | Failed / no result: it errored, found nothing, or a search cited nothing |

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

`users` is a daily snapshot: the API returns one row per user for each day in its window, all with the same `id`. The table keeps the newest, but the first sync fetches about 30 rows per user, so expect it to take roughly 30 times your user count in rows fetched.

## audit_logs (entity `audit-logs`, opt-in)

Controlled Availability, served on the `v1beta2` path. Sync it with `moveworks-data-api sync --entities audit-logs` (add the other entities to the list to sync them in the same run). Until it is enabled for your Moveworks instance, or if the credential lacks the Audit logs scope, the API returns 403; the run logs the entity as skipped and does not fail.

| Column | Type | Notes |
|---|---|---|
| `id` | string | Event ID. Rows are deduplicated on it |
| `created_time` | timestamp | When the event happened |
| `ingested_time` | timestamp | When the event became readable. Cursor column: incremental reads filter on it |
| `type` | string | For example `EXTERNAL_API`, `AUTHENTICATION`, `PERMISSION_CHANGE`, `CONFIG_CHANGE`. New types can appear |
| `severity` | string | `INFO` or `ERROR` |
| `source` | string | `MOVEWORKS` |
| `data` | json | Event details; fields depend on `type` |

## Views

The SQL in `sql/` reads only these views. Each `detail` key `k` becomes a column `detail_k` (for example `detail.content` becomes `detail_content`); the raw `detail` column is kept too. The views are written once in [`sql/views/`](../sql/views) and rendered for DuckDB or Snowflake when the pipeline applies them (`moveworks-data-api views --print --dialect snowflake` prints them). `sync` and `load-sample` create them; after you edit the views files, run `moveworks-data-api views --env-file .env`.

| View | One row per | Columns |
|---|---|---|
| `v_users` | User (the newest snapshot) | `id`, `first_name`, `last_name`, `email_addr`, `user_preferred_language`, `access_to_bot`, `external_ids`, `first_interaction_time`, `latest_interaction_time`, `last_updated_time` |
| `v_conversations` | Conversation | `id`, `user_id`, `route`, `primary_domain`, `type`, `detail_ticket_id`, `detail_campaign_id`, `detail_campaign_name`, `detail_usecase_id`, `detail_usecase_name`, `detail_channel_id`, `detail_channel_name`, `detail_content`, `detail_type`, `detail_source`, `detail_domain`, `detail`, `created_time`, `last_updated_time` |
| `v_interactions` | Interaction | `id`, `conversation_id`, `user_id`, `parent_interaction_id`, `actor`, `label`, `type`, `platform`, `surface` (see below), `detail_content`, `detail_domain`, `detail_entity`, `detail_resource_id`, `detail_type`, `detail_detail`, `detail_file_types`, `detail_platform_name`, `detail_agent_id`, `detail_agent_name`, `detail`, `created_time`, `last_updated_time` |
| `v_user_turns` | User turn (`actor = 'user'`, free text) | The `v_interactions` columns |
| `v_form_submissions` | Form submission | `id`, `conversation_id`, `user_id`, `platform`, `created_time`, `label`, `detail_detail` (the form name; a ticket number for `file_ticket`), `detail_content`, `detail_resource_id`, `parent_interaction_id` (the bot message that showed the form), `turn_interaction_id` (the nearest free-text user turn up the parent chain, within four hops) |
| `v_feedback` | Helpful or Unhelpful signal | `id`, `conversation_id`, `user_id`, `platform`, `created_time`, `source` (`form` or `reaction`), `rating` (`HELPFUL` or `UNHELPFUL`), `comment` (forms only), `parent_interaction_id`, `question_interaction_id` (the user turn the feedback is about) |
| `v_plugin_calls` | Plugin call | `id`, `conversation_id`, `interaction_id`, `user_id`, `plugin_name`, `served`, `used`, `outcome` (see [Plugin call outcomes](#plugin-call-outcomes)), `created_time`, `plugin_update_time`, `last_updated_time` |
| `v_plugin_resources` | Plugin resource | `id`, `resource_id`, `conversation_id`, `interaction_id`, `plugin_call_id`, `user_id`, `cited`, `type`, `detail_name`, `detail_url`, `detail_snippet`, `detail_external_resource_id`, `detail_external_system`, `detail_domain`, `detail_ticket_type`, `detail_source`, `detail_type`, `detail`, `created_time`, `last_updated_time` |
| `v_conversation_surface` | Conversation | `conversation_id`, `surface`, `platform`, `assistant_name` (from the conversation's first interaction; conversations have no platform of their own), `surface_count` (above 1 means it moved between surfaces), `interactions`, `first_interaction_time` |
| `v_audit_logs` | Audit log event | `id`, `created_time`, `ingested_time`, `type`, `severity`, `source`, `data` |
| `fact_conversations`, `fact_interactions`, `fact_plugin_calls`, `fact_plugin_resources`, `dim_users`, `dim_plugin`, `dim_date` | Star schema row | For Power BI and other BI tools. See the README section on Power BI |

`v_interactions.surface` groups `platform` into surfaces: `slack` Slack, `msteams` Microsoft Teams, `web` Web app, `movewebchat` Embedded web chat, `employeeworks` EmployeeWorks web app, `conversationsrestapi` Conversations API. Any other value passes through unchanged. The mapping is one `CASE` you can edit.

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
| Ticket filed | `v_form_submissions` with `label = 'file_ticket'`, or `label` in (`handoff`, `mw_form`) with your ticket form name in `detail_detail`, linked to the question by `turn_interaction_id`; `RESOURCE_TYPE_TICKET` resources | Ticket outcome |
| Live agent request | `v_form_submissions` with your live agent form name in `detail_detail`; `Start Live Agent Chat` plugin calls | Session outcome |
| Content gap | Knowledge plugin calls that failed, returned no resources, or cited none | An explicit "no answer" flag |
| Unresolved conversation | Derived only | A resolution field |
| CSAT | `conversations.type = 'CONVERSATION_TYPE_CSAT_NOTIFICATION'`; rating in the latest button click's `detail.content`; comment in `mw_form` submissions with `detail.detail = 'CSAT Feedback'` | A numeric score |
| Assistant | `interactions.detail.agent_id` (stable) and `agent_name` (display name) | Assistant on plugin calls or conversations |
| Surface | `v_interactions.surface`; `v_conversation_surface` per conversation; Conversations API bots by `detail.platform_name` | The Conversations API caller or client |
| Channel interception | `conversations.type = 'CONVERSATION_TYPE_CHANNEL_INTERCEPTION'`, channel in `detail.channel_name` | Whether the intercepted question was resolved |

## Not available in the API

Plan around these; none of them can be derived from the five entities today:

- Plugin error reason, error code and latency
- Live agent session ID, wait time and session outcome
- A numeric CSAT score (the rating is button text)
- The language of each interaction (only `users.user_preferred_language`)
- Device (web, mobile, desktop)
- Channel on conversations other than channel interception, and channel on interactions
- The outcome of a channel or ticket interception
- Ticket state, approval decisions and notification delivery status
