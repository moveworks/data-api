-- Flattened views over the loaded tables. One source for DuckDB and Snowflake:
-- markers in double braces are rendered for the target database when views are
-- applied (moveworks_data_api/views.py; `moveworks-data-api views --print` shows the result).
--   text(detail, 'key')  a detail key as text
--   json(detail, 'key')  a detail key as JSON, for arrays and objects
-- Raw JSON stays in the tables. Add new detail keys here without reloading.

CREATE OR REPLACE VIEW v_users AS
SELECT
    id,
    first_name,
    last_name,
    email_addr,
    user_preferred_language,
    access_to_bot,
    external_ids,
    first_interaction_time,
    latest_interaction_time,
    last_updated_time
FROM users
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY last_updated_time DESC NULLS LAST) = 1;

CREATE OR REPLACE VIEW v_conversations AS
SELECT
    id,
    user_id,
    route,
    primary_domain,
    type,
    {{text(detail, 'ticket_id')}} AS detail_ticket_id,
    {{text(detail, 'campaign_id')}} AS detail_campaign_id,
    {{text(detail, 'campaign_name')}} AS detail_campaign_name,
    {{text(detail, 'usecase_id')}} AS detail_usecase_id,
    {{text(detail, 'usecase_name')}} AS detail_usecase_name,
    {{text(detail, 'channel_id')}} AS detail_channel_id,
    {{text(detail, 'channel_name')}} AS detail_channel_name,
    detail,
    created_time,
    last_updated_time
FROM conversations;

CREATE OR REPLACE VIEW v_interactions AS
SELECT
    id,
    conversation_id,
    user_id,
    parent_interaction_id,
    actor,
    label,
    type,
    platform,
    {{text(detail, 'content')}} AS detail_content,
    {{text(detail, 'domain')}} AS detail_domain,
    {{text(detail, 'entity')}} AS detail_entity,
    {{text(detail, 'resource_id')}} AS detail_resource_id,
    {{text(detail, 'type')}} AS detail_type,
    {{text(detail, 'detail')}} AS detail_detail,
    {{text(detail, 'platform_name')}} AS detail_platform_name,
    {{text(detail, 'agent_id')}} AS detail_agent_id,
    {{text(detail, 'agent_name')}} AS detail_agent_name,
    detail,
    created_time,
    last_updated_time
FROM interactions;

-- outcome puts each call in one AI Assistant Insights plugin status bucket:
--   used:            used = true. Served and used in the interaction
--   served_not_used: served = true, used = false
--   unsuccessful:    served = false. Considered but not served
-- Served is used plus served_not_used.
CREATE OR REPLACE VIEW v_plugin_calls AS
SELECT
    id,
    conversation_id,
    interaction_id,
    user_id,
    plugin_name,
    served,
    used,
    CASE
        WHEN used THEN 'used'
        WHEN served THEN 'served_not_used'
        ELSE 'unsuccessful'
    END AS outcome,
    created_time,
    plugin_update_time,
    last_updated_time
FROM plugin_calls;

CREATE OR REPLACE VIEW v_plugin_resources AS
SELECT
    id,
    resource_id,
    conversation_id,
    interaction_id,
    plugin_call_id,
    user_id,
    cited,
    type,
    {{text(detail, 'name')}} AS detail_name,
    {{text(detail, 'url')}} AS detail_url,
    {{text(detail, 'external_resource_id')}} AS detail_external_resource_id,
    {{text(detail, 'domain')}} AS detail_domain,
    {{text(detail, 'ticket_type')}} AS detail_ticket_type,
    {{text(detail, 'source')}} AS detail_source,
    {{text(detail, 'type')}} AS detail_type,
    detail,
    created_time,
    last_updated_time
FROM plugin_resources;
