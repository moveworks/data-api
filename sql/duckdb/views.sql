-- Flattened views over the raw tables (DuckDB dialect).
-- sql/views.sql and the use-case queries read only these views, so they run
-- unchanged on DuckDB and Snowflake. Raw JSON stays in the tables; add new
-- detail keys here without reloading.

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
    json_extract_string(detail, '$.ticket_id') AS detail_ticket_id,
    json_extract_string(detail, '$.campaign_id') AS detail_campaign_id,
    json_extract_string(detail, '$.campaign_name') AS detail_campaign_name,
    json_extract_string(detail, '$.usecase_id') AS detail_usecase_id,
    json_extract_string(detail, '$.usecase_name') AS detail_usecase_name,
    json_extract_string(detail, '$.channel_id') AS detail_channel_id,
    json_extract_string(detail, '$.channel_name') AS detail_channel_name,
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
    json_extract_string(detail, '$.content') AS detail_content,
    json_extract_string(detail, '$.domain') AS detail_domain,
    json_extract_string(detail, '$.entity') AS detail_entity,
    json_extract_string(detail, '$.resource_id') AS detail_resource_id,
    json_extract_string(detail, '$.type') AS detail_type,
    json_extract_string(detail, '$.detail') AS detail_detail,
    json_extract_string(detail, '$.platform_name') AS detail_platform_name,
    json_extract_string(detail, '$.agent_id') AS detail_agent_id,
    json_extract_string(detail, '$.agent_name') AS detail_agent_name,
    detail,
    created_time,
    last_updated_time
FROM interactions;

-- outcome sorts each call by the API's served and used flags:
--   success:    used = true. The plugin completed; search plugins count only when they
--               answered with a cited source
--   incomplete: served = true, used = false. The call started but never finished: the user
--               didn't confirm or fill in a detail, didn't grant account access, or no
--               result was recorded
--   failed:     served = false. It errored, found nothing, or a search cited nothing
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
        WHEN used THEN 'success'
        WHEN served THEN 'incomplete'
        ELSE 'failed'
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
    json_extract_string(detail, '$.name') AS detail_name,
    json_extract_string(detail, '$.url') AS detail_url,
    json_extract_string(detail, '$.external_resource_id') AS detail_external_resource_id,
    json_extract_string(detail, '$.domain') AS detail_domain,
    json_extract_string(detail, '$.ticket_type') AS detail_ticket_type,
    json_extract_string(detail, '$.source') AS detail_source,
    json_extract_string(detail, '$.type') AS detail_type,
    detail,
    created_time,
    last_updated_time
FROM plugin_resources;
