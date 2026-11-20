-- Flattened views over the raw tables (Snowflake dialect).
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
    detail:ticket_id::VARCHAR AS detail_ticket_id,
    detail:campaign_id::VARCHAR AS detail_campaign_id,
    detail:campaign_name::VARCHAR AS detail_campaign_name,
    detail:usecase_id::VARCHAR AS detail_usecase_id,
    detail:usecase_name::VARCHAR AS detail_usecase_name,
    detail:channel_id::VARCHAR AS detail_channel_id,
    detail:channel_name::VARCHAR AS detail_channel_name,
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
    detail:content::VARCHAR AS detail_content,
    detail:domain::VARCHAR AS detail_domain,
    detail:entity::VARCHAR AS detail_entity,
    detail:resource_id::VARCHAR AS detail_resource_id,
    detail:type::VARCHAR AS detail_type,
    detail:detail::VARCHAR AS detail_detail,
    detail:platform_name::VARCHAR AS detail_platform_name,
    detail:agent_id::VARCHAR AS detail_agent_id,
    detail:agent_name::VARCHAR AS detail_agent_name,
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
    detail:name::VARCHAR AS detail_name,
    detail:url::VARCHAR AS detail_url,
    detail:external_resource_id::VARCHAR AS detail_external_resource_id,
    detail:domain::VARCHAR AS detail_domain,
    detail:ticket_type::VARCHAR AS detail_ticket_type,
    detail:source::VARCHAR AS detail_source,
    detail:type::VARCHAR AS detail_type,
    detail,
    created_time,
    last_updated_time
FROM plugin_resources;
