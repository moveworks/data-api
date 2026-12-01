-- Everything recorded for one conversation ($conversation_id), in time order: interactions,
-- the plugin calls they triggered, and the resources each call returned. No filters.
-- parent_id links a plugin call to its interaction and a resource to its plugin call.
SELECT *
FROM (
SELECT
    created_time,
    'interaction' AS item,
    id,
    parent_interaction_id AS parent_id,
    actor,
    type,
    label,
    COALESCE(detail_content, detail_detail, detail_resource_id) AS text,
    detail_domain AS domain,
    detail_entity AS topic,
    detail_agent_name AS assistant,
    CAST(NULL AS VARCHAR) AS plugin_name,
    CAST(NULL AS BOOLEAN) AS served,
    CAST(NULL AS BOOLEAN) AS used,
    CAST(NULL AS BOOLEAN) AS cited,
    CAST(NULL AS VARCHAR) AS url
FROM v_interactions
WHERE conversation_id = $conversation_id
UNION ALL
SELECT
    created_time, 'plugin_call', id, interaction_id, NULL, outcome, NULL, NULL, NULL, NULL, NULL,
    plugin_name, served, used, NULL, NULL
FROM v_plugin_calls
WHERE conversation_id = $conversation_id
UNION ALL
SELECT
    created_time, 'resource', id, plugin_call_id, NULL, type, NULL,
    COALESCE(detail_name, detail_external_resource_id, detail_ticket_type), detail_domain, NULL, NULL,
    NULL, NULL, NULL, cited, detail_url
FROM v_plugin_resources
WHERE conversation_id = $conversation_id
) timeline
ORDER BY created_time,
    CASE item WHEN 'interaction' THEN 0 WHEN 'plugin_call' THEN 1 ELSE 2 END,
    id
