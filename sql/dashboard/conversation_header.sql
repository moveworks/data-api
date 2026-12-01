-- One conversation ($conversation_id): route, type, domain, user and platform. No filters.
SELECT
    c.id AS conversation_id,
    c.route,
    c.type,
    c.primary_domain,
    c.user_id,
    c.created_time,
    c.detail_ticket_id,
    c.detail_campaign_name,
    c.detail_channel_name,
    (SELECT STRING_AGG(DISTINCT platform, ', ') FROM v_interactions WHERE conversation_id = c.id) AS platforms,
    (SELECT STRING_AGG(DISTINCT detail_agent_name, ', ') FROM v_interactions WHERE conversation_id = c.id)
        AS assistants
FROM v_conversations c
WHERE c.id = $conversation_id
