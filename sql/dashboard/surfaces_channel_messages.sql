-- The channel messages the assistant intercepted, newest first.
SELECT
    c.created_time,
    COALESCE(c.detail_channel_name, c.detail_channel_id, '(unnamed)') AS channel,
    c.detail_content AS message,
    s.surface,
    c.primary_domain AS domain,
    c.id AS conversation_id
FROM v_conversations c
LEFT JOIN v_conversation_surface s ON s.conversation_id = c.id
WHERE c.type = 'CONVERSATION_TYPE_CHANNEL_INTERCEPTION'
  AND c.id IN (SELECT conversation_id FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant))
ORDER BY c.created_time DESC
LIMIT 200
