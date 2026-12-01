-- Channel interception: questions the assistant picked up in Slack or Teams channels,
-- by channel name, with the outcome of the plugin calls they triggered.
WITH channels AS (
    SELECT id, COALESCE(detail_channel_name, detail_channel_id, '(unnamed)') AS channel
    FROM v_conversations
    WHERE type = 'CONVERSATION_TYPE_CHANNEL_INTERCEPTION'
),
turns AS (
    SELECT t.*, ch.channel FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant) t JOIN channels ch ON ch.id = t.conversation_id
),
calls AS (
    SELECT pc.*, ch.channel FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant) pc JOIN channels ch ON ch.id = pc.conversation_id
),
turn_stats AS (
    SELECT channel, ANY_VALUE(surface) AS surface, COUNT(DISTINCT conversation_id) AS conversations,
        COUNT(*) AS questions, SUM(GREATEST(ticket, live_agent)) AS escalated
    FROM turns
    GROUP BY channel
),
call_stats AS (
    SELECT
        channel,
        COUNT(*) AS plugin_calls,
        SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) AS success,
        SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
        SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed
    FROM calls
    GROUP BY channel
)
SELECT
    t.channel,
    t.surface,
    t.conversations,
    t.questions,
    t.escalated,
    COALESCE(c.plugin_calls, 0) AS plugin_calls,
    COALESCE(c.success, 0) AS success,
    COALESCE(c.incomplete, 0) AS incomplete,
    COALESCE(c.failed, 0) AS failed
FROM turn_stats t
LEFT JOIN call_stats c ON c.channel = t.channel
ORDER BY t.conversations DESC, t.channel
