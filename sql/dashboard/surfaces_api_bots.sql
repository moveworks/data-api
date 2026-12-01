-- Conversations API traffic split by the assistant (bot) that served it,
-- interactions.detail.platform_name.
WITH turns AS (
    SELECT * FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
    WHERE platform = 'conversationsrestapi'
),
calls AS (
    SELECT * FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
    WHERE platform = 'conversationsrestapi'
),
turn_stats AS (
    SELECT
        COALESCE(assistant_name, '(unnamed)') AS item,
        COUNT(DISTINCT user_id) AS users,
        COUNT(DISTINCT conversation_id) AS conversations,
        COUNT(*) AS questions,
        ROUND(100.0 * SUM(deflected) / COUNT(*), 1) AS deflection_pct,
        SUM(GREATEST(ticket, live_agent)) AS escalated,
        SUM(unhelpful) AS unhelpful
    FROM turns
    GROUP BY 1
),
call_stats AS (
    SELECT
        COALESCE(assistant_name, '(unnamed)') AS item,
        COUNT(*) AS plugin_calls,
        SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) AS success,
        SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed,
        SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete
    FROM calls
    GROUP BY 1
)
SELECT
    t.item,
    t.users,
    t.conversations,
    t.questions,
    t.deflection_pct,
    t.escalated,
    t.unhelpful,
    COALESCE(c.plugin_calls, 0) AS plugin_calls,
    ROUND(100.0 * c.success / NULLIF(c.plugin_calls, 0), 1) AS success_rate,
    COALESCE(c.incomplete, 0) AS incomplete,
    COALESCE(c.failed, 0) AS failed
FROM turn_stats t
LEFT JOIN call_stats c ON c.item = t.item
ORDER BY t.questions DESC, t.item
