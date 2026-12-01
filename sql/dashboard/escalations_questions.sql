-- Questions that led to a ticket or live agent request, newest first.
-- $kind narrows to ticket or live_agent, $plugin to turns that called one plugin.
WITH plugins AS (
    SELECT interaction_id, STRING_AGG(DISTINCT plugin_name, ', ') AS plugins,
        BOOL_OR(plugin_name = $plugin) AS called_plugin
    FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
    GROUP BY interaction_id
)
SELECT
    t.created_time,
    CASE WHEN t.ticket = 1 AND t.live_agent = 1 THEN 'both' WHEN t.ticket = 1 THEN 'ticket' ELSE 'live_agent' END
        AS escalation,
    COALESCE(t.domain, '(none)') AS domain,
    t.topic,
    t.question,
    p.plugins,
    t.conversation_id
FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant) t
LEFT JOIN plugins p ON p.interaction_id = t.id
WHERE (t.ticket = 1 OR t.live_agent = 1)
  AND ($kind IS NULL OR ($kind = 'ticket' AND t.ticket = 1) OR ($kind = 'live_agent' AND t.live_agent = 1))
  AND ($plugin IS NULL OR p.called_plugin)
ORDER BY t.created_time DESC
LIMIT 300
