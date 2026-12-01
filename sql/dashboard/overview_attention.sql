-- What needs attention: plugin and domain pairs ranked by friction, as in sql/05.
--   impact_score = failed + 0.5 * incomplete + unhelpful + escalated
-- unhelpful and escalated count distinct user turns that called the plugin. Escalations
-- are not counted against the plugins whose job is to escalate.
WITH turns AS (
    SELECT id, unhelpful, GREATEST(ticket, live_agent) AS escalated
    FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
),
scored AS (
    SELECT
        pc.plugin_name,
        COALESCE(pc.domain, '(none)') AS domain,
        COUNT(*) AS calls,
        SUM(CASE WHEN pc.outcome = 'success' THEN 1 ELSE 0 END) AS success,
        SUM(CASE WHEN pc.outcome = 'failed' THEN 1 ELSE 0 END) AS failed,
        SUM(CASE WHEN pc.outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
        COUNT(DISTINCT CASE WHEN t.unhelpful = 1 THEN pc.interaction_id END) AS unhelpful,
        COUNT(DISTINCT CASE WHEN t.escalated = 1
            AND pc.plugin_name NOT IN (SELECT plugin_name FROM escalation_plugins())
            THEN pc.interaction_id END) AS escalated
    FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant) pc
    LEFT JOIN turns t ON t.id = pc.interaction_id
    GROUP BY 1, 2
)
SELECT
    plugin_name,
    domain,
    calls,
    ROUND(100.0 * success / calls, 1) AS success_rate,
    incomplete,
    failed,
    unhelpful,
    escalated,
    failed + 0.5 * incomplete + unhelpful + escalated AS impact_score
FROM scored
WHERE failed + incomplete + unhelpful + escalated > 0
ORDER BY impact_score DESC, calls DESC, plugin_name, domain
LIMIT 15
