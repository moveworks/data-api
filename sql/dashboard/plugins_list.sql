-- Every plugin: success rate, why calls didn't succeed, and what happened next.
-- Outcomes (v_plugin_calls.outcome):
--   success:    the plugin completed. Search plugins count only when they answered with a
--               cited source
--   incomplete: the call started but never finished, because the user didn't confirm or
--               fill in a detail, didn't grant account access, or no result was recorded
--   failed:     failed or no result: it errored, found nothing, or a search cited nothing
-- escalated_after is blank for plugins whose job is to escalate. weekly_success_rate is
-- the success rate per week, oldest first, for the trend line.
WITH calls AS (
    SELECT * FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
),
turns AS (
    SELECT id, unhelpful, GREATEST(ticket, live_agent) AS escalated
    FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
),
weeks AS (
    SELECT DISTINCT CAST(DATE_TRUNC('week', day) AS DATE) AS week FROM calls
),
weekly AS (
    SELECT
        plugin_name,
        CAST(DATE_TRUNC('week', day) AS DATE) AS week,
        ROUND(100.0 * SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) / COUNT(*), 1) AS rate
    FROM calls
    GROUP BY 1, 2
),
spark AS (
    SELECT p.plugin_name, LIST(w.rate ORDER BY wk.week) AS weekly_success_rate
    FROM (SELECT DISTINCT plugin_name FROM calls) p
    CROSS JOIN weeks wk
    LEFT JOIN weekly w ON w.plugin_name = p.plugin_name AND w.week = wk.week
    GROUP BY p.plugin_name
)
SELECT
    c.plugin_name,
    COUNT(*) AS calls,
    ROUND(100.0 * SUM(CASE WHEN c.outcome = 'success' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_rate,
    SUM(CASE WHEN c.outcome = 'success' THEN 1 ELSE 0 END) AS success,
    SUM(CASE WHEN c.outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
    SUM(CASE WHEN c.outcome = 'failed' THEN 1 ELSE 0 END) AS failed,
    COUNT(DISTINCT CASE WHEN t.unhelpful = 1 THEN c.interaction_id END) AS unhelpful,
    CASE WHEN c.plugin_name NOT IN (SELECT plugin_name FROM escalation_plugins())
        THEN COUNT(DISTINCT CASE WHEN t.escalated = 1 THEN c.interaction_id END) END AS escalated_after,
    ANY_VALUE(s.weekly_success_rate) AS weekly_success_rate
FROM calls c
LEFT JOIN turns t ON t.id = c.interaction_id
LEFT JOIN spark s ON s.plugin_name = c.plugin_name
GROUP BY c.plugin_name
ORDER BY success_rate, calls DESC, c.plugin_name
