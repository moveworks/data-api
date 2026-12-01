-- Escalations after each plugin: user turns that called the plugin and then had a ticket or
-- live agent form. Plugins whose job is to escalate are marked.
WITH turns AS (
    SELECT id, ticket, live_agent FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
),
called AS (
    SELECT DISTINCT plugin_name, interaction_id FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
)
SELECT
    c.plugin_name,
    c.plugin_name IN (SELECT plugin_name FROM escalation_plugins()) AS escalates_by_design,
    COUNT(*) AS questions,
    SUM(t.ticket) AS ticket,
    SUM(t.live_agent) AS live_agent,
    ROUND(100.0 * SUM(GREATEST(t.ticket, t.live_agent)) / COUNT(*), 1) AS escalation_pct
FROM called c
JOIN turns t ON t.id = c.interaction_id
GROUP BY 1, 2
ORDER BY escalates_by_design, SUM(GREATEST(t.ticket, t.live_agent)) DESC, questions DESC, c.plugin_name
