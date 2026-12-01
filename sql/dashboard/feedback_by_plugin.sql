-- Helpful and Unhelpful feedback on user turns that called each plugin.
WITH called AS (
    SELECT DISTINCT plugin_name, interaction_id FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
)
SELECT
    c.plugin_name,
    SUM(t.helpful) AS helpful,
    SUM(t.unhelpful) AS unhelpful,
    ROUND(100.0 * SUM(t.helpful) / NULLIF(SUM(t.helpful) + SUM(t.unhelpful), 0), 1) AS helpful_pct
FROM called c
JOIN scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant) t ON t.id = c.interaction_id
GROUP BY c.plugin_name
HAVING SUM(t.helpful) + SUM(t.unhelpful) > 0
ORDER BY unhelpful DESC, helpful DESC, c.plugin_name
