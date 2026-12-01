-- The most active users. Names come back only when $show_names is true, since users hold
-- personal data.
WITH turns AS (
    SELECT * FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
)
SELECT
    t.user_id,
    CASE WHEN $show_names THEN NULLIF(TRIM(CONCAT_WS(' ', u.first_name, u.last_name)), '') END AS name,
    u.user_preferred_language AS language,
    COUNT(*) AS questions,
    COUNT(DISTINCT t.conversation_id) AS conversations,
    SUM(GREATEST(t.ticket, t.live_agent)) AS escalated,
    SUM(t.unhelpful) AS unhelpful,
    MAX(t.day) AS last_active
FROM turns t
LEFT JOIN v_users u ON u.id = t.user_id
GROUP BY t.user_id, name, language
ORDER BY questions DESC, t.user_id
LIMIT 50
