-- 08 Assistant attribution
-- Volume and friction by assistant, by week. Groups on detail.agent_id (stable)
-- and shows the latest detail.agent_name (admins can rename assistants).
-- agent_id is NULL for the Universal Assistant.
-- Limit: only interactions recorded after agent_id and agent_name were added
-- carry them; earlier rows are left out.

WITH turns AS (
    SELECT
        id,
        user_id,
        created_time,
        COALESCE(detail_agent_id, '') AS agent_key
    FROM v_user_turns
    WHERE detail_agent_id IS NOT NULL
       OR detail_agent_name IS NOT NULL
),
names AS (
    SELECT
        COALESCE(detail_agent_id, '') AS agent_key,
        detail_agent_name AS agent_name
    FROM v_interactions
    WHERE detail_agent_name IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(detail_agent_id, '') ORDER BY created_time DESC
    ) = 1
),
call_counts AS (
    SELECT
        interaction_id,
        COUNT(*) AS calls,
        SUM(CASE WHEN outcome = 'unsuccessful' THEN 1 ELSE 0 END) AS unsuccessful,
        SUM(CASE WHEN outcome = 'served_not_used' THEN 1 ELSE 0 END) AS served_not_used
    FROM v_plugin_calls
    GROUP BY interaction_id
),
unhelpful AS (
    SELECT DISTINCT question_interaction_id AS turn_id
    FROM v_feedback
    WHERE rating = 'UNHELPFUL'
)
SELECT
    CAST(DATE_TRUNC('week', t.created_time) AS DATE) AS week,
    NULLIF(t.agent_key, '') AS agent_id,
    MAX(n.agent_name) AS agent_name,
    COUNT(*) AS user_turns,
    COUNT(DISTINCT t.user_id) AS active_users,
    COALESCE(SUM(c.calls), 0) AS plugin_calls,
    COALESCE(SUM(c.unsuccessful), 0) AS unsuccessful,
    COALESCE(SUM(c.served_not_used), 0) AS served_not_used,
    COUNT(DISTINCT u.turn_id) AS unhelpful_turns
FROM turns t
LEFT JOIN names n ON n.agent_key = t.agent_key
LEFT JOIN call_counts c ON c.interaction_id = t.id
LEFT JOIN unhelpful u ON u.turn_id = t.id
GROUP BY 1, 2
ORDER BY week DESC, user_turns DESC;
