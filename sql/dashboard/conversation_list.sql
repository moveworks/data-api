-- Conversations with activity in scope, newest first. $search matches question text or the
-- conversation id; $user_id narrows to one user.
WITH scoped AS (
    SELECT * FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant)
),
turns AS (
    SELECT * FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
),
calls AS (
    SELECT conversation_id, COUNT(*) AS plugin_calls,
        SUM(CASE WHEN outcome <> 'success' THEN 1 ELSE 0 END) AS calls_not_successful
    FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
    GROUP BY conversation_id
),
convs AS (
    SELECT
        conversation_id,
        MIN(created_time) AS started,
        ANY_VALUE(route) AS route,
        ANY_VALUE(platform) AS platform,
        ANY_VALUE(user_id) AS user_id,
        ANY_VALUE(conversation_type) AS conversation_type
    FROM scoped
    GROUP BY conversation_id
),
turn_stats AS (
    SELECT
        conversation_id,
        COUNT(*) AS questions,
        ARG_MIN(question, created_time) AS first_question,
        ARG_MIN(domain, created_time) AS domain,
        MAX(GREATEST(ticket, live_agent)) AS escalated,
        MAX(unhelpful) AS unhelpful
    FROM turns
    GROUP BY conversation_id
)
SELECT
    c.conversation_id,
    c.started,
    c.route,
    c.platform,
    COALESCE(ts.domain, '(none)') AS domain,
    COALESCE(ts.first_question, REPLACE(REPLACE(c.conversation_type, 'CONVERSATION_TYPE_', ''), '_', ' '))
        AS first_question,
    COALESCE(ts.questions, 0) AS questions,
    COALESCE(k.plugin_calls, 0) AS plugin_calls,
    COALESCE(k.calls_not_successful, 0) AS calls_not_successful,
    COALESCE(ts.escalated, 0) AS escalated,
    COALESCE(ts.unhelpful, 0) AS unhelpful,
    c.user_id
FROM convs c
LEFT JOIN turn_stats ts ON ts.conversation_id = c.conversation_id
LEFT JOIN calls k ON k.conversation_id = c.conversation_id
WHERE ($user_id IS NULL OR c.user_id = $user_id)
  AND (
        $search IS NULL
        OR c.conversation_id = $search
        OR EXISTS (
            SELECT 1 FROM turns t
            WHERE t.conversation_id = c.conversation_id
              AND t.question ILIKE '%' || $search || '%'
        )
  )
ORDER BY c.started DESC
LIMIT 200
