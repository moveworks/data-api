-- Unhelpful feedback with the question and the assistant's reply, newest first (sql/03).
WITH latest_reply AS (
    SELECT parent_interaction_id, detail_content AS bot_reply
    FROM v_interactions
    WHERE actor = 'bot'
      AND parent_interaction_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY parent_interaction_id ORDER BY created_time DESC) = 1
),
plugins AS (
    SELECT interaction_id, STRING_AGG(DISTINCT plugin_name, ', ') AS plugins
    FROM v_plugin_calls
    GROUP BY interaction_id
)
SELECT
    f.created_time,
    f.source,
    COALESCE(t.domain, '(none)') AS domain,
    t.question,
    r.bot_reply,
    f.comment,
    p.plugins,
    t.conversation_id
FROM v_feedback f
JOIN scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant) t ON t.id = f.question_interaction_id
LEFT JOIN latest_reply r ON r.parent_interaction_id = f.question_interaction_id
LEFT JOIN plugins p ON p.interaction_id = f.question_interaction_id
WHERE f.rating = 'UNHELPFUL'
ORDER BY f.created_time DESC
LIMIT 300
