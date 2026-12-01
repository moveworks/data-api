-- CSAT survey ratings (sql/07): the latest button click per survey, and surveys sent.
-- The rating is the button text.
WITH surveys AS (
    SELECT DISTINCT conversation_id
    FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant)
    WHERE conversation_type = 'CONVERSATION_TYPE_CSAT_NOTIFICATION'
      AND actor = 'bot'
),
final AS (
    SELECT i.conversation_id, i.detail_content AS rating
    FROM v_interactions i
    JOIN surveys s ON s.conversation_id = i.conversation_id
    WHERE i.type = 'INTERACTION_TYPE_BUTTON_CLICK'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY i.conversation_id ORDER BY i.created_time DESC) = 1
)
SELECT
    COALESCE(f.rating, '(blank)') AS rating,
    COUNT(*) AS responses,
    (SELECT COUNT(*) FROM surveys) AS surveys_sent
FROM final f
GROUP BY 1
ORDER BY rating DESC
