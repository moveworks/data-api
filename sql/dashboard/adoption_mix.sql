-- Active users and user interactions by platform, route, assistant and preferred language.
WITH activity AS (
    SELECT i.user_id, i.platform, i.route, i.assistant, u.user_preferred_language AS language
    FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant) i
    LEFT JOIN v_users u ON u.id = i.user_id
    WHERE i.actor = 'user'
),
dims AS (
    SELECT 'platform' AS dimension, COALESCE(platform, '(unknown)') AS value, user_id FROM activity
    UNION ALL
    SELECT 'route', COALESCE(route, '(unknown)'), user_id FROM activity
    UNION ALL
    SELECT 'language', COALESCE(language, '(unknown)'), user_id FROM activity
    UNION ALL
    SELECT 'assistant', assistant, user_id FROM activity WHERE assistant IS NOT NULL
)
SELECT dimension, value, COUNT(DISTINCT user_id) AS users, COUNT(*) AS interactions
FROM dims
GROUP BY dimension, value
ORDER BY dimension, users DESC, value
