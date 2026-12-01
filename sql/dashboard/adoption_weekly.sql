-- Active, new and returning users per week (sql/06). New means the week of the user's first
-- interaction in the synced data.
WITH firsts AS (
    SELECT user_id, CAST(DATE_TRUNC('week', MIN(created_time)) AS DATE) AS first_week
    FROM v_interactions
    WHERE actor = 'user'
    GROUP BY user_id
)
SELECT
    CAST(DATE_TRUNC('week', i.day) AS DATE) AS week,
    COUNT(DISTINCT i.user_id) AS active_users,
    COUNT(DISTINCT CASE WHEN f.first_week = CAST(DATE_TRUNC('week', i.day) AS DATE) THEN i.user_id END) AS new_users,
    COUNT(DISTINCT i.user_id)
        - COUNT(DISTINCT CASE WHEN f.first_week = CAST(DATE_TRUNC('week', i.day) AS DATE) THEN i.user_id END)
        AS returning_users
FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant) i
LEFT JOIN firsts f ON f.user_id = i.user_id
WHERE i.actor = 'user'
GROUP BY 1
ORDER BY 1
