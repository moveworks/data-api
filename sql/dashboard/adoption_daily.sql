-- Active and new users and conversations per day. A user is new on the day of their first
-- interaction in the synced data.
WITH firsts AS (
    SELECT user_id, CAST(MIN(created_time) AS DATE) AS first_day
    FROM v_interactions
    WHERE actor = 'user'
    GROUP BY user_id
),
daily AS (
    SELECT
        i.day,
        COUNT(DISTINCT i.user_id) AS active_users,
        COUNT(DISTINCT CASE WHEN f.first_day = i.day THEN i.user_id END) AS new_users,
        COUNT(DISTINCT i.conversation_id) AS conversations
    FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant) i
    LEFT JOIN firsts f ON f.user_id = i.user_id
    WHERE i.actor = 'user'
    GROUP BY i.day
),
days AS (
    SELECT CAST(d AS DATE) AS day
    FROM (SELECT MIN(day) AS lo, MAX(day) AS hi FROM daily) b,
        generate_series(b.lo, b.hi, INTERVAL 1 DAY) AS s(d)
)
SELECT d.day, COALESCE(x.active_users, 0) AS active_users, COALESCE(x.new_users, 0) AS new_users,
    COALESCE(x.conversations, 0) AS conversations
FROM days d
LEFT JOIN daily x ON x.day = d.day
ORDER BY d.day
