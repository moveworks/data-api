-- Weekly retention: users grouped by the week of their first interaction in the synced data,
-- and how many of them were active in each later week.
WITH firsts AS (
    SELECT user_id, CAST(DATE_TRUNC('week', MIN(created_time)) AS DATE) AS cohort_week
    FROM v_interactions
    WHERE actor = 'user'
    GROUP BY user_id
),
activity AS (
    SELECT DISTINCT i.user_id, CAST(DATE_TRUNC('week', i.day) AS DATE) AS week
    FROM scoped_interactions($start, $end, $platform, $route, $domain, $assistant) i
    WHERE i.actor = 'user'
),
cohorts AS (
    SELECT f.cohort_week, f.user_id
    FROM firsts f
    WHERE f.cohort_week IN (SELECT week FROM activity)
),
sizes AS (
    SELECT cohort_week, COUNT(*) AS cohort_size FROM cohorts GROUP BY cohort_week
)
SELECT
    c.cohort_week,
    s.cohort_size,
    CAST(DATEDIFF('day', c.cohort_week, a.week) / 7 AS INTEGER) AS week_offset,
    COUNT(DISTINCT a.user_id) AS active_users,
    ROUND(100.0 * COUNT(DISTINCT a.user_id) / s.cohort_size, 1) AS active_pct
FROM cohorts c
JOIN activity a ON a.user_id = c.user_id AND a.week >= c.cohort_week
JOIN sizes s ON s.cohort_week = c.cohort_week
GROUP BY c.cohort_week, s.cohort_size, week_offset
ORDER BY c.cohort_week, week_offset
