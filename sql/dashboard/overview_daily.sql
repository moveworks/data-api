-- Questions, active users and deflection per day.
WITH turns AS (
    SELECT day, COUNT(*) AS questions, COUNT(DISTINCT user_id) AS active_users,
        ROUND(100.0 * SUM(deflected) / COUNT(*), 1) AS deflection_pct
    FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
    GROUP BY day
),
days AS (
    SELECT CAST(d AS DATE) AS day
    FROM (SELECT MIN(day) AS lo, MAX(day) AS hi FROM turns) b,
        generate_series(b.lo, b.hi, INTERVAL 1 DAY) AS s(d)
)
SELECT d.day, COALESCE(t.questions, 0) AS questions, COALESCE(t.active_users, 0) AS active_users,
    t.deflection_pct
FROM days d
LEFT JOIN turns t ON t.day = d.day
ORDER BY d.day
