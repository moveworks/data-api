-- Tickets, live agent requests and deflection per day.
WITH daily AS (
    SELECT
        day,
        COUNT(*) AS questions,
        SUM(ticket) AS ticket,
        SUM(live_agent) AS live_agent,
        SUM(deflected) AS deflected
    FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
    GROUP BY day
),
days AS (
    SELECT CAST(d AS DATE) AS day
    FROM (SELECT MIN(day) AS lo, MAX(day) AS hi FROM daily) b,
        generate_series(b.lo, b.hi, INTERVAL 1 DAY) AS s(d)
)
SELECT
    d.day,
    COALESCE(x.questions, 0) AS questions,
    COALESCE(x.ticket, 0) AS ticket,
    COALESCE(x.live_agent, 0) AS live_agent,
    COALESCE(x.deflected, 0) AS deflected,
    ROUND(100.0 * x.deflected / NULLIF(x.questions, 0), 1) AS deflection_pct
FROM days d
LEFT JOIN daily x ON x.day = d.day
ORDER BY d.day
