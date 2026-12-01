-- Headline numbers for the selected period and the period of equal length before it.
-- $prev_start and $prev_end are supplied by the dashboard when a date range is set.
WITH bounds AS (
    SELECT CAST($start AS DATE) AS cur_start, CAST($prev_start AS DATE) AS prev_start,
        CAST($prev_end AS DATE) AS prev_end
),
labelled AS (
    SELECT
        CASE
            WHEN b.cur_start IS NULL OR x.day >= b.cur_start THEN 'current'
            WHEN x.day BETWEEN b.prev_start AND b.prev_end THEN 'prior'
        END AS period,
        x.*
    FROM scoped_interactions(COALESCE($prev_start, $start), $end, $platform, $route, $domain, $assistant) x
    CROSS JOIN bounds b
),
users AS (
    SELECT period, COUNT(DISTINCT user_id) AS active_users, COUNT(DISTINCT conversation_id) AS conversations
    FROM labelled
    WHERE actor = 'user'
      AND period IS NOT NULL
    GROUP BY period
),
turns AS (
    SELECT
        CASE
            WHEN b.cur_start IS NULL OR t.day >= b.cur_start THEN 'current'
            WHEN t.day BETWEEN b.prev_start AND b.prev_end THEN 'prior'
        END AS period,
        t.*
    FROM scoped_turn_outcomes(COALESCE($prev_start, $start), $end, $platform, $route, $domain, $assistant) t
    CROSS JOIN bounds b
),
turn_stats AS (
    SELECT
        period,
        COUNT(*) AS questions,
        ROUND(100.0 * SUM(deflected) / NULLIF(COUNT(*), 0), 1) AS deflection_pct,
        SUM(ticket) + SUM(live_agent) AS escalations,
        ROUND(100.0 * SUM(helpful) / NULLIF(SUM(helpful) + SUM(unhelpful), 0), 1) AS helpful_pct
    FROM turns
    WHERE period IS NOT NULL
    GROUP BY period
),
calls AS (
    SELECT
        CASE
            WHEN b.cur_start IS NULL OR pc.day >= b.cur_start THEN 'current'
            WHEN pc.day BETWEEN b.prev_start AND b.prev_end THEN 'prior'
        END AS period,
        pc.outcome
    FROM scoped_plugin_calls(COALESCE($prev_start, $start), $end, $platform, $route, $domain, $assistant) pc
    CROSS JOIN bounds b
),
call_stats AS (
    SELECT
        period,
        COUNT(*) AS plugin_calls,
        ROUND(100.0 * SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1)
            AS plugin_success_rate
    FROM calls
    WHERE period IS NOT NULL
    GROUP BY period
),
periods AS (
    SELECT 'current' AS period
    UNION ALL
    SELECT 'prior' WHERE $prev_start IS NOT NULL
)
SELECT
    p.period,
    COALESCE(u.active_users, 0) AS active_users,
    COALESCE(u.conversations, 0) AS conversations,
    COALESCE(t.questions, 0) AS questions,
    t.deflection_pct,
    COALESCE(t.escalations, 0) AS escalations,
    t.helpful_pct,
    COALESCE(c.plugin_calls, 0) AS plugin_calls,
    c.plugin_success_rate
FROM periods p
LEFT JOIN users u ON u.period = p.period
LEFT JOIN turn_stats t ON t.period = p.period
LEFT JOIN call_stats c ON c.period = p.period
ORDER BY p.period
