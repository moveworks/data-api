-- Questions per domain that ended in a ticket, a live agent request or Unhelpful feedback,
-- and the deflection rate (sql/04).
SELECT
    COALESCE(domain, '(none)') AS domain,
    COUNT(*) AS questions,
    SUM(ticket) AS ticket,
    SUM(live_agent) AS live_agent,
    SUM(unhelpful) AS unhelpful,
    SUM(deflected) AS deflected,
    ROUND(100.0 * SUM(deflected) / COUNT(*), 1) AS deflection_pct
FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
GROUP BY 1
ORDER BY SUM(ticket) + SUM(live_agent) DESC, questions DESC, domain
