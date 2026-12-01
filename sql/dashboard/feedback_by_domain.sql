-- Helpful and Unhelpful feedback by domain of the question.
SELECT
    COALESCE(domain, '(none)') AS domain,
    SUM(helpful) AS helpful,
    SUM(unhelpful) AS unhelpful,
    ROUND(100.0 * SUM(helpful) / NULLIF(SUM(helpful) + SUM(unhelpful), 0), 1) AS helpful_pct
FROM scoped_turn_outcomes($start, $end, $platform, $route, $domain, $assistant)
GROUP BY 1
HAVING SUM(helpful) + SUM(unhelpful) > 0
ORDER BY unhelpful DESC, helpful DESC, domain
