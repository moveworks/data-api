-- Success rate per week for one plugin ($plugin), with the outcome counts behind it.
WITH calls AS (
    SELECT CAST(DATE_TRUNC('week', day) AS DATE) AS week, outcome
    FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
    WHERE plugin_name = $plugin
)
SELECT
    week,
    COUNT(*) AS calls,
    SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) AS success,
    SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
    SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed,
    ROUND(100.0 * SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_rate
FROM calls
GROUP BY week
ORDER BY week
