-- One plugin ($plugin) broken down by domain, topic, platform and assistant.
WITH calls AS (
    SELECT * FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant) WHERE plugin_name = $plugin
),
dims AS (
    SELECT 'domain' AS dimension, COALESCE(domain, '(none)') AS value, outcome FROM calls
    UNION ALL
    SELECT 'topic', COALESCE(topic, '(none)'), outcome FROM calls
    UNION ALL
    SELECT 'platform', COALESCE(platform, '(unknown)'), outcome FROM calls
    UNION ALL
    SELECT 'assistant', assistant, outcome FROM calls WHERE assistant IS NOT NULL
)
SELECT
    dimension,
    value,
    COUNT(*) AS calls,
    ROUND(100.0 * SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_rate,
    SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
    SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed
FROM dims
GROUP BY dimension, value
ORDER BY dimension, calls DESC, value
