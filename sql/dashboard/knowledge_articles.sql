-- Knowledge articles returned to users: how often each was returned and cited.
-- Articles are identified by name and URL from plugin_resources.detail. $topic narrows to one topic.
SELECT
    COALESCE(detail_name, detail_external_resource_id, '(unnamed)') AS article,
    detail_url AS url,
    COUNT(*) AS returned,
    SUM(CASE WHEN cited THEN 1 ELSE 0 END) AS cited,
    ROUND(100.0 * SUM(CASE WHEN cited THEN 1 ELSE 0 END) / COUNT(*), 1) AS cited_pct,
    COUNT(DISTINCT interaction_id) AS questions,
    STRING_AGG(DISTINCT COALESCE(topic, '(none)'), ', ') AS topics,
    MAX(day) AS last_returned
FROM scoped_resources($start, $end, $platform, $route, $domain, $assistant)
WHERE is_knowledge_resource(type)
  AND ($topic IS NULL OR COALESCE(topic, '(none)') = $topic)
GROUP BY 1, 2
ORDER BY cited DESC, returned DESC, article
