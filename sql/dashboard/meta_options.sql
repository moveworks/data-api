-- Values offered in the filter menus, most frequent first. No filters.
SELECT 'platform' AS filter, platform AS value, COUNT(*) AS n
FROM v_interactions
WHERE platform IS NOT NULL
GROUP BY platform
UNION ALL
SELECT 'route', route, COUNT(*)
FROM v_conversations
WHERE route IS NOT NULL
GROUP BY route
UNION ALL
SELECT 'domain', detail_domain, COUNT(*)
FROM v_interactions
WHERE detail_domain IS NOT NULL
GROUP BY detail_domain
UNION ALL
SELECT 'assistant', detail_agent_name, COUNT(*)
FROM v_interactions
WHERE detail_agent_name IS NOT NULL
GROUP BY detail_agent_name
ORDER BY filter, n DESC, value
