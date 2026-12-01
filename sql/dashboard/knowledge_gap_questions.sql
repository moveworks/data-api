-- Knowledge questions that found nothing useful, newest first. $topic narrows to one topic.
WITH resource_counts AS (
    SELECT plugin_call_id, SUM(CASE WHEN cited THEN 1 ELSE 0 END) AS cited
    FROM v_plugin_resources
    WHERE plugin_call_id IS NOT NULL
    GROUP BY plugin_call_id
)
SELECT
    pc.created_time,
    COALESCE(pc.domain, '(none)') AS domain,
    COALESCE(pc.topic, '(none)') AS topic,
    pc.question,
    CASE
        WHEN pc.outcome = 'failed' THEN 'failed'
        WHEN r.plugin_call_id IS NULL THEN 'no_resources'
        ELSE 'none_cited'
    END AS gap_reason,
    pc.plugin_name,
    pc.conversation_id
FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant) pc
LEFT JOIN resource_counts r ON r.plugin_call_id = pc.id
WHERE pc.plugin_name IN (SELECT plugin_name FROM knowledge_plugins())
  AND (pc.outcome = 'failed' OR r.plugin_call_id IS NULL OR r.cited = 0)
  AND ($topic IS NULL OR COALESCE(pc.topic, '(none)') = $topic)
ORDER BY pc.created_time DESC
LIMIT 300
