-- Knowledge searches by domain and topic, and how many found nothing useful (sql/02):
--   failed:       the knowledge plugin call failed or found nothing (served = false)
--   no_resources: no resources were recorded for the call
--   none_cited:   resources came back but none were cited
WITH resource_counts AS (
    SELECT plugin_call_id, COUNT(*) AS returned, SUM(CASE WHEN cited THEN 1 ELSE 0 END) AS cited
    FROM v_plugin_resources
    WHERE plugin_call_id IS NOT NULL
    GROUP BY plugin_call_id
),
searches AS (
    SELECT
        pc.interaction_id,
        COALESCE(pc.domain, '(none)') AS domain,
        COALESCE(pc.topic, '(none)') AS topic,
        pc.question,
        pc.outcome,
        CASE
            WHEN pc.outcome = 'failed' THEN 'failed'
            WHEN r.plugin_call_id IS NULL THEN 'no_resources'
            WHEN r.cited = 0 THEN 'none_cited'
        END AS gap_reason
    FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant) pc
    LEFT JOIN resource_counts r ON r.plugin_call_id = pc.id
    WHERE pc.plugin_name IN (SELECT plugin_name FROM knowledge_plugins())
)
SELECT
    domain,
    topic,
    COUNT(DISTINCT interaction_id) AS questions,
    COUNT(DISTINCT CASE WHEN gap_reason IS NOT NULL THEN interaction_id END) AS gap_questions,
    ROUND(100.0 * COUNT(DISTINCT CASE WHEN gap_reason IS NOT NULL THEN interaction_id END)
        / COUNT(DISTINCT interaction_id), 1) AS gap_pct,
    SUM(CASE WHEN gap_reason = 'failed' THEN 1 ELSE 0 END) AS failed,
    COUNT(DISTINCT CASE WHEN outcome = 'success' THEN interaction_id END) AS answered,
    SUM(CASE WHEN gap_reason = 'no_resources' THEN 1 ELSE 0 END) AS no_resources,
    SUM(CASE WHEN gap_reason = 'none_cited' THEN 1 ELSE 0 END) AS none_cited,
    ANY_VALUE(CASE WHEN gap_reason IS NOT NULL THEN question END) AS example_question
FROM searches
GROUP BY domain, topic
ORDER BY gap_questions DESC, questions DESC, domain, topic
