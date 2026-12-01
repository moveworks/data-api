-- 02 Content gaps
-- Which questions went to knowledge search and got nothing useful back, and in
-- which domains and topics?
--   unsuccessful: the knowledge plugin was considered but not served (served = false,
--                 the docs' knowledge-gap definition)
--   no_resources: no plugin resources were recorded for the call
--   none_cited:   resources came back but none were cited in the answer
-- Edit knowledge_plugins to match the plugin names in your plugin_calls table.
-- Limit: there is no explicit "no answer" flag; this is a proxy.

WITH knowledge_plugins AS (
    SELECT 'Knowledge Base' AS plugin_name
    UNION ALL
    SELECT 'Enterprise Search'
),
resource_counts AS (
    SELECT
        plugin_call_id,
        COUNT(*) AS returned,
        SUM(CASE WHEN cited THEN 1 ELSE 0 END) AS cited
    FROM v_plugin_resources
    WHERE plugin_call_id IS NOT NULL
    GROUP BY plugin_call_id
),
gaps AS (
    SELECT
        pc.interaction_id,
        CASE
            WHEN pc.outcome = 'unsuccessful' THEN 'unsuccessful'
            WHEN r.plugin_call_id IS NULL THEN 'no_resources'
            WHEN r.cited = 0 THEN 'none_cited'
        END AS gap_reason
    FROM v_plugin_calls pc
    JOIN knowledge_plugins k ON k.plugin_name = pc.plugin_name
    LEFT JOIN resource_counts r ON r.plugin_call_id = pc.id
)
SELECT
    COALESCE(t.detail_domain, '(none)') AS domain,
    COALESCE(t.detail_entity, '(none)') AS topic,
    COUNT(DISTINCT g.interaction_id) AS gap_questions,
    SUM(CASE WHEN g.gap_reason = 'unsuccessful' THEN 1 ELSE 0 END) AS unsuccessful,
    SUM(CASE WHEN g.gap_reason = 'no_resources' THEN 1 ELSE 0 END) AS no_resources,
    SUM(CASE WHEN g.gap_reason = 'none_cited' THEN 1 ELSE 0 END) AS none_cited,
    ANY_VALUE(t.detail_content) AS example_question
FROM gaps g
LEFT JOIN v_interactions t ON t.id = g.interaction_id
WHERE g.gap_reason IS NOT NULL
GROUP BY 1, 2
ORDER BY gap_questions DESC, domain, topic;
