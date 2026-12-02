-- 05 Where to invest
-- One ranked list of plugin and domain pairs by how much friction users hit.
--   impact_score = unsuccessful + 0.5 * served_not_used + unhelpful + escalated
-- (plugin statuses as in v_plugin_calls.outcome). served_not_used is weighted at
-- half because those plugins were still served to the user. unhelpful and
-- escalated count distinct user questions that called the plugin and then got
-- Unhelpful feedback (form or reaction), or a ticket or live agent form (the 04
-- form names, plus in-chat ticket forms, linked through
-- v_form_submissions.turn_interaction_id). Escalations are not counted against
-- the plugins that perform them (escalation_plugins), since filing the ticket
-- is their job.
-- Change the weights and names to fit your setup; 00_discover_names.sql lists
-- the names in your data.

WITH params AS (
    SELECT
        'File IT Ticket' AS ticket_form_name,
        'Live Agent chat request' AS live_agent_form_name
),
escalation_plugins AS (
    SELECT 'Create Ticket' AS plugin_name
    UNION ALL
    SELECT 'Start Live Agent Chat'
),
escalated AS (
    SELECT DISTINCT f.turn_interaction_id AS turn_id
    FROM v_form_submissions f
    CROSS JOIN params p
    WHERE f.turn_interaction_id IS NOT NULL
      AND (
            f.label = 'file_ticket'
            OR (
                f.label IN ('handoff', 'mw_form')
                AND UPPER(f.detail_detail) IN (UPPER(p.ticket_form_name), UPPER(p.live_agent_form_name))
            )
      )
),
unhelpful AS (
    SELECT DISTINCT question_interaction_id AS turn_id
    FROM v_feedback
    WHERE rating = 'UNHELPFUL'
),
calls AS (
    SELECT
        COALESCE(pc.plugin_name, '(unnamed)') AS plugin_name,
        COALESCE(t.detail_domain, '(none)') AS domain,
        pc.interaction_id,
        pc.outcome
    FROM v_plugin_calls pc
    LEFT JOIN v_interactions t ON t.id = pc.interaction_id
),
scored AS (
    SELECT
        c.plugin_name,
        c.domain,
        COUNT(*) AS calls,
        SUM(CASE WHEN c.outcome = 'unsuccessful' THEN 1 ELSE 0 END) AS unsuccessful,
        SUM(CASE WHEN c.outcome = 'served_not_used' THEN 1 ELSE 0 END) AS served_not_used,
        COUNT(DISTINCT u.turn_id) AS unhelpful,
        COUNT(DISTINCT CASE WHEN x.plugin_name IS NULL THEN e.turn_id END) AS escalated
    FROM calls c
    LEFT JOIN unhelpful u ON u.turn_id = c.interaction_id
    LEFT JOIN escalated e ON e.turn_id = c.interaction_id
    LEFT JOIN escalation_plugins x ON x.plugin_name = c.plugin_name
    GROUP BY c.plugin_name, c.domain
)
SELECT
    plugin_name,
    domain,
    calls,
    unsuccessful,
    served_not_used,
    unhelpful,
    escalated,
    unsuccessful + 0.5 * served_not_used + unhelpful + escalated AS impact_score
FROM scored
ORDER BY impact_score DESC, calls DESC, plugin_name, domain;
