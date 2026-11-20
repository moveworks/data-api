-- 05 Where to invest
-- One ranked list of plugin and domain pairs by how much friction users hit.
--   impact_score = failed + 0.5 * incomplete + unhelpful + escalated
-- incomplete is weighted at half because many of those calls stopped on the
-- user (a confirmation or detail not given) rather than failing. unhelpful and escalated count distinct user
-- questions that called the plugin and then got Unhelpful feedback (form or
-- reaction), or a ticket or live agent form (the 04 form names, plus in-chat
-- ticket forms). Escalations are not counted against the plugins that perform
-- them (escalation_plugins), since filing the ticket is their job.
-- Change the weights and names to fit your setup.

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
    SELECT DISTINCT i.parent_interaction_id AS turn_id
    FROM v_interactions i
    CROSS JOIN params p
    WHERE i.type = 'INTERACTION_TYPE_UIFORM_SUBMISSION'
      AND (
            i.label = 'file_ticket'
            OR (
                i.label IN ('handoff', 'mw_form')
                AND UPPER(i.detail_detail) IN (UPPER(p.ticket_form_name), UPPER(p.live_agent_form_name))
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
        SUM(CASE WHEN c.outcome = 'failed' THEN 1 ELSE 0 END) AS failed,
        SUM(CASE WHEN c.outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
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
    failed,
    incomplete,
    unhelpful,
    escalated,
    failed + 0.5 * incomplete + unhelpful + escalated AS impact_score
FROM scored
ORDER BY impact_score DESC, calls DESC, plugin_name, domain;
