-- 04 Escalations and deflection
-- How often does a question end in a ticket, a live agent request or negative
-- feedback, by week and domain? Deflection follows the docs.moveworks.com
-- recipe ("Data API: How to Calculate Top Metrics", Deflections / Resolutions):
-- a free-text interaction is deflected unless a ticket form, a live agent form
-- or negative feedback form points at it through parent_interaction_id.
-- Set the form names in params to the names your forms use.
-- in_chat_ticket_forms counts label = 'file_ticket' submissions. It is not part
-- of the documented recipe; add it to the ticket condition below if your users
-- file tickets through the in-chat form.

WITH params AS (
    SELECT
        'File IT Ticket' AS ticket_form_name,
        'Live Agent chat request' AS live_agent_form_name
),
form_signals AS (
    SELECT
        i.parent_interaction_id,
        MAX(CASE WHEN UPPER(i.detail_detail) = UPPER(p.ticket_form_name) THEN 1 ELSE 0 END) AS ticket,
        MAX(CASE WHEN UPPER(i.detail_detail) = UPPER(p.live_agent_form_name) THEN 1 ELSE 0 END) AS live_agent
    FROM v_interactions i
    CROSS JOIN params p
    WHERE i.type = 'INTERACTION_TYPE_UIFORM_SUBMISSION'
      AND i.label IN ('handoff', 'mw_form')
    GROUP BY i.parent_interaction_id
),
negative AS (
    SELECT DISTINCT question_interaction_id
    FROM v_feedback
    WHERE source = 'form'
      AND rating = 'UNHELPFUL'
),
in_chat_tickets AS (
    SELECT DISTINCT parent_interaction_id
    FROM v_interactions
    WHERE type = 'INTERACTION_TYPE_UIFORM_SUBMISSION'
      AND label = 'file_ticket'
),
turns AS (
    SELECT
        CAST(DATE_TRUNC('week', t.created_time) AS DATE) AS week,
        COALESCE(t.detail_domain, '(none)') AS domain,
        COALESCE(s.ticket, 0) AS ticket,
        COALESCE(s.live_agent, 0) AS live_agent,
        CASE WHEN n.question_interaction_id IS NULL THEN 0 ELSE 1 END AS negative,
        CASE WHEN c.parent_interaction_id IS NULL THEN 0 ELSE 1 END AS in_chat_ticket
    FROM v_user_turns t
    LEFT JOIN form_signals s ON s.parent_interaction_id = t.id
    LEFT JOIN negative n ON n.question_interaction_id = t.id
    LEFT JOIN in_chat_tickets c ON c.parent_interaction_id = t.id
)
SELECT
    week,
    domain,
    COUNT(*) AS free_text_interactions,
    SUM(ticket) AS ticket_forms,
    SUM(live_agent) AS live_agent_forms,
    SUM(negative) AS negative_feedback,
    SUM(in_chat_ticket) AS in_chat_ticket_forms,
    SUM(CASE WHEN ticket = 0 AND live_agent = 0 AND negative = 0 THEN 1 ELSE 0 END) AS deflected,
    ROUND(
        100.0 * SUM(CASE WHEN ticket = 0 AND live_agent = 0 AND negative = 0 THEN 1 ELSE 0 END)
        / COUNT(*),
        1
    ) AS deflection_pct
FROM turns
GROUP BY week, domain
ORDER BY week DESC, free_text_interactions DESC, domain;
