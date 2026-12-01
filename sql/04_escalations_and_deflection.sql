-- 04 Escalations and deflection
-- How often does a question end in a ticket, a live agent request or negative
-- feedback, by week and domain? Deflection follows the docs.moveworks.com
-- recipe ("Data API: How to Calculate Top Metrics", Deflections / Resolutions):
-- a free-text interaction is deflected unless a ticket form, a live agent form
-- or negative feedback form follows it. A form points at the bot message that
-- showed it, so forms are linked to the question through
-- v_form_submissions.turn_interaction_id.
-- Set the form names in params to the names your forms use; run
-- 00_discover_names.sql to list them.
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
        f.turn_interaction_id,
        MAX(CASE
            WHEN f.label IN ('handoff', 'mw_form') AND UPPER(f.detail_detail) = UPPER(p.ticket_form_name)
            THEN 1 ELSE 0
        END) AS ticket,
        MAX(CASE
            WHEN f.label IN ('handoff', 'mw_form') AND UPPER(f.detail_detail) = UPPER(p.live_agent_form_name)
            THEN 1 ELSE 0
        END) AS live_agent,
        MAX(CASE WHEN f.label = 'file_ticket' THEN 1 ELSE 0 END) AS in_chat_ticket
    FROM v_form_submissions f
    CROSS JOIN params p
    WHERE f.turn_interaction_id IS NOT NULL
    GROUP BY f.turn_interaction_id
),
negative AS (
    SELECT DISTINCT question_interaction_id
    FROM v_feedback
    WHERE source = 'form'
      AND rating = 'UNHELPFUL'
),
turns AS (
    SELECT
        CAST(DATE_TRUNC('week', t.created_time) AS DATE) AS week,
        COALESCE(t.detail_domain, '(none)') AS domain,
        COALESCE(s.ticket, 0) AS ticket,
        COALESCE(s.live_agent, 0) AS live_agent,
        CASE WHEN n.question_interaction_id IS NULL THEN 0 ELSE 1 END AS negative,
        COALESCE(s.in_chat_ticket, 0) AS in_chat_ticket
    FROM v_user_turns t
    LEFT JOIN form_signals s ON s.turn_interaction_id = t.id
    LEFT JOIN negative n ON n.question_interaction_id = t.id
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
