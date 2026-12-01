-- Shared building blocks for the dashboard queries (DuckDB). The dashboard runs this
-- file once when it starts. Every scoped_* macro takes the global filters in the same
-- order: start date, end date, platform, route, domain, assistant. NULL means all.
-- Filters scope by the interaction a row belongs to: a plugin call or resource follows
-- the user turn that triggered it.

-- Set these to the form and plugin names your Moveworks instance uses; sql/00_discover_names.sql
-- lists them (see also sql/02, sql/04, sql/05).
-- In-chat ticket forms (label file_ticket) count as tickets here, as in sql/05, so deflection
-- can be a little lower than sql/04, which follows the documented recipe.
CREATE OR REPLACE TEMP MACRO escalation_kind(form_label, form_name) AS
    CASE
        WHEN form_label = 'file_ticket' THEN 'ticket'
        WHEN form_label IN ('handoff', 'mw_form') AND UPPER(form_name) = UPPER('File IT Ticket') THEN 'ticket'
        WHEN form_label IN ('handoff', 'mw_form') AND UPPER(form_name) = UPPER('Live Agent chat request')
            THEN 'live_agent'
    END;

-- Knowledge plugins: the names listed here, plus any plugin whose calls returned knowledge
-- resources in your data, so custom search plugins count without editing this file.
CREATE OR REPLACE TEMP MACRO knowledge_plugins() AS TABLE
SELECT 'Knowledge Base' AS plugin_name
UNION
SELECT 'Enterprise Search'
UNION
SELECT DISTINCT pc.plugin_name
FROM v_plugin_resources r
JOIN v_plugin_calls pc ON pc.id = r.plugin_call_id
WHERE r.type IN ('RESOURCE_TYPE_KNOWLEDGE', 'RESOURCE_TYPE_INTERNAL_KNOWLEDGE')
  AND pc.plugin_name IS NOT NULL;

-- Plugins whose job is to escalate: the names listed here, plus any plugin whose calls
-- returned a handoff resource. Their escalations are not counted against them.
CREATE OR REPLACE TEMP MACRO escalation_plugins() AS TABLE
SELECT 'Create Ticket' AS plugin_name
UNION
SELECT 'Start Live Agent Chat'
UNION
SELECT DISTINCT pc.plugin_name
FROM v_plugin_resources r
JOIN v_plugin_calls pc ON pc.id = r.plugin_call_id
WHERE r.type = 'RESOURCE_TYPE_HANDOFF'
  AND pc.plugin_name IS NOT NULL;

CREATE OR REPLACE TEMP MACRO is_knowledge_resource(resource_type) AS
    resource_type IN ('RESOURCE_TYPE_KNOWLEDGE', 'RESOURCE_TYPE_INTERNAL_KNOWLEDGE');

-- Every interaction in scope, with its conversation route and type, a domain (its own,
-- else its parent's, else the conversation's primary domain) and an assistant name.
CREATE OR REPLACE TEMP MACRO scoped_interactions(p_start, p_end, p_platform, p_route, p_domain, p_assistant) AS TABLE
SELECT
    i.*,
    c.route,
    c.type AS conversation_type,
    COALESCE(i.detail_domain, p.detail_domain, c.primary_domain) AS domain,
    COALESCE(i.detail_agent_name, p.detail_agent_name) AS assistant,
    CAST(i.created_time AS DATE) AS day
FROM v_interactions i
LEFT JOIN v_conversations c ON c.id = i.conversation_id
LEFT JOIN v_interactions p ON p.id = i.parent_interaction_id
WHERE (p_start IS NULL OR CAST(i.created_time AS DATE) >= CAST(p_start AS DATE))
  AND (p_end IS NULL OR CAST(i.created_time AS DATE) <= CAST(p_end AS DATE))
  AND (p_platform IS NULL OR i.platform = p_platform)
  AND (p_route IS NULL OR c.route = p_route)
  AND (p_domain IS NULL OR COALESCE(i.detail_domain, p.detail_domain, c.primary_domain) = p_domain)
  AND (p_assistant IS NULL OR COALESCE(i.detail_agent_name, p.detail_agent_name) = p_assistant);

-- User turns (typed questions) in scope.
CREATE OR REPLACE TEMP MACRO scoped_turns(p_start, p_end, p_platform, p_route, p_domain, p_assistant) AS TABLE
SELECT *
FROM scoped_interactions(p_start, p_end, p_platform, p_route, p_domain, p_assistant)
WHERE actor = 'user'
  AND type = 'INTERACTION_TYPE_FREE_TEXT';

-- One row per user turn with what happened after it: ticket or live agent form, feedback,
-- and whether it was deflected (no ticket, live agent or negative feedback form). Forms point
-- at the bot message that showed them, so they reach the turn through
-- v_form_submissions.turn_interaction_id.
CREATE OR REPLACE TEMP MACRO scoped_turn_outcomes(p_start, p_end, p_platform, p_route, p_domain, p_assistant) AS TABLE
WITH forms AS (
    SELECT
        turn_interaction_id AS turn_id,
        MAX(CASE WHEN escalation_kind(label, detail_detail) = 'ticket' THEN 1 ELSE 0 END) AS ticket,
        MAX(CASE WHEN escalation_kind(label, detail_detail) = 'live_agent' THEN 1 ELSE 0 END) AS live_agent
    FROM v_form_submissions
    WHERE turn_interaction_id IS NOT NULL
    GROUP BY turn_interaction_id
),
ratings AS (
    SELECT
        question_interaction_id AS turn_id,
        MAX(CASE WHEN rating = 'HELPFUL' THEN 1 ELSE 0 END) AS helpful,
        MAX(CASE WHEN rating = 'UNHELPFUL' THEN 1 ELSE 0 END) AS unhelpful,
        MAX(CASE WHEN rating = 'UNHELPFUL' AND source = 'form' THEN 1 ELSE 0 END) AS negative_form
    FROM v_feedback
    GROUP BY question_interaction_id
)
SELECT
    t.id,
    t.conversation_id,
    t.user_id,
    t.created_time,
    t.day,
    t.domain,
    t.detail_entity AS topic,
    t.platform,
    t.surface,
    t.detail_platform_name AS assistant_name,
    t.route,
    t.assistant,
    t.detail_content AS question,
    COALESCE(f.ticket, 0) AS ticket,
    COALESCE(f.live_agent, 0) AS live_agent,
    COALESCE(r.helpful, 0) AS helpful,
    COALESCE(r.unhelpful, 0) AS unhelpful,
    CASE
        WHEN COALESCE(f.ticket, 0) = 0 AND COALESCE(f.live_agent, 0) = 0 AND COALESCE(r.negative_form, 0) = 0
            THEN 1
        ELSE 0
    END AS deflected
FROM scoped_turns(p_start, p_end, p_platform, p_route, p_domain, p_assistant) t
LEFT JOIN forms f ON f.turn_id = t.id
LEFT JOIN ratings r ON r.turn_id = t.id;

-- Plugin calls whose triggering interaction is in scope, with that interaction's context.
CREATE OR REPLACE TEMP MACRO scoped_plugin_calls(p_start, p_end, p_platform, p_route, p_domain, p_assistant) AS TABLE
SELECT
    pc.id,
    pc.conversation_id,
    pc.interaction_id,
    pc.user_id,
    COALESCE(pc.plugin_name, '(unnamed)') AS plugin_name,
    pc.served,
    pc.used,
    pc.outcome,
    pc.created_time,
    t.day,
    t.domain,
    t.detail_entity AS topic,
    t.platform,
    t.surface,
    t.detail_platform_name AS assistant_name,
    t.route,
    t.assistant,
    t.detail_content AS question
FROM v_plugin_calls pc
JOIN scoped_interactions(p_start, p_end, p_platform, p_route, p_domain, p_assistant) t ON t.id = pc.interaction_id;

-- Plugin resources whose plugin call is in scope.
CREATE OR REPLACE TEMP MACRO scoped_resources(p_start, p_end, p_platform, p_route, p_domain, p_assistant) AS TABLE
SELECT
    r.id,
    r.plugin_call_id,
    r.interaction_id,
    r.conversation_id,
    r.cited,
    r.type,
    r.detail_name,
    r.detail_url,
    r.detail_external_resource_id,
    pc.plugin_name,
    pc.day,
    pc.domain,
    pc.topic,
    pc.question
FROM v_plugin_resources r
JOIN scoped_plugin_calls(p_start, p_end, p_platform, p_route, p_domain, p_assistant) pc ON pc.id = r.plugin_call_id;
