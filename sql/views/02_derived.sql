-- Derived views shared by both databases. Applied after 01_tables.sql.

-- A user turn is a typed question or request. Plugin calls point at it through
-- plugin_calls.interaction_id, and bot replies and follow-ups point at it
-- through parent_interaction_id.
CREATE OR REPLACE VIEW v_user_turns AS
SELECT *
FROM v_interactions
WHERE actor = 'user'
  AND type = 'INTERACTION_TYPE_FREE_TEXT';

-- One row per feedback signal, from either source:
--   form:     feedback form submission (label = 'feedback')
--   reaction: Helpful / Unhelpful click, recorded as a link click
-- rating is HELPFUL or UNHELPFUL. The form value is read from detail.detail
-- and, if absent, detail.resource_id; comparisons ignore case.
-- question_interaction_id is the user turn the feedback is about: the parent,
-- or the parent's parent when the parent is a bot message.
CREATE OR REPLACE VIEW v_feedback AS
SELECT
    f.id,
    f.conversation_id,
    f.user_id,
    f.platform,
    f.created_time,
    CASE WHEN f.label = 'feedback' THEN 'form' ELSE 'reaction' END AS source,
    CASE
        WHEN UPPER(f.detail_detail) IN ('HELPFUL', 'UNHELPFUL') THEN UPPER(f.detail_detail)
        WHEN UPPER(f.detail_resource_id) IN ('HELPFUL', 'UNHELPFUL') THEN UPPER(f.detail_resource_id)
    END AS rating,
    CASE WHEN f.label = 'feedback' THEN f.detail_content END AS comment,
    f.parent_interaction_id,
    CASE
        WHEN p.actor = 'bot' THEN p.parent_interaction_id
        ELSE f.parent_interaction_id
    END AS question_interaction_id
FROM v_interactions f
LEFT JOIN v_interactions p ON p.id = f.parent_interaction_id
WHERE f.label = 'feedback'
   OR (
        f.type IN ('INTERACTION_TYPE_LINK_CLICK', 'INTERACTION_TYPE_INTERNAL_LINK')
        AND UPPER(f.detail_resource_id) IN ('HELPFUL', 'UNHELPFUL')
   );

-- One row per UI form submission (ticket, live agent, feedback and other forms).
-- A form's parent_interaction_id is the bot message that showed the form, and
-- that message can follow a button click or another bot message rather than the
-- question. turn_interaction_id is the nearest free-text user turn up the parent
-- chain, within four hops. Link forms to turns through turn_interaction_id,
-- never through parent_interaction_id.
CREATE OR REPLACE VIEW v_form_submissions AS
SELECT
    f.id,
    f.conversation_id,
    f.user_id,
    f.platform,
    f.created_time,
    f.label,
    f.detail_detail,
    f.detail_content,
    f.detail_resource_id,
    f.parent_interaction_id,
    CASE
        WHEN p1.actor = 'user' AND p1.type = 'INTERACTION_TYPE_FREE_TEXT' THEN p1.id
        WHEN p2.actor = 'user' AND p2.type = 'INTERACTION_TYPE_FREE_TEXT' THEN p2.id
        WHEN p3.actor = 'user' AND p3.type = 'INTERACTION_TYPE_FREE_TEXT' THEN p3.id
        WHEN p4.actor = 'user' AND p4.type = 'INTERACTION_TYPE_FREE_TEXT' THEN p4.id
    END AS turn_interaction_id
FROM v_interactions f
LEFT JOIN v_interactions p1 ON p1.id = f.parent_interaction_id
LEFT JOIN v_interactions p2 ON p2.id = p1.parent_interaction_id
LEFT JOIN v_interactions p3 ON p3.id = p2.parent_interaction_id
LEFT JOIN v_interactions p4 ON p4.id = p3.parent_interaction_id
WHERE f.type = 'INTERACTION_TYPE_UIFORM_SUBMISSION';

-- One row per conversation with the surface it happened on. Conversations carry no
-- platform, so this takes the surface and assistant name of the conversation's first
-- interaction. surface_count above 1 means the conversation moved between surfaces.
CREATE OR REPLACE VIEW v_conversation_surface AS
WITH ranked AS (
    SELECT
        conversation_id,
        surface,
        platform,
        detail_platform_name,
        created_time,
        ROW_NUMBER() OVER (PARTITION BY conversation_id ORDER BY created_time, id) AS n
    FROM v_interactions
    WHERE conversation_id IS NOT NULL
),
counts AS (
    SELECT conversation_id, COUNT(DISTINCT surface) AS surface_count, COUNT(*) AS interactions
    FROM v_interactions
    WHERE conversation_id IS NOT NULL
    GROUP BY conversation_id
)
SELECT
    r.conversation_id,
    r.surface,
    r.platform,
    r.detail_platform_name AS assistant_name,
    c.surface_count,
    c.interactions,
    r.created_time AS first_interaction_time
FROM ranked r
JOIN counts c ON c.conversation_id = r.conversation_id
WHERE r.n = 1;
