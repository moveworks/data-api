-- Derived views shared by both dialects. Applied after sql/<dialect>/views.sql.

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
