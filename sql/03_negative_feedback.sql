-- 03 Negative feedback triage
-- What did users mark unhelpful, what did they ask, and what did the assistant
-- say? One row per Unhelpful signal, newest first.
--   source = form:     feedback form submission; comment holds any free text
--   source = reaction: Unhelpful click, recorded as a link click
-- Limit: a reaction carries no comment.

WITH latest_reply AS (
    SELECT
        parent_interaction_id,
        detail_content AS bot_reply
    FROM v_interactions
    WHERE actor = 'bot'
      AND parent_interaction_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY parent_interaction_id ORDER BY created_time DESC
    ) = 1
)
SELECT
    f.created_time AS feedback_time,
    f.source,
    f.platform,
    f.user_id,
    f.conversation_id,
    q.detail_domain AS domain,
    q.detail_content AS question,
    r.bot_reply,
    f.comment
FROM v_feedback f
LEFT JOIN v_interactions q ON q.id = f.question_interaction_id
LEFT JOIN latest_reply r ON r.parent_interaction_id = f.question_interaction_id
WHERE f.rating = 'UNHELPFUL'
ORDER BY f.created_time DESC;
