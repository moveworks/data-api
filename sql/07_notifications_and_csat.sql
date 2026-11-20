-- 07 Notifications and CSAT
-- section = notification_type: notifications sent and engaged, by type. A
--   notification is engaged when the user interacted in its conversation.
-- section = csat_rating: final rating per CSAT survey (the latest button
--   click), with sent = CSAT surveys sent and engaged = surveys with that rating.
-- Limit: the rating is the button text, not a number.

WITH notifications AS (
    SELECT id, COALESCE(type, '(none)') AS type
    FROM v_conversations
    WHERE route = 'Notification'
),
engaged AS (
    SELECT DISTINCT conversation_id
    FROM v_interactions
    WHERE actor = 'user'
),
csat_final AS (
    SELECT
        i.conversation_id,
        i.detail_content AS rating
    FROM v_interactions i
    JOIN v_conversations c ON c.id = i.conversation_id
    WHERE c.type = 'CONVERSATION_TYPE_CSAT_NOTIFICATION'
      AND i.type = 'INTERACTION_TYPE_BUTTON_CLICK'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY i.conversation_id ORDER BY i.created_time DESC) = 1
),
csat_sent AS (
    SELECT COUNT(*) AS sent
    FROM notifications
    WHERE type = 'CONVERSATION_TYPE_CSAT_NOTIFICATION'
)
SELECT
    'notification_type' AS section,
    n.type AS item,
    COUNT(*) AS sent,
    COUNT(e.conversation_id) AS engaged,
    ROUND(100.0 * COUNT(e.conversation_id) / COUNT(*), 1) AS engaged_pct
FROM notifications n
LEFT JOIN engaged e ON e.conversation_id = n.id
GROUP BY n.type
UNION ALL
SELECT
    'csat_rating' AS section,
    COALESCE(f.rating, '(blank)') AS item,
    MAX(s.sent) AS sent,
    COUNT(*) AS engaged,
    ROUND(100.0 * COUNT(*) / NULLIF(MAX(s.sent), 0), 1) AS engaged_pct
FROM csat_final f
CROSS JOIN csat_sent s
GROUP BY COALESCE(f.rating, '(blank)')
ORDER BY section DESC, sent DESC, engaged DESC, item;
