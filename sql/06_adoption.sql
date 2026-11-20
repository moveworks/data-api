-- 06 Adoption
-- Active, new and returning users and conversations by week, platform and
-- route. A user is new in the week of their first_interaction_time.
-- Limit: users carry no department or location. Join your HR data on
-- users.email_addr or users.external_ids.

WITH activity AS (
    SELECT
        CAST(DATE_TRUNC('week', i.created_time) AS DATE) AS week,
        COALESCE(i.platform, '(unknown)') AS platform,
        COALESCE(c.route, '(unknown)') AS route,
        i.user_id,
        i.conversation_id
    FROM v_interactions i
    LEFT JOIN v_conversations c ON c.id = i.conversation_id
    WHERE i.actor = 'user'
)
SELECT
    a.week,
    a.platform,
    a.route,
    COUNT(DISTINCT a.user_id) AS active_users,
    COUNT(DISTINCT CASE
        WHEN CAST(DATE_TRUNC('week', u.first_interaction_time) AS DATE) = a.week THEN a.user_id
    END) AS new_users,
    COUNT(DISTINCT a.user_id) - COUNT(DISTINCT CASE
        WHEN CAST(DATE_TRUNC('week', u.first_interaction_time) AS DATE) = a.week THEN a.user_id
    END) AS returning_users,
    COUNT(DISTINCT a.conversation_id) AS conversations,
    COUNT(*) AS user_interactions
FROM activity a
LEFT JOIN v_users u ON u.id = a.user_id
GROUP BY a.week, a.platform, a.route
ORDER BY a.week DESC, active_users DESC, a.platform, a.route;
