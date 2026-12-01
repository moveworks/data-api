-- 09 Surfaces and channels
-- Where people use the assistant and how it does there.
--   section = surface:  user turns, conversations, users, plugin calls and their success
--                       rate (success / incomplete / failed, see v_plugin_calls), by surface (v_interactions.surface: Slack, Microsoft Teams,
--                       web, Conversations API, or the raw platform value)
--   section = api_bot:  Conversations API traffic by the assistant (bot) that served it,
--                       interactions.detail.platform_name
--   section = channel:  channel interception conversations by channel name
-- Limits: conversations carry no platform, so the surface comes from their interactions
-- (v_conversation_surface). Only channel interception conversations carry a channel name,
-- and the API does not say whether an intercepted question was resolved.

WITH turns AS (
    SELECT id, conversation_id, user_id, surface, platform, detail_platform_name
    FROM v_user_turns
),
calls AS (
    SELECT t.surface, t.platform, t.detail_platform_name, pc.outcome
    FROM v_plugin_calls pc
    JOIN v_interactions t ON t.id = pc.interaction_id
),
channels AS (
    SELECT id, COALESCE(detail_channel_name, detail_channel_id, '(unnamed)') AS channel
    FROM v_conversations
    WHERE type = 'CONVERSATION_TYPE_CHANNEL_INTERCEPTION'
),
surface_turns AS (
    SELECT COALESCE(surface, '(unknown)') AS item, COUNT(*) AS user_turns,
        COUNT(DISTINCT conversation_id) AS conversations, COUNT(DISTINCT user_id) AS users
    FROM turns
    GROUP BY 1
),
surface_calls AS (
    SELECT COALESCE(surface, '(unknown)') AS item, COUNT(*) AS plugin_calls,
        SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) AS success,
        SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
        SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed
    FROM calls
    GROUP BY 1
),
bot_turns AS (
    SELECT COALESCE(detail_platform_name, '(unnamed)') AS item, COUNT(*) AS user_turns,
        COUNT(DISTINCT conversation_id) AS conversations, COUNT(DISTINCT user_id) AS users
    FROM turns
    WHERE platform = 'conversationsrestapi'
    GROUP BY 1
),
bot_calls AS (
    SELECT COALESCE(detail_platform_name, '(unnamed)') AS item, COUNT(*) AS plugin_calls,
        SUM(CASE WHEN outcome = 'success' THEN 1 ELSE 0 END) AS success,
        SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
        SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed
    FROM calls
    WHERE platform = 'conversationsrestapi'
    GROUP BY 1
),
channel_turns AS (
    SELECT ch.channel AS item, COUNT(*) AS user_turns,
        COUNT(DISTINCT t.conversation_id) AS conversations, COUNT(DISTINCT t.user_id) AS users
    FROM turns t
    JOIN channels ch ON ch.id = t.conversation_id
    GROUP BY 1
),
channel_calls AS (
    SELECT ch.channel AS item, COUNT(*) AS plugin_calls,
        SUM(CASE WHEN pc.outcome = 'success' THEN 1 ELSE 0 END) AS success,
        SUM(CASE WHEN pc.outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete,
        SUM(CASE WHEN pc.outcome = 'failed' THEN 1 ELSE 0 END) AS failed
    FROM v_plugin_calls pc
    JOIN channels ch ON ch.id = pc.conversation_id
    GROUP BY 1
)
SELECT 'surface' AS section, t.item, t.user_turns, t.conversations, t.users,
    COALESCE(c.plugin_calls, 0) AS plugin_calls,
    ROUND(100.0 * c.success / NULLIF(c.plugin_calls, 0), 1) AS success_rate,
    COALESCE(c.incomplete, 0) AS incomplete, COALESCE(c.failed, 0) AS failed
FROM surface_turns t
LEFT JOIN surface_calls c ON c.item = t.item
UNION ALL
SELECT 'api_bot', t.item, t.user_turns, t.conversations, t.users,
    COALESCE(c.plugin_calls, 0),
    ROUND(100.0 * c.success / NULLIF(c.plugin_calls, 0), 1),
    COALESCE(c.incomplete, 0), COALESCE(c.failed, 0)
FROM bot_turns t
LEFT JOIN bot_calls c ON c.item = t.item
UNION ALL
SELECT 'channel', t.item, t.user_turns, t.conversations, t.users,
    COALESCE(c.plugin_calls, 0),
    ROUND(100.0 * c.success / NULLIF(c.plugin_calls, 0), 1),
    COALESCE(c.incomplete, 0), COALESCE(c.failed, 0)
FROM channel_turns t
LEFT JOIN channel_calls c ON c.item = t.item
ORDER BY section DESC, user_turns DESC, item
