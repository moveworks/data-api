-- 01 Plugin outcomes
-- How often is each plugin served, used or unsuccessful, by week? Plugin statuses
-- as in AI Assistant Insights (v_plugin_calls.outcome):
--   served:       served = true. The plugin powered the response shown to the user
--   used:         used = true. Offered and used in the interaction; a subset of served
--   unsuccessful: served = false. Considered but not served
-- Weeks start on Monday, UTC.
-- Limit: the API does not expose a reason a plugin was not served.

WITH weekly AS (
    SELECT
        CAST(DATE_TRUNC('week', created_time) AS DATE) AS week,
        COALESCE(plugin_name, '(unnamed)') AS plugin_name,
        COUNT(*) AS calls,
        SUM(CASE WHEN outcome <> 'unsuccessful' THEN 1 ELSE 0 END) AS served,
        SUM(CASE WHEN outcome = 'used' THEN 1 ELSE 0 END) AS used,
        SUM(CASE WHEN outcome = 'unsuccessful' THEN 1 ELSE 0 END) AS unsuccessful
    FROM v_plugin_calls
    GROUP BY 1, 2
)
SELECT
    week,
    plugin_name,
    calls,
    served,
    used,
    unsuccessful,
    ROUND(100.0 * served / calls, 1) AS served_pct,
    ROUND(100.0 * used / calls, 1) AS used_pct,
    ROUND(100.0 * unsuccessful / calls, 1) AS unsuccessful_pct
FROM weekly
ORDER BY week DESC, unsuccessful DESC, plugin_name;
