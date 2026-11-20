-- 01 Plugin failures and incomplete calls
-- Which plugins fail or don't finish most, by week? Outcomes (v_plugin_calls.outcome):
--   failed:     served = false. The plugin errored, found nothing, or a search cited
--               nothing ("failed / no result")
--   incomplete: served = true, used = false. The call started but never finished: the
--               user didn't confirm or fill in a detail, didn't grant account access,
--               or no result was recorded
-- Limit: the API does not expose an error reason or code for a plugin call.

WITH weekly AS (
    SELECT
        CAST(DATE_TRUNC('week', created_time) AS DATE) AS week,
        COALESCE(plugin_name, '(unnamed)') AS plugin_name,
        COUNT(*) AS calls,
        SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END) AS failed,
        SUM(CASE WHEN outcome = 'incomplete' THEN 1 ELSE 0 END) AS incomplete
    FROM v_plugin_calls
    GROUP BY 1, 2
)
SELECT
    week,
    plugin_name,
    calls,
    failed,
    incomplete,
    ROUND(100.0 * failed / calls, 1) AS failed_pct,
    ROUND(100.0 * incomplete / calls, 1) AS incomplete_pct
FROM weekly
ORDER BY week DESC, failed + incomplete DESC, plugin_name;
