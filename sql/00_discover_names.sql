-- 00 Discover names
-- Run this first. Queries 02, 04 and 05 match plugins and forms by name, and
-- names differ between Moveworks instances. This lists the names in your data
-- with counts:
--   kind = plugin: plugin_name values, with calls
--   kind = form:   detail.detail values of form submissions, by label, with
--                  submissions. file_ticket rows carry a ticket number, so
--                  they are counted as one row.
-- Set the names near the top of each query:
--   02_content_gaps.sql:                knowledge_plugins
--   04_escalations_and_deflection.sql:  params (ticket_form_name, live_agent_form_name)
--   05_where_to_invest.sql:             params (the same form names) and escalation_plugins

SELECT
    'plugin' AS kind,
    CAST(NULL AS VARCHAR) AS label,
    COALESCE(plugin_name, '(unnamed)') AS name,
    COUNT(*) AS n
FROM v_plugin_calls
GROUP BY plugin_name
UNION ALL
SELECT
    'form' AS kind,
    COALESCE(label, '(none)') AS label,
    CASE
        WHEN label = 'file_ticket' THEN '(ticket number)'
        ELSE COALESCE(detail_detail, '(none)')
    END AS name,
    COUNT(*) AS n
FROM v_form_submissions
GROUP BY 2, 3
ORDER BY kind DESC, label, n DESC, name;
