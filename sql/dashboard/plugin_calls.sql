-- Calls of one plugin ($plugin) that didn't succeed, newest first, with the question asked.
-- $outcome narrows to incomplete or failed.
SELECT
    created_time,
    outcome,
    domain,
    topic,
    platform,
    question,
    conversation_id
FROM scoped_plugin_calls($start, $end, $platform, $route, $domain, $assistant)
WHERE plugin_name = $plugin
  AND outcome <> 'success'
  AND ($outcome IS NULL OR outcome = $outcome)
ORDER BY created_time DESC
LIMIT 300
