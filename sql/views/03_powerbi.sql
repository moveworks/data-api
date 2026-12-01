-- Star schema for Power BI and other BI tools. Every fact joins to dim_date on
-- created_date and to dim_users on user_id; fact_plugin_calls and
-- fact_plugin_resources join to dim_plugin on plugin_name. conversation_id is a
-- plain column for drill-through, not a relationship, so each filter has one path.
-- See the README section "Report in Power BI".

CREATE OR REPLACE VIEW fact_conversations AS
SELECT
    c.id AS conversation_id,
    c.user_id,
    c.route,
    c.type AS conversation_type,
    c.primary_domain,
    c.detail_channel_name AS channel_name,
    c.detail_campaign_name AS campaign_name,
    c.detail_ticket_id AS ticket_id,
    CAST(c.created_time AS DATE) AS created_date,
    c.created_time
FROM v_conversations c;

CREATE OR REPLACE VIEW fact_interactions AS
SELECT
    i.id AS interaction_id,
    i.conversation_id,
    i.user_id,
    i.parent_interaction_id,
    i.actor,
    i.type AS interaction_type,
    i.label,
    i.platform,
    i.detail_domain AS domain,
    i.detail_entity AS topic,
    i.detail_content AS content,
    i.detail_platform_name AS assistant_name,
    i.detail_agent_id AS agent_id,
    i.detail_agent_name AS agent_name,
    CASE WHEN i.actor = 'user' AND i.type = 'INTERACTION_TYPE_FREE_TEXT' THEN 1 ELSE 0 END AS is_user_turn,
    f.rating AS feedback_rating,
    f.question_interaction_id AS feedback_on_interaction_id,
    CAST(i.created_time AS DATE) AS created_date,
    i.created_time
FROM v_interactions i
LEFT JOIN v_feedback f ON f.id = i.id;

CREATE OR REPLACE VIEW fact_plugin_calls AS
SELECT
    id AS plugin_call_id,
    conversation_id,
    interaction_id,
    user_id,
    COALESCE(plugin_name, '(unnamed)') AS plugin_name,
    served,
    used,
    outcome,
    CASE WHEN outcome <> 'unsuccessful' THEN 1 ELSE 0 END AS is_served,
    CASE WHEN outcome = 'used' THEN 1 ELSE 0 END AS is_used,
    CASE WHEN outcome = 'unsuccessful' THEN 1 ELSE 0 END AS is_unsuccessful,
    CAST(created_time AS DATE) AS created_date,
    created_time
FROM v_plugin_calls;

CREATE OR REPLACE VIEW fact_plugin_resources AS
SELECT
    r.id AS plugin_resource_id,
    r.plugin_call_id,
    r.interaction_id,
    r.conversation_id,
    r.user_id,
    CASE WHEN pc.id IS NOT NULL THEN COALESCE(pc.plugin_name, '(unnamed)') END AS plugin_name,
    r.resource_id,
    r.type AS resource_type,
    r.cited,
    r.detail_name AS name,
    r.detail_url AS url,
    r.detail_domain AS domain,
    CAST(r.created_time AS DATE) AS created_date,
    r.created_time
FROM v_plugin_resources r
LEFT JOIN v_plugin_calls pc ON pc.id = r.plugin_call_id;

CREATE OR REPLACE VIEW dim_users AS
SELECT
    id AS user_id,
    first_name,
    last_name,
    email_addr,
    user_preferred_language,
    access_to_bot,
    CAST(first_interaction_time AS DATE) AS first_interaction_date,
    CAST(latest_interaction_time AS DATE) AS latest_interaction_date
FROM v_users;

CREATE OR REPLACE VIEW dim_plugin AS
SELECT
    COALESCE(plugin_name, '(unnamed)') AS plugin_name,
    COUNT(*) AS calls,
    CAST(MIN(created_time) AS DATE) AS first_call_date,
    CAST(MAX(created_time) AS DATE) AS last_call_date
FROM v_plugin_calls
GROUP BY COALESCE(plugin_name, '(unnamed)');

-- Every day from the first to the last created_time across all facts, with no gaps,
-- so Power BI can mark it as the date table. Weeks start on Monday, UTC.
CREATE OR REPLACE VIEW dim_date AS
WITH fact_times AS (
    SELECT created_time FROM v_conversations
    UNION ALL
    SELECT created_time FROM v_interactions
    UNION ALL
    SELECT created_time FROM v_plugin_calls
    UNION ALL
    SELECT created_time FROM v_plugin_resources
),
bounds AS (
    SELECT
        COALESCE(CAST(MIN(created_time) AS DATE), CURRENT_DATE) AS lo,
        COALESCE(CAST(MAX(created_time) AS DATE), CURRENT_DATE) AS hi
    FROM fact_times
),
days AS (
    {{date_spine(bounds)}}
)
SELECT
    d AS date,
    EXTRACT(year FROM d) AS year,
    EXTRACT(quarter FROM d) AS quarter,
    EXTRACT(month FROM d) AS month,
    {{month_name(d)}} AS month_name,
    {{week_start(d)}} AS week_start,
    {{iso_day_of_week(d)}} AS day_of_week,
    CASE WHEN {{iso_day_of_week(d)}} IN (6, 7) THEN 1 ELSE 0 END AS is_weekend
FROM days;
