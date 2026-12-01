-- First and last day with interactions. No filters.
SELECT
    CAST(MIN(created_time) AS DATE) AS first_day,
    CAST(MAX(created_time) AS DATE) AS last_day
FROM v_interactions
