-- One row per user and external identity, to join your HR or identity data.
-- users.external_ids is an array of {connector_name, external_id, source}.
-- DuckDB. On Snowflake, replace the json_each join with:
--   , LATERAL FLATTEN(input => u.external_ids) x
-- and read x.value:connector_name::VARCHAR and x.value:external_id::VARCHAR.
-- With MOVEWORKS_DATA_API_PII=hash, email_addr is sha256(salt || lower(trim(email))):
-- hash your HR emails the same way to join on it. An external_id shaped like an email
-- (an Okta or Entra UPN, for example) is hashed the same way under hash, and NULL under drop.

SELECT
    u.id AS user_id,
    u.email_addr,
    json_extract_string(x.value, '$.connector_name') AS connector_name,
    json_extract_string(x.value, '$.source') AS source,
    json_extract_string(x.value, '$.external_id') AS external_id
FROM v_users u, json_each(u.external_ids) x
ORDER BY u.id, connector_name;
