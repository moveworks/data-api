# Troubleshooting

Start with `moveworks-data-api status --env-file .env`. It shows each entity's watermark and the last runs, with errors.

For debug logs, add `-v` before or after the command, for example `moveworks-data-api sync --env-file .env -v`. They show each request's path and query (`$filter`), the records and next-page link on each page, throttle waits, retry and token decisions, and each entity's watermark and filter. Logs never include credentials or row contents.

## HTTP errors

| Status | Meaning | What to do |
|---|---|---|
| 400 | The query was rejected | Usually a malformed `$filter`. Timestamps in filters must be quoted ISO-8601, for example `last_updated_time ge '2026-11-01T00:00:00Z'`. Not retried. |
| 401 | Authentication failed | Check the credential values and that the credential still exists in Moveworks Setup. With OAuth, the pipeline gets a new token once before failing. Check that the region matches your Moveworks instance. Not retried. |
| 403 | The credential lacks the scope for this entity | Edit the credential's scopes in Moveworks Setup, or sync only the entities you have: `moveworks-data-api sync --env-file .env --entities conversations interactions`. Not retried. |
| 404 | Wrong entity name or base URL | Check `MOVEWORKS_DATA_API_REGION` or `MOVEWORKS_DATA_API_BASE_URL`. The base URL ends in `/export/v1/records`. A 404 is not an empty result. Not retried. |
| 429 | Too many requests | Retried with backoff. If it keeps happening, lower `MOVEWORKS_DATA_API_REQUESTS_PER_MINUTE`, and check whether another job uses the same Moveworks instance's Data API at the same time; the server limit is shared by your whole organization. |
| 5xx | Server error | Retried with capped backoff. If the run still fails, run it again later; nothing partial was committed. |

Token request failures are reported separately, as "Token request failed". Check the client ID, client secret and region.

## A run failed partway

Nothing is lost. An entity is committed only after every page arrives, and the watermark moves in the same transaction. Rerun `moveworks-data-api sync --env-file .env`; it picks up from the last committed watermark. Other entities in the same run are unaffected.

## The last sync is older than 30 days

The API keeps 30 days. When an entity's last successful sync started more than 30 days minus the overlap ago, rows that arrived in between may be older than 30 days now and can no longer be fetched. The check uses the time of the last successful run, so an entity that simply has no new rows is not affected. The entity stops with status `gap` in `sync_runs`, the error says when it last synced, and the run exits non-zero. Nothing is loaded for that entity.

To continue, accept the gap: `moveworks-data-api sync --env-file .env --accept-gap`. The run loads everything the API still holds and records `Gap accepted` in `sync_runs.error`. The missing days stay missing, and the next run is checked against this one. Schedule the sync daily so this does not recur.

## Empty or short results

- **Data older than 30 days.** The API holds 30 days. Older rows exist only in your database, from earlier syncs.
- **Yesterday's data is missing.** Data lands once a day; see the [SLA](https://docs.moveworks.com/ai-assistant/data-api#what-is-the-sla-for-data-api-to-provide-new-data-in-the-api-response-). Schedule the sync after it.
- **A second run fetched 0 rows.** Expected when nothing changed since the last run.
- **An entity is empty.** Check the credential has that entity's scope (a missing scope is a 403, so check `status` for errors).

## A day has no interactions

`sync` prints `days with no interactions` and `sync_runs.missing_days` lists UTC dates inside the last 30 days with no interactions in your table. Data for a day can occasionally arrive late; the default 72-hour overlap means the next run picks it up, and the day drops off the list. If a day is still listed after several daily runs, compare it with `moveworks-data-api sync --env-file .env --reconcile` and contact Moveworks support. A day with genuinely no usage, such as a holiday at a small organization, is also listed.

## Duplicates

DuckDB and Snowflake tables hold one row per `id`. The loader dedupes within each batch and across runs, keeping the row with the greatest `last_updated_time`. If you load the raw JSON elsewhere, do the same. Parquet lake files can hold several versions of a record; see the dedup rule in [how-it-works.md](how-it-works.md#how-each-sink-commits).

## NULLs where you expected values

The loader stores empty strings and `1970-01-01T00:00:00` timestamps as NULL, so `IS NULL` covers every missing value. Fields added to the API after a row was recorded are NULL for that row. `agent_id` is NULL for the Universal Assistant by design.

## Counts differ from Moveworks Analytics

Expect some difference. Common causes:

- **Time window and time zone.** Analytics pages filter by local date ranges; these tables store UTC. Compare the same UTC window.
- **What is counted.** For example, conversation totals that include or exclude notifications (`route = 'Notification'`), or active users counted from interactions versus `users.latest_interaction_time`. Use the definitions in [How to Calculate Top Metrics](https://docs.moveworks.com/ai-assistant/data-api/data-api-api-responses-for-top-use-cases).
- **Freshness.** The API lags behind the assistant by up to a day.
- **History.** The API holds 30 days; your tables hold whatever you have synced.

To check the pipeline against the API itself, run `moveworks-data-api sync --env-file .env --reconcile`. Each entity's `sync_runs.api_count` records the `$count` for the same filter. Small gaps can come from rows landing between the read and the count.

## A query fails after you update the starter

`query` opens the database read-only and uses the views saved there. If the views were created by an older version, a query can name a column they lack, and `query` says so. Run `moveworks-data-api views --env-file .env` (or the next `sync`) to update the tables and views, then run the query again.

## Snowflake

- `Missing Snowflake settings`: set the variables listed in [Configuration](configuration.md#snowflake).
- `The Snowflake sink needs the optional dependency`: run `pip install -e '.[snowflake]'`.
- The role needs `CREATE TABLE`, `CREATE VIEW` and `CREATE TEMPORARY TABLE` on the target schema, plus a warehouse.
