# How the pipeline works

## A sync, entity by entity

For each entity (`users`, `conversations`, `interactions`, `plugin-calls`, `plugin-resources`):

1. **Read.** The first run sends no filter and reads everything the API holds. Later runs send `$filter=last_updated_time ge '<watermark minus 72 hours>'`. The overlap catches rows that arrive a day or two late. The client follows each next-page link exactly as returned, and sends no `$skip`, `$top` or `$orderby`.
2. **Prepare.** Empty strings and `1970-01-01T00:00:00` timestamps become NULL. `detail` and `external_ids` are stored as JSON. Top-level fields with no column are ignored.
3. **Stage and commit.** Rows go to a staging table. When every page has arrived, one transaction upserts by `id`, keeping the row with the greatest `last_updated_time` (duplicates within a batch included), and saves the new watermark. If any request fails, the staged rows are dropped and the table and watermark stay as they were.
4. **Log.** Each entity writes a row to `sync_runs`: start, end, rows fetched, rows merged, watermark before and after, status and error. `--reconcile` also records the `$count` for the same filter.
5. **Check for missing days.** After `interactions` syncs, the run looks for UTC days (by `created_time`) in the last 30 days with no interactions in your data, and records them in `sync_runs.missing_days`. Days whose data is not due yet are skipped. See [troubleshooting](troubleshooting.md#a-day-has-no-interactions).

Requests are throttled to `MOVEWORKS_DATA_API_REQUESTS_PER_MINUTE` across all entities. HTTP 429, 5xx and network errors are retried with capped exponential backoff. 400, 401, 403 and 404 stop the entity right away, because retrying will not fix them. A failed entity makes the run exit non-zero; the other entities still sync.

## Tables and views

Tables: `users`, `conversations`, `interactions`, `plugin_calls`, `plugin_resources`, `sync_state`, `sync_runs`. Views with flattened `detail` fields: `v_users`, `v_conversations`, `v_interactions`, `v_plugin_calls`, `v_plugin_resources`, `v_user_turns`, `v_feedback`, defined in `sql/duckdb/views.sql` and `sql/snowflake/views.sql` (one per database) plus `sql/views.sql` (shared). See [data-model.md](data-model.md).

## Adding a field

Entities and columns are defined in [`moveworks_data_api/schema.py`](../moveworks_data_api/schema.py). Adding a top-level field is one `Column` there; add the column to existing tables with `ALTER TABLE`. New `detail` keys need only a line in the views files.

## Freshness and scheduling

The five v1 entities refresh once a day. A run picks up whatever has landed since the last run, so running more often only gets each day's data into your tables sooner after it lands. It never makes the data fresher than the previous day.

If you add a run every 4 hours, give it `MOVEWORKS_DATA_API_OVERLAP_HOURS=24` and keep the nightly run with the default 72 hours, which catches data that arrives late. Every run re-reads its overlap window for each entity at one request per page of up to 500 rows, and all entities share the requests-per-minute budget, so frequent runs with a long overlap cost the most requests.
