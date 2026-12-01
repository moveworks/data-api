# Moveworks Data API starter

A reference pipeline for the [Moveworks Data API](https://docs.moveworks.com/ai-assistant/data-api). It copies the Data API entities from your Moveworks instance into storage you own (DuckDB, Snowflake or Parquet files), keeps them current with an incremental daily sync, and ships SQL, Power BI-ready views and a local drill-down dashboard that show where users hit friction and where to put work. Synthetic sample data lets you run all of it before you have a credential. Issues and pull requests are welcome.

## Pick your path

| Use case | What you run | Where to read |
|---|---|---|
| Try it on sample data, no credential | `dashboard --sample` | [Try it on sample data](#try-it-on-sample-data) |
| Explore your data locally in DuckDB | `sync`, then `dashboard` | [Explore your data locally](#explore-your-data-locally) |
| Load a warehouse | `sync` with the Snowflake sink | [Load Snowflake](#load-snowflake) |
| Feed a data lake | `sync` with the Parquet sink, to a folder, S3, ADLS or GCS | [Feed a data lake](#feed-a-data-lake) |
| Report in Power BI | Snowflake views or Parquet files | [Report in Power BI](#report-in-power-bi) |
| Answer specific questions with SQL | `query sql/<file>.sql` | [Answer questions with SQL](#answer-questions-with-sql) |
| Schedule it | cron or GitHub Actions | [Schedule it](#schedule-it) |
| Join your HR or identity data | `query sql/examples/identity_keys.sql` | [Join your HR or identity data](#join-your-hr-or-identity-data) |

## Set up once

1. Install. Python 3.10 or later.

   ```bash
   git clone https://github.com/moveworks/data-api.git
   cd data-api
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -e .
   ```

2. Create a Data API credential in Moveworks Setup, as an API key or an OAuth 2.0 client, with the scopes for the entities you need ([how to](https://docs.moveworks.com/ai-assistant/data-api/data-api-generate-api-credentials)). The sample data needs no credential.

3. Copy the settings file and fill it in. `.env` is git-ignored; environment variables override it. Fill in either `MOVEWORKS_DATA_API_KEY` or the OAuth client ID and secret, and leave the other blank.

   ```bash
   cp .env.example .env
   ```

| Setting | Default | Notes |
|---|---|---|
| `MOVEWORKS_DATA_API_REGION` | `us` | `us`, `eu`, `ca`, `gov`, `au`, `jp`, `uk`, `us-prod4`, `us-prod3` |
| `MOVEWORKS_DATA_API_KEY` | | API key credential |
| `MOVEWORKS_DATA_API_CLIENT_ID`, `MOVEWORKS_DATA_API_CLIENT_SECRET` | | OAuth 2.0 credential, used instead of the API key when set |
| `MOVEWORKS_DATA_API_SINK` | `duckdb` | `duckdb`, `snowflake` or `parquet` |
| `MOVEWORKS_DATA_API_DUCKDB_PATH` | `moveworks_data_api.duckdb` | DuckDB file |
| `MOVEWORKS_DATA_API_LAKE_ROOT` | | Parquet folder or `s3://`, `gs://`, `az://` URL |
| `MOVEWORKS_DATA_API_PII` | `keep` | `keep`, `hash` (with `MOVEWORKS_DATA_API_PII_SALT`) or `drop` for user names and emails |

Every other setting (throttle, overlap, base URL, Snowflake, object storage credentials, raw landing) is in [docs/configuration.md](docs/configuration.md).

## Try it on sample data

1. Open the dashboard on the bundled sample data:

   ```bash
   moveworks-data-api dashboard --sample
   ```

   It prints `Dashboard for Synthetic sample data: http://127.0.0.1:8050/` after a few seconds. Open that address. Press Ctrl+C to stop.

2. Load the sample into a DuckDB file:

   ```bash
   moveworks-data-api load-sample
   ```

   It prints the rows loaded per entity and writes `sample.duckdb`.

3. Run a query:

   ```bash
   moveworks-data-api query sql/05_where_to_invest.sql --duckdb-path sample.duckdb
   ```

   It prints a ranked table of plugin and domain pairs by friction.

The sample data is made up: 300 users over eight weeks, with plugins, knowledge articles, escalations, feedback, CSAT, Conversations API and channel traffic, and audit logs.

## Explore your data locally

1. Finish [Set up once](#set-up-once) with the default DuckDB sink.
2. Run the first sync. It reads everything the API holds, which is the last 30 days.

   ```bash
   moveworks-data-api sync --env-file .env
   ```

   It prints one line per entity with rows fetched and merged, then `run <id>: success`.

3. Check watermarks and recent runs:

   ```bash
   moveworks-data-api status --env-file .env
   ```

4. Open the dashboard on your data:

   ```bash
   moveworks-data-api dashboard --env-file .env
   ```

   ![Dashboard overview on the synthetic sample data](docs/img/dashboard-overview.png)

The dashboard drills from overview numbers into plugins, knowledge gaps, escalations, feedback, adoption, surfaces and single conversations. Its numbers use this starter's own definitions, computed from raw records, so they won't match Moveworks Analytics exactly. See [docs/dashboard.md](docs/dashboard.md). To query instead, run any file from [Answer questions with SQL](#answer-questions-with-sql), for example `moveworks-data-api query sql/01_plugin_failures.sql --env-file .env`.

## Load Snowflake

The Snowflake sink is a starting point to adapt to your own warehouse: the same tables, upsert and views as DuckDB, created in a schema you choose.

1. Install the Snowflake extra:

   ```bash
   pip install -e '.[snowflake]'
   ```

2. In `.env`, set `MOVEWORKS_DATA_API_SINK=snowflake` and the `SNOWFLAKE_*` settings ([list](docs/configuration.md#snowflake)). Set `MOVEWORKS_DATA_API_KEEP_RAW=true` to also keep each full API record in `_raw`.
3. Sync. The first run creates the tables and views in your schema.

   ```bash
   moveworks-data-api sync --env-file .env
   ```

4. Query the views from Snowflake, your BI tool, or here:

   ```bash
   moveworks-data-api query sql/05_where_to_invest.sql --env-file .env
   ```

## Feed a data lake

The Parquet sink is a starting point to adapt to your own lake: plain Parquet files in a layout most engines read.

1. Try the layout locally on sample data:

   ```bash
   moveworks-data-api load-sample --parquet-root lake
   ```

   This writes `lake/<table>/dt=YYYY-MM-DD/part-<run_id>.parquet` for each table, plus `lake/_state/` with the watermarks and run log.

2. Query the lake files, or open the dashboard on them:

   ```bash
   MOVEWORKS_DATA_API_SINK=parquet MOVEWORKS_DATA_API_LAKE_ROOT=lake moveworks-data-api query sql/05_where_to_invest.sql
   moveworks-data-api dashboard --parquet-root lake
   ```

3. In `.env`, set `MOVEWORKS_DATA_API_SINK=parquet` and `MOVEWORKS_DATA_API_LAKE_ROOT` to your folder or bucket, for example `s3://my-bucket/moveworks`. For `gs://` or `az://`, install the extra first: `pip install -e '.[gcs]'` or `pip install -e '.[azure]'`. Credentials: [docs/configuration.md](docs/configuration.md#parquet-on-object-storage).
4. Sync:

   ```bash
   moveworks-data-api sync --env-file .env
   ```

Files are append-only, so a record can appear in more than one file. When you read them yourself, keep the latest version of each record: the row with the greatest `last_updated_time` per `id`, then the greatest `_loaded_at`. Each row also carries `_raw`, the full API record, so fields added to the API later are not lost. Details: [docs/how-it-works.md](docs/how-it-works.md#how-each-sink-commits).

## Report in Power BI

The views below are a starting point for your own model.

**From Snowflake.** In Power BI Desktop, choose Get data > Snowflake, then select the `fact_*` and `dim_*` views in your schema. Mark `dim_date` as the date table (on `date`) and create these relationships, all many-to-one:

| From | To |
|---|---|
| `fact_conversations.created_date`, `fact_interactions.created_date`, `fact_plugin_calls.created_date`, `fact_plugin_resources.created_date` | `dim_date.date` |
| `fact_conversations.user_id`, `fact_interactions.user_id`, `fact_plugin_calls.user_id` | `dim_users.user_id` |
| `fact_plugin_calls.plugin_name` | `dim_plugin.plugin_name` |
| `fact_interactions.conversation_id`, `fact_plugin_calls.conversation_id`, `fact_plugin_resources.conversation_id` | `fact_conversations.conversation_id` |
| `fact_plugin_resources.plugin_call_id` | `fact_plugin_calls.plugin_call_id` (can be empty) |

To create the views in another schema or database, print them and run the SQL there:

```bash
moveworks-data-api views --print --dialect snowflake > views.sql
```

**From Parquet** (ADLS, Fabric lakehouse or a shared folder). Connect with the Azure Data Lake Storage Gen2 or Folder connector, or add the lake as a Fabric shortcut, and load one folder per table. In Power Query, keep the latest version of each record (group by `id` and keep the row with the greatest `last_updated_time`, as in [Feed a data lake](#feed-a-data-lake)). Relate the tables on the same keys: `interactions.conversation_id` and `plugin_calls.conversation_id` to `conversations.id`, `plugin_calls.interaction_id` to `interactions.id`, `plugin_resources.plugin_call_id` to `plugin_calls.id`, and every `user_id` to `users.id`.

## Answer questions with SQL

Each numbered file in `sql/` is one query over the views. It runs unchanged on DuckDB, Snowflake and the Parquet lake, and its header explains its definitions and limits.

| File | Question |
|---|---|
| [00_discover_names.sql](sql/00_discover_names.sql) | Which plugin and form names does my data use? Run it first |
| [01_plugin_failures.sql](sql/01_plugin_failures.sql) | Which plugins fail or don't finish most, by week? |
| [02_content_gaps.sql](sql/02_content_gaps.sql) | Which questions went to knowledge search and got nothing useful back? |
| [03_negative_feedback.sql](sql/03_negative_feedback.sql) | What did users mark unhelpful, and what did the assistant say? |
| [04_escalations_and_deflection.sql](sql/04_escalations_and_deflection.sql) | How often do questions end in a ticket, live agent or negative feedback? Deflection rate |
| [05_where_to_invest.sql](sql/05_where_to_invest.sql) | One ranked list of plugin and domain pairs by friction |
| [06_adoption.sql](sql/06_adoption.sql) | Active, new and returning users by week, platform and route |
| [07_notifications_and_csat.sql](sql/07_notifications_and_csat.sql) | Engagement by notification type; CSAT rating distribution |
| [08_assistants.sql](sql/08_assistants.sql) | Volume and friction by assistant |
| [09_surfaces_and_channels.sql](sql/09_surfaces_and_channels.sql) | Usage and outcomes by surface; Conversations API by assistant; channel interception by channel |

Run one against the sample, or against your data with `--env-file .env` in place of `--duckdb-path`:

```bash
moveworks-data-api query sql/02_content_gaps.sql --duckdb-path sample.duckdb
```

Plugin calls have three outcomes, from the API's `served` and `used` flags:

| Outcome | Flags | Meaning |
|---|---|---|
| Success | `used = true` | The plugin completed. Search plugins count only when they answered with a cited source |
| Incomplete | `served = true`, `used = false` | The call started but never finished, because the user didn't confirm or fill in a detail, didn't grant account access, or no result was recorded |
| Failed / no result | `served = false` | It errored, found nothing, or a search cited nothing |

Queries 02, 04 and 05 and the dashboard match plugins and forms by name, and the names differ between Moveworks instances. Run `00_discover_names.sql` first, then set the names near the top of each file:

| File | Where | Set it to |
|---|---|---|
| `02_content_gaps.sql` | `knowledge_plugins` | Your knowledge search plugin names |
| `04_escalations_and_deflection.sql` | `params`: `ticket_form_name`, `live_agent_form_name` | Your ticket and live agent form names (`kind = form` rows) |
| `05_where_to_invest.sql` | `params` (the same form names) and `escalation_plugins` | The 04 form names, and the plugins that file tickets or start live agent chats |
| `sql/dashboard/_macros.sql` | `escalation_kind`, `knowledge_plugins`, `escalation_plugins` | The same names, for the dashboard |

`query` prints a table of up to 25 rows; `--limit 0` prints all of them, and `--format csv` or `--format json` writes output for a spreadsheet or another tool. Field reference, views and joins: [docs/data-model.md](docs/data-model.md).

## Schedule it

1. Get one sync working by hand ([Explore your data locally](#explore-your-data-locally)).
2. Pick a scheduler:
   - cron: open your crontab with `crontab -e` and add the line from [examples/cron/crontab](examples/cron/crontab), with your paths. Adding it this way keeps your existing entries. The line creates the `logs/` directory it writes to.
   - GitHub Actions with Snowflake: copy [examples/github-actions/sync.yml](examples/github-actions/sync.yml) into `.github/workflows/` in your copy of this repository and add the secrets it lists.
3. Run the sync once a day, after the [documented refresh](https://docs.moveworks.com/ai-assistant/data-api#what-is-the-sla-for-data-api-to-provide-new-data-in-the-api-response-), at an off-peak minute. Both examples do.
4. Check `moveworks-data-api status --env-file .env` after the first scheduled run. A failed entity makes the run exit non-zero.

More frequent runs: [docs/how-it-works.md](docs/how-it-works.md#freshness-and-scheduling).

## Join your HR or identity data

1. List each user's external identities and email. The query is written for DuckDB; its header shows the change for Snowflake:

   ```bash
   moveworks-data-api query sql/examples/identity_keys.sql --duckdb-path sample.duckdb
   ```

2. Join your HR or identity data on `external_id` (with `connector_name`) or on `email_addr`. With `MOVEWORKS_DATA_API_PII=hash`, hash your emails the same way first ([how](docs/configuration.md#personal-data)).
3. Join the result to any view on `user_id`. Users carry no department, location or role; those come from your systems.

## Limits

- **30 days.** The API holds the last 30 days. The first sync reads all of it, and your storage keeps everything after that. Sync at least once every 30 days, or the days in between are lost. When that happens, `sync` stops with an error instead of loading around the gap; rerun it with `--accept-gap` to accept the lost days and continue.
- **Daily freshness.** The conversation entities refresh once a day. Running more often brings each day's data in sooner, never fresher than the day before.
- **Not in the API.** For example plugin error reasons and latency, live agent sessions, a numeric CSAT score and device. Full list: [docs/data-model.md](docs/data-model.md#not-available-in-the-api).
- **Audit logs** are in Controlled Availability and synced only when you name them: `moveworks-data-api sync --entities audit-logs`. Until they are enabled for your Moveworks instance the entity is skipped.

Reference: [data model](docs/data-model.md), [how the pipeline works](docs/how-it-works.md), [configuration](docs/configuration.md), [dashboard](docs/dashboard.md), [troubleshooting](docs/troubleshooting.md).

## Development

```bash
pip install -e '.[dev]'
pytest
ruff check . && ruff format --check .
python scripts/make_sample_data.py
```

Tests use a fake HTTP server, DuckDB and local files, with no network access. Every query in `sql/` and `sql/dashboard/` must return rows on the sample data.

Optional emulator tests run the Snowflake sink on fakesnow and the Parquet sink on S3 and Azure Blob emulators in Docker:

```bash
pip install -e '.[dev,emulators]'
pytest tests/test_snowflake_emulated.py
DATA_API_DOCKER_TESTS=1 pytest tests/test_object_storage.py
``` `scripts/make_sample_data.py` regenerates `sample_data/` and produces the same data every time.

The Power BI template in [legacy/powerbi](legacy/powerbi) targets the previous version of this repository and is not maintained.

## License

Apache-2.0. See [LICENSE](LICENSE).
