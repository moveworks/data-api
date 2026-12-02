# Moveworks Data API starter

A reference pipeline for the [Moveworks Data API](https://docs.moveworks.com/ai-assistant/data-api). It copies the five Data API entities from your Moveworks instance into storage you own (DuckDB, Snowflake or Parquet files), keeps them current with an incremental daily sync, and ships SQL and Power BI-ready views that show where users hit friction and where to put work. Synthetic sample data lets you run all of it before you have a credential. Issues and pull requests are welcome.

## Pick your path

| Use case | What you run | Where to read |
|---|---|---|
| Try it on sample data, no credential | `load-sample`, then `query` | [Try it on sample data](#try-it-on-sample-data) |
| Explore your data locally in DuckDB | `sync`, then `query` | [Explore your data locally](#explore-your-data-locally) |
| Load a warehouse | `sync` with the Snowflake sink | [Load Snowflake](#load-snowflake) |
| Feed a data lake | `sync` with the Parquet sink, to a folder, S3, ADLS or GCS | [Feed a data lake](#feed-a-data-lake) |
| Report in Power BI | Snowflake views, or `export-views` from a Parquet lake | [Report in Power BI](#report-in-power-bi) |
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

1. Load the bundled sample into a DuckDB file:

   ```bash
   moveworks-data-api load-sample
   ```

   It prints the rows loaded per entity and writes `sample.duckdb`.

2. Run a query:

   ```bash
   moveworks-data-api query sql/05_where_to_invest.sql --duckdb-path sample.duckdb
   ```

   It prints a ranked table of plugin and domain pairs by friction.

The sample data is made up: 300 users over eight weeks, with plugins, knowledge articles, escalations, feedback and CSAT. It covers fixed past dates, 2026-09-21 to 2026-11-15, so a query that filters on the current date (for example "last week") returns nothing on it; filter on dates in that range instead.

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

4. Query your data, with any file from [Answer questions with SQL](#answer-questions-with-sql):

   ```bash
   moveworks-data-api query sql/01_plugin_failures.sql --env-file .env
   ```

The DuckDB file also opens in any tool that reads DuckDB.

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

   This writes `lake/<table>/dt=YYYY-MM-DD/part-<run_id>.parquet` for each table, plus `lake/_state/` with the watermarks and run log. `dt` is the UTC day of `created_time` (`last_updated_time` for users), so engines can prune on it.

2. Query the lake files:

   ```bash
   MOVEWORKS_DATA_API_SINK=parquet MOVEWORKS_DATA_API_LAKE_ROOT=lake moveworks-data-api query sql/05_where_to_invest.sql
   ```

3. In `.env`, set `MOVEWORKS_DATA_API_SINK=parquet` and `MOVEWORKS_DATA_API_LAKE_ROOT` to your folder or bucket, for example `s3://my-bucket/moveworks`. For `gs://` or `az://`, install the extra first: `pip install -e '.[gcs]'` or `pip install -e '.[azure]'`. Credentials: [docs/configuration.md](docs/configuration.md#parquet-on-object-storage).
4. Sync:

   ```bash
   moveworks-data-api sync --env-file .env
   ```

Files are append-only, so a record can appear in more than one file. When you read them yourself, keep the latest version of each record: the row with the greatest `last_updated_time` per `id`, then the greatest `_loaded_at`. Each row also carries `_raw`, the full API record, so fields added to the API later are not lost. Details: [docs/how-it-works.md](docs/how-it-works.md#how-each-sink-commits).

## Report in Power BI

The `fact_*` and `dim_*` views are a star schema to start your own model from. Their columns are in [docs/data-model.md](docs/data-model.md#power-bi-star-schema).

**From Snowflake.** In Power BI Desktop, choose Get data > Snowflake, then select the `fact_*` and `dim_*` views in your schema. To create the views in another schema or database, print them and run the SQL there:

```bash
moveworks-data-api views --print --dialect snowflake > views.sql
```

**From a Parquet lake** (a folder, ADLS, a Fabric lakehouse or other object storage). After each sync, export the views as Parquet:

```bash
moveworks-data-api export-views --parquet-root lake
```

This writes one deduplicated file per view, `lake/powerbi/<view>.parquet`, replacing the previous export. `--out` writes them somewhere else; with your settings file, `moveworks-data-api export-views --env-file .env` exports from `MOVEWORKS_DATA_API_LAKE_ROOT`. In Power BI, load the files with the Folder or Azure Data Lake Storage Gen2 connector, or add the folder to a Fabric lakehouse as a shortcut.

**Model.** Mark `dim_date` as the date table (on `date`) and create these relationships, all many-to-one, active and single direction:

| From | To |
|---|---|
| `created_date` on `fact_conversations`, `fact_interactions`, `fact_plugin_calls` and `fact_plugin_resources` | `dim_date.date` |
| `user_id` on the same four facts | `dim_users.user_id` |
| `fact_plugin_calls.plugin_name`, `fact_plugin_resources.plugin_name` (can be empty) | `dim_plugin.plugin_name` |

Don't relate the facts to each other. `conversation_id`, `interaction_id` and `plugin_call_id` are plain columns for drill-through; a relationship between two facts would give Power BI a second filter path from `dim_date` or `dim_users`. Weeks (`dim_date.week_start`) start on Monday, UTC. Plugin status rates are `DIVIDE(SUM(fact_plugin_calls[is_served]), COUNTROWS(fact_plugin_calls))`, and the same with `is_used` and `is_unsuccessful`.

**Raw lake files.** If you load the table folders yourself instead of the export, keep the latest version of each record: the row with the greatest `last_updated_time` per `id`, then the greatest `_loaded_at`. A rerun over the same window writes rows with the same `last_updated_time`, so the `_loaded_at` tiebreak is what removes them. In Power Query:

```powerquery
let
    Files = AzureStorage.DataLake("https://<account>.dfs.core.windows.net/<container>/<prefix>/plugin_calls"),
    ParquetFiles = Table.SelectRows(Files, each [Extension] = ".parquet"),
    Combined = Table.Combine(List.Transform(ParquetFiles[Content], Parquet.Document)),
    Sorted = Table.Buffer(Table.Sort(Combined, {{"last_updated_time", Order.Descending}, {"_loaded_at", Order.Descending}})),
    Latest = Table.Distinct(Sorted, {"id"})
in
    Latest
```

For a local or shared folder, use `Folder.Files("<path>\plugin_calls")` in place of `AzureStorage.DataLake`.

## Answer questions with SQL

Each numbered file in `sql/` is one query over the views. It runs unchanged on DuckDB, Snowflake and the Parquet lake, and its header explains its definitions and limits.

| File | Question |
|---|---|
| [00_discover_names.sql](sql/00_discover_names.sql) | Which plugin and form names does my data use? Run it first |
| [01_plugin_failures.sql](sql/01_plugin_failures.sql) | How often is each plugin served, used or unsuccessful, by week? |
| [02_content_gaps.sql](sql/02_content_gaps.sql) | Which questions went to knowledge search and got nothing useful back? |
| [03_negative_feedback.sql](sql/03_negative_feedback.sql) | What did users mark unhelpful, and what did the assistant say? |
| [04_escalations_and_deflection.sql](sql/04_escalations_and_deflection.sql) | How often do questions end in a ticket, live agent or negative feedback? Deflection rate |
| [05_where_to_invest.sql](sql/05_where_to_invest.sql) | One ranked list of plugin and domain pairs by friction |
| [06_adoption.sql](sql/06_adoption.sql) | Active, new and returning users by week, platform and route |
| [07_notifications_and_csat.sql](sql/07_notifications_and_csat.sql) | Engagement by notification type; CSAT rating distribution |
| [08_assistants.sql](sql/08_assistants.sql) | Volume and friction by assistant |

Run one against the sample, or against your data with `--env-file .env` in place of `--duckdb-path`:

```bash
moveworks-data-api query sql/02_content_gaps.sql --duckdb-path sample.duckdb
```

Plugin calls use the plugin statuses of [AI Assistant Insights](https://docs.moveworks.com/ai-assistant/assistant-insights#key-definitions), from the API's `served` and `used` flags:

| Status | Flag | Meaning |
|---|---|---|
| Served | `served = true` | The plugin powered the assistant's response and was presented to the user |
| Used | `used = true` | The plugin was offered and used in the interaction. Always equal to or a subset of Served |
| Unsuccessful | `served = false` | The plugin was considered but not served |

Queries 02, 04 and 05 match plugins and forms by name, and the names differ between Moveworks instances. Run `00_discover_names.sql` first, then set the names near the top of each file:

| File | Where | Set it to |
|---|---|---|
| `02_content_gaps.sql` | `knowledge_plugins` | Your knowledge search plugin names |
| `04_escalations_and_deflection.sql` | `params`: `ticket_form_name`, `live_agent_form_name` | Your ticket and live agent form names (`kind = form` rows) |
| `05_where_to_invest.sql` | `params` (the same form names) and `escalation_plugins` | The 04 form names, and the plugins that file tickets or start live agent chats |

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

- **30 days.** The API holds the last 30 days. The first sync reads all of it, and your storage keeps everything after that. Sync at least every 27 days: `sync` stops with an error once an entity's last successful sync is older than 30 days minus the overlap (72 hours by default), instead of loading around a possible gap. Rerun it with `--accept-gap` to accept any lost days and continue.
- **Daily freshness.** The entities refresh once a day. Running more often brings each day's data in sooner, never fresher than the day before.
- **Not in the API.** For example plugin error reasons and latency, live agent sessions, a numeric CSAT score and device. Full list: [docs/data-model.md](docs/data-model.md#not-available-in-the-api).

Reference: [data model](docs/data-model.md), [how the pipeline works](docs/how-it-works.md), [configuration](docs/configuration.md), [troubleshooting](docs/troubleshooting.md).

## Development

```bash
pip install -e '.[dev]'
pytest
ruff check . && ruff format --check .
python scripts/make_sample_data.py
```

Tests use a fake HTTP server, DuckDB and local files, with no network access. Every query in `sql/` must return rows on the sample data.

Optional emulator tests run the Snowflake sink on fakesnow and the Parquet sink on S3, Azure Blob and Google Cloud Storage emulators in Docker:

```bash
pip install -e '.[dev,emulators]'
pytest tests/test_snowflake_emulated.py
DATA_API_DOCKER_TESTS=1 pytest tests/test_object_storage.py
```

`scripts/make_sample_data.py` regenerates `sample_data/` and produces the same data every time.

The Power BI template in [legacy/powerbi](legacy/powerbi) targets the previous version of this repository and is not maintained.

## Support

For questions about the Data API or your data, contact Moveworks Support or [dataapiteam@moveworks.ai](mailto:dataapiteam@moveworks.ai). For a bug or suggestion in this starter, open an issue. Don't include credentials, user names, emails or other data from your Moveworks instance in issues.

## License

Apache-2.0. See [LICENSE](LICENSE).
