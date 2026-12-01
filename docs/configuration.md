# Configuration

Every setting is an environment variable. You can also put them in a `KEY=value` file and pass `--env-file`; variables already set in the environment win. `.env` is git-ignored. Copy [`.env.example`](../.env.example) to start.

## Connection

| Variable | Default | Notes |
|---|---|---|
| `MOVEWORKS_DATA_API_REGION` | `us` | `us`, `eu`, `ca`, `gov`, `au`, `jp`, `uk`, `us-prod4`, `us-prod3`. Hosts are listed in the [integration guide](https://docs.moveworks.com/ai-assistant/data-api/how-to-build-integration-with-the-api) |
| `MOVEWORKS_DATA_API_BASE_URL` | from region | Overrides the region. The API host (for example `https://api.moveworks.ai`) or the full base URL ending in `/export/v1/records`. Next-page links are followed only when they have the same scheme, host and port. |
| `MOVEWORKS_DATA_API_KEY` | | API key credential, used when no client ID is set |
| `MOVEWORKS_DATA_API_CLIENT_ID`, `MOVEWORKS_DATA_API_CLIENT_SECRET` | | OAuth 2.0 client credentials. Tokens come from `<host>/oauth/v1/token` and are refreshed before they expire |
| `MOVEWORKS_DATA_API_TOKEN_URL` | `<host>/oauth/v1/token` | Override the token endpoint |
| `MOVEWORKS_DATA_API_REQUESTS_PER_MINUTE` | `100` | Client-side throttle shared by all entities. The server allows 200 requests per minute for your whole organization, shared by every client that calls the Data API, so leave room for other jobs. Lower it if you see HTTP 429 |
| `MOVEWORKS_DATA_API_OVERLAP_HOURS` | `72` | How far before the saved watermark each run re-reads, to catch rows that arrive late |

Grant the credential only the scopes you use. Keep secrets in a secrets manager or the git-ignored `.env`.

## Where data goes

| Variable | Default | Notes |
|---|---|---|
| `MOVEWORKS_DATA_API_SINK` | `duckdb` | `duckdb`, `snowflake` or `parquet` |
| `MOVEWORKS_DATA_API_DUCKDB_PATH` | `moveworks_data_api.duckdb` | DuckDB file |
| `MOVEWORKS_DATA_API_LAKE_ROOT` | | Parquet sink: a local folder, or `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix` |
| `MOVEWORKS_DATA_API_KEEP_RAW` | `true` for `parquet`, else `false` | Store each full API record as JSON in `_raw` |

### Snowflake

Install the extra: `pip install -e '.[snowflake]'`.

| Variable | Notes |
|---|---|
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA` | Required |
| `SNOWFLAKE_PASSWORD`, or `SNOWFLAKE_AUTHENTICATOR`, or `SNOWFLAKE_PRIVATE_KEY_FILE` (with `SNOWFLAKE_PRIVATE_KEY_FILE_PWD`) | One of these |
| `SNOWFLAKE_ROLE` | Optional |

### Parquet on object storage

| Root | Credentials | Extra settings |
|---|---|---|
| `s3://` | The AWS credential chain: environment variables, shared profile, or instance or task role. DuckDB downloads its `httpfs` and `aws` extensions on first use | `MOVEWORKS_DATA_API_LAKE_S3_REGION`; `MOVEWORKS_DATA_API_LAKE_S3_ENDPOINT` for S3-compatible storage (see below) |
| `gs://` | Google application default credentials. Install the extra: `pip install -e '.[gcs]'` | `MOVEWORKS_DATA_API_LAKE_GCS_PROJECT` |
| `az://`, `abfs://`, `abfss://` | `AZURE_STORAGE_CONNECTION_STRING`, or `AZURE_STORAGE_ACCOUNT_NAME` with the Azure default credential chain. Install the extra: `pip install -e '.[azure]'` | `MOVEWORKS_DATA_API_LAKE_AZURE_ACCOUNT_NAME`. The root can also name the account, as in `abfss://<container>@<account>.dfs.core.windows.net/<prefix>` |

S3-compatible storage (MinIO, Ceph, a local emulator): set `MOVEWORKS_DATA_API_LAKE_S3_ENDPOINT` to `host:port` or a URL. An `http://` URL turns TLS off; requests use path-style URLs (`<endpoint>/<bucket>/<key>`). For example, `MOVEWORKS_DATA_API_LAKE_S3_ENDPOINT=http://localhost:9000` with `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` set. The tests use the `adobe/s3mock` image this way.

`sync`, `status`, `query`, `views`, `export-views` and `load-sample --parquet-root` all use these settings.

## Personal data

`users.first_name`, `last_name` and `email_addr` hold personal data. Interaction text (`detail.content`) and feedback comments are what users typed, so they can contain personal data too; the setting below does not change them. Restrict access to the `users` and `interactions` tables, or their lake folders.

`users.external_ids` holds identifiers from your identity systems. It is stored as returned, except that with `hash` or `drop` an `external_id` shaped like an email address (such as a UPN) is hashed like `email_addr` or set to NULL. You own retention and deletion for your copy: the API does not report deletions, so apply your own retention policy and erasure requests to these tables and files.

| Variable | Default | Notes |
|---|---|---|
| `MOVEWORKS_DATA_API_PII` | `keep` | `keep` stores them as returned. `hash` stores a salted SHA-256 hex digest. `drop` stores NULL. Applies to every sink, to `_raw` and to `load-sample`. In a user record it also covers, at any depth, person name keys (`first_name`, `last_name`, `full_name`, `display_name`, `given_name`, `family_name`, `preferred_name`, `nickname`, and `manager_`, `user_`, `employee_` or `contact_` names such as `manager_name`), email keys (`email`, `mail`, `email_addr`, `*_email`) and email-shaped `external_ids` values, so such fields the API adds later are covered too. Other keys, such as `department_name`, `connector_name` or `email_domain`, are kept |
| `MOVEWORKS_DATA_API_PII_SALT` | | Required for `hash`. Keep it secret and keep it the same across runs, or the same person gets a different hash |

The hash is `sha256(salt + value)` in lowercase hex. Emails have leading and trailing spaces trimmed (spaces only, as SQL `TRIM` does) and are lowercased first, so you can join to your HR data by hashing its emails the same way, for example `sha256('<salt>' || lower(trim(email)))` in DuckDB or `SHA2('<salt>' || LOWER(TRIM(email)), 256)` in Snowflake.

Changing the mode affects rows written from then on. To change rows already stored, reload: delete the tables (or lake folder) and sync again; the API holds 30 days.
