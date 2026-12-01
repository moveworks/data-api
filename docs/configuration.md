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
| `MOVEWORKS_DATA_API_SINK` | `duckdb` | `duckdb` or `snowflake` |
| `MOVEWORKS_DATA_API_DUCKDB_PATH` | `moveworks_data_api.duckdb` | DuckDB file |

### Snowflake

Install the extra: `pip install -e '.[snowflake]'`.

| Variable | Notes |
|---|---|
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA` | Required |
| `SNOWFLAKE_PASSWORD`, or `SNOWFLAKE_AUTHENTICATOR`, or `SNOWFLAKE_PRIVATE_KEY_FILE` (with `SNOWFLAKE_PRIVATE_KEY_FILE_PWD`) | One of these |
| `SNOWFLAKE_ROLE` | Optional |

Users' names and emails are stored as returned. Interaction text (`detail.content`) and feedback comments are what users typed, so they can contain personal data too. Restrict access to the `users` and `interactions` tables in your database.
