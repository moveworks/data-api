# Dashboard

`moveworks-data-api dashboard` serves a read-only drill-down over your synced data at `http://127.0.0.1:8050/`. Start from a number and follow it to the questions, plugin calls, resources and conversations behind it.

```bash
moveworks-data-api dashboard --sample                     # synthetic sample data
moveworks-data-api dashboard --env-file .env              # the configured DuckDB file
moveworks-data-api dashboard --duckdb-path sample.duckdb  # any DuckDB file
moveworks-data-api dashboard --parquet-root lake          # a Parquet lake folder or URL
```

Add `--port` to use another port.

![Dashboard overview on the synthetic sample data](img/dashboard-overview.png)

## Views

- **Overview**: headline numbers against the previous period of the same length, and a ranked list of what needs attention (from `sql/05`).
- **Plugins**: every plugin, least successful first, with its success rate, why calls didn't succeed (Incomplete, Failed / no result), and what happened next (Rated unhelpful, Escalated after). A plugin's page shows the success rate by week, breaks calls down by domain, topic, platform and assistant, and lists the calls that didn't succeed with the question asked.
- **Knowledge**: gaps by domain and topic, the questions behind them, the articles cited most, and articles returned but never cited.
- **Escalations**: tickets and live agent requests by domain and plugin, deflection, and the questions that escalated.
- **Feedback**: Helpful and Unhelpful by domain and plugin, Unhelpful answers with the assistant's reply, and CSAT ratings.
- **Adoption**: daily and weekly active users, new and returning users, platform, route, assistant and language mix, weekly retention, and the most active users. Users show as IDs; names appear only when you choose to show them.
- **Surfaces and channels**: questions and outcomes by surface (Slack, Microsoft Teams, web, Conversations API), Conversations API traffic by assistant, and channel interception by channel.
- **Conversations**: search, and a timeline of any conversation with its plugin calls and the resources each returned, cited or not.

## Plugin outcomes

- **Success rate**: the plugin completed. Search plugins count only when they answered with a cited source.
- **Incomplete**: the call started but never finished, because the user didn't confirm or fill in a detail, didn't grant account access, or no result was recorded.
- **Failed / no result**: it errored, found nothing, or a search cited nothing.

These come from the API's `served` and `used` flags; see [data-model.md](data-model.md#plugin-call-outcomes).

Knowledge plugins are the names listed in `sql/dashboard/_macros.sql` plus any plugin whose calls returned knowledge articles, so custom search plugins show up in the Knowledge view without configuration.

## How these numbers relate to Moveworks Analytics

The dashboard uses its own definitions, written out in `sql/` and `sql/dashboard/` and computed from the raw Data API records in your storage. Moveworks Analytics computes its metrics separately, so the two are close but won't match exactly. Use the dashboard to find the questions, plugin calls and conversations behind a number.

## Filters

Date range, platform, route, domain and assistant filters apply to every view and are kept in the URL, so you can bookmark or share a view. A view with nothing to show says so, for example before you have feedback or when only some entities are synced.

## Change what a view shows

Each view's queries are files in [`sql/dashboard/`](../sql/dashboard), served at `/api/<file name>`. Edit a file and reload the page; no JavaScript changes needed. Form names, knowledge plugin names and the shared filter logic are in [`sql/dashboard/_macros.sql`](../sql/dashboard/_macros.sql). Run `sql/00_discover_names.sql` to list the form and plugin names in your data.

The dashboard listens on 127.0.0.1 only and opens the data read-only. Request values reach DuckDB only as query parameters.
