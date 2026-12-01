# Power BI template (legacy)

`Data-API-Sample.pbit` was built for the previous version of this repository. It reads the Snowflake tables and views that the old script created, so it does not match the tables or views of the current pipeline, and it is not maintained.

To use it, open it in Power BI Desktop and point the data source at your own Snowflake account, warehouse, database and schema.

For the current pipeline, use the `fact_*` and `dim_*` views described in [Report in Power BI](../../README.md#report-in-power-bi): in Snowflake, or exported from a Parquet lake with `moveworks-data-api export-views`. The tables and `v_*` views are in [docs/data-model.md](../../docs/data-model.md).
