# Boston Airbnb on Azure Databricks

Unity Catalog medallion pipelines for Inside Airbnb Boston data (listings, calendar, reviews, neighbourhoods) sourced from ADLS Gen2 (`rawfiles/airbnb`).

## batch/ (catalog `airbnb_db`)
| Notebook | Purpose |
|---|---|
| Create ADLS Secret Scope | Creates secret scope `adls` and stores the SAS token (`rawfiles-sas`). Leave the `sas_token` widget empty before committing. |
| Copy ADLS File To Volume | Copies source CSVs from ADLS into `/Volumes/airbnb_db/default/raw_files` |
| Load Bronze Tables | Loads raw CSVs into `bronze_*` Delta tables (all columns STRING) |
| Silver Pipeline | Lakeflow pipeline `airbnb_silver_pipeline`: typed `silver_*` materialized views |

## streaming/ (catalog `airbnb`)
| Notebook | Purpose |
|---|---|
| 00 Setup Catalog | Creates catalog `airbnb`, schemas `raw`, `bronze`, `silver`, `gold` and volume `raw.landing` |
| 01 Ingest ADLS to Landing | Job task: copies changed files from ADLS to `/Volumes/airbnb/raw/landing/<entity>/` |
| 02 Streaming Pipeline | Lakeflow pipeline: Auto Loader bronze and streaming silver tables |
| 03 Gold Layer | Star schema in `airbnb.gold` (dimensions, facts, investment scorecard) |
| Boston Airbnb – Tourism Insights.lvdash.json | AI/BI dashboard |

Job `airbnb_streaming_job` runs `01 Ingest ADLS to Landing`, then pipeline `airbnb_streaming_pipeline` (02 + 03).

Secrets are read with `dbutils.secrets.get("adls", "rawfiles-sas")`; never commit SAS tokens or keys.
