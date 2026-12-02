# Boston Airbnb on Azure Databricks

Unity Catalog medallion pipelines for Inside Airbnb Boston data (listings, calendar, reviews, neighbourhoods) sourced from ADLS Gen2 (`rawfiles/airbnb`).

## batch/ (catalog `airbnb_db`)
| Notebook | Purpose |
|---|---|
| Create ADLS Secret Scope | Creates secret scope `adls` and stores the SAS token (`rawfiles-sas`). Leave the `sas_token` widget empty before committing. |
| Copy ADLS File To Volume | Copies source CSVs from ADLS into `/Volumes/airbnb_db/default/raw_files` |
| Load Bronze Tables | Loads raw CSVs into `bronze_*` Delta tables (all columns STRING) |
| Silver Pipeline | Lakeflow pipeline `airbnb_silver_pipeline`: typed `silver_*` materialized views |

## streaming/ (catalog `airbnb_dev` / `airbnb_qa` / `airbnb`)
| Notebook | Purpose |
|---|---|
| 00 Setup Catalog | Creates the environment catalog (default `airbnb_dev`), schemas `raw`, `bronze`, `silver`, `gold` and volume `raw.landing` |
| 01 Ingest ADLS to Landing | Job task: copies changed files from ADLS to `/Volumes/<catalog>/raw/landing/<entity>/` |
| 02 Streaming Pipeline | Lakeflow pipeline: Auto Loader bronze and streaming silver tables |
| 03 Gold Layer | Star schema in `<catalog>.gold` (dimensions, facts, investment scorecard) |
| Boston Airbnb – Tourism Insights.lvdash.json | AI/BI dashboard |

Job `airbnb_streaming_job` runs `00 Setup Catalog`, `01 Ingest ADLS to Landing`, then pipeline `airbnb_streaming_pipeline` (02 + 03).

Secrets are read with `dbutils.secrets.get("adls", "rawfiles-sas")` by default; never commit SAS tokens or keys.

## Releasing to dev, QA and prod

The streaming job, pipeline and dashboard are deployed with a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/) (`databricks.yml`, `resources/`). Every target gets its own catalog; the notebooks read it from the `catalog` parameter instead of a hardcoded name.

| Target | Catalog | Deployed by | Schedule |
|---|---|---|---|
| `dev` | `airbnb_dev_<user short name>` (one per deploying identity) | pull request to `main` (or `databricks bundle deploy`) | paused |
| `qa` | `airbnb_qa` | merge to `main`, then the job runs as a smoke test | paused |
| `prod` | `airbnb` | publishing a GitHub release | daily 06:00 Europe/London |

To change the workspace of a target, edit its `workspace.host` in `databricks.yml`.

### Manual deploy
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev airbnb_streaming_job
```

### GitHub setup (once)
1. Create the GitHub Environments `dev`, `qa` and `prod` (Settings → Environments). Add required reviewers to `prod` so production deploys need approval.
2. Add an Environment secret `DATABRICKS_TOKEN` to each one, preferably a service principal token for `qa` and `prod`.
3. Make sure each workspace has the secret scope `adls` with key `rawfiles-sas`, or override `secret_scope` / `secret_key` for the target.

### First prod deploy
The existing `airbnb_streaming_pipeline` already owns the tables in catalog `airbnb`, so bind the hand-made pipeline and job to the bundle instead of creating duplicates. Prod deployment state lives under the deploying identity's home folder, so run these with the same `DATABRICKS_TOKEN` as the GitHub `prod` environment:
```bash
export DATABRICKS_TOKEN=<prod token>
databricks bundle deployment bind airbnb_streaming_pipeline <pipeline-id> -t prod
databricks bundle deployment bind airbnb_streaming_job <job-id> -t prod
databricks bundle deploy -t prod
```
The dashboard is not bound: prod creates a new copy in the bundle folder. Delete the old hand-made dashboard once the new one works.
