# Screenshots

Images for the main README. Save PNGs here using the names below. The number prefixes keep
the files in the order the pipeline runs. Link them from the main README with a relative
path, e.g. `![Airflow DAG](docs/screenshots/01-airflow-raw-dag-graph.png)`.

| File | What to capture |
|---|---|
| `01-airflow-raw-dag-graph.png` | Airflow: `startgg_raw_to_s3` → Graph view of a successful run |
| `02-airflow-dbt-asset-trigger.png` | Airflow: Assets → `startgg_raw_tables`, showing the link to `dbt_build` |
| `03-airflow-backfill-runs.png` | Airflow: the grid view with a week of successful backfill runs |
| `04-s3-raw-partitions.png` | AWS S3 console: `raw/startgg/tournament_date=…/` folders |
| `05-databricks-catalog.png` | Databricks Catalog: `workspace` with the `raw` / `staging` / `intermediate` / `marts` schemas |
| `06-dbt-lineage.png` | dbt docs lineage graph (`dbt docs generate` then `dbt docs serve`) |
| `07-dbt-build-output.png` | Terminal or Airflow log ending in `PASS=49 WARN=0 ERROR=0` |
| `08-rankings-query.png` | Databricks SQL editor: top rows of `marts.fct_player_rankings` |
| `09-tableau-dashboard.png` | The Tableau Public dashboard |

## Before you commit a screenshot

Crop or blur anything private:
- the Databricks workspace URL and your user email in the top bar
- your AWS account ID and the account menu
- any token, connection or `.env` value
