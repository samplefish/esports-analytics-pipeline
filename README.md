# Smash Ultimate Georgia: Player Ratings Pipeline

A data pipeline that turns [start.gg](https://www.start.gg) tournament results into player
ratings for the Georgia Super Smash Bros. Ultimate scene: Elo ratings, head-to-head records
and rankings. Tournament organizers can use these to seed brackets on actual results instead
of guesswork.

**Stack:** Python · Apache Airflow 3 · AWS S3 · Databricks (Unity Catalog, Delta, serverless SQL) · dbt · Docker Compose

![Rankings](docs/screenshots/08-rankings-query.png)

## Architecture

```mermaid
flowchart LR
    A[start.gg<br/>GraphQL API] -->|Airflow: daily extract| B[(S3<br/>raw JSON<br/>by date)]
    B -->|copy| C[Databricks volume<br/>/Volumes/workspace/raw/landing]
    C -->|COPY INTO| D[(Raw Delta tables<br/>VARIANT column)]
    D -->|asset update triggers| E[dbt build]
    E --> F[staging → intermediate → marts]
    F -.->|planned| G[Google Sheets → Tableau Public]
```

Two Airflow DAGs:

| DAG | Schedule | What it does |
|---|---|---|
| `startgg_raw_to_s3` | Daily at 00:00 UTC, one run per day of tournaments | Finds that day's Georgia Smash Ultimate tournaments, waits 2 days so results are final, pulls every completed event to S3, copies the files to a Databricks volume and loads them into raw Delta tables |
| `dbt_build` | When the raw tables change (Airflow Asset) | Runs one `dbt build`: models, Elo function and tests |

![Airflow DAG](docs/screenshots/01-airflow-raw-dag-graph.png)

## Design choices

**Safe to re-run.** Every step can be repeated without creating duplicates:
- S3 keys are deterministic (`tournament_date=…/tournament/event_id/…`). A re-pull overwrites the same files, and files the run didn't write are deleted, so a day's partition always matches start.gg.
- The Databricks volume mirrors S3 the same way.
- Each raw table replaces a day's rows (`DELETE` that day, then `COPY INTO` with an explicit file list) instead of appending.

**Raw JSON kept as-is.** Each raw table holds one row per file in a `VARIANT` column. Flattening happens in dbt, so a schema change on start.gg's side never breaks the load, and old files can be re-modelled at any time.

**dbt runs once per batch, not once per day.** `dbt_build` is triggered by an Airflow Asset with `batch_asset_events=True`. A 7-day backfill rebuilds the models 2–3 times instead of 7. A one-slot Airflow pool makes loads and dbt take turns, so dbt never reads a half-reloaded day.

**Elo as a Python UDF.** Elo depends on processing sets in order, which SQL handles poorly. It's a dbt Python function (`dbt/functions/elo_ratings.py`) that runs inside Databricks SQL. K-factor, starting rating and ranking cut-offs are dbt vars in `dbt/dbt_project.yml`.

**Built for Databricks Free Edition.** Serverless SQL warehouse only, with a daily compute limit. Light views for staging and intermediate, tables only for marts.

![Airflow asset trigger](docs/screenshots/02-airflow-dbt-asset-trigger.png)

## Data model

![dbt lineage](docs/screenshots/06-dbt-lineage.png)

| Layer | Schema | Models |
|---|---|---|
| Sources | `workspace.raw` | `startgg_tournaments`, `startgg_entrants`, `startgg_sets`, `startgg_phases` |
| Staging | `workspace.staging` | `stg_startgg__tournaments`, `__events`, `__entrants`, `__players`, `__sets` |
| Intermediate | `workspace.intermediate` | `int_singles_events`, `int_singles_sets` (played singles sets only, DQs removed), `int_player_sets` |
| Marts | `workspace.marts` | `fct_elo_history`, `fct_head_to_head`, `fct_player_rankings` |

49 checks per build: data tests (keys, relationships, accepted values), a unit test for the
set-filtering logic, and custom tests (head-to-head is symmetric, two Elo rows per set).

Sample run, one week of Georgia tournaments (Nov 1–7, 2026): 8 tournaments, 11 singles
events, 724 rated sets, 231 players with Elo, 40 meeting the ranking threshold.

## Repo layout

```
dags/
  startgg_raw_to_s3.py      daily extract → S3 → Databricks raw tables
  dbt_build.py              asset-triggered dbt build
include/
  assets.py                 Airflow Asset shared by both DAGs
  startgg/
    client.py               GraphQL client: pagination, rate limits, retries
    queries.py              GraphQL queries
    discovery.py            find tournaments by game, region and date
    extract.py              pull one event; also runnable by hand
    bulk.py                 bulk pull to local disk for exploration
    storage.py              local and S3 storage behind one interface
    databricks_load.py      volume sync and COPY INTO statements
dbt/                        dbt project (dbt-databricks)
infra/aws/                  least-privilege IAM policy for the S3 writer
docs/screenshots/           images for this README
```

## Running it locally

Requires Docker, a start.gg API token, an S3 bucket and a Databricks workspace (Free Edition works).

1. Copy `.env.example` to `.env` and fill it in. It needs the start.gg token, AWS keys and bucket, and Databricks host, token and warehouse ID. `infra/aws/s3-raw-writer-policy.json` is the IAM policy for the AWS user.
2. Start the stack:
   ```
   docker compose up -d --build
   ```
   The Airflow UI is at http://localhost:8080.
3. Load a week of data. Each day becomes its own run, and `dbt_build` follows automatically:
   ```
   docker compose exec airflow-scheduler airflow backfill create --dag-id startgg_raw_to_s3 \
       --from-date 2026-11-01 --to-date 2026-11-07 --reprocess-behavior completed
   ```
4. Run dbt by hand if you want:
   ```
   docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt build"
   ```
5. Browse the dbt docs and lineage graph at http://localhost:8081:
   ```
   docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt docs generate && /opt/dbt-venv/bin/dbt docs serve --host 0.0.0.0 --port 8081 --no-browser"
   ```

## Next steps

- Export the marts to Google Sheets and build a Tableau Public dashboard.
- Exclude side brackets (amateur, redemption) by name, not just by event type.
- Backfill a full year of Georgia events.
