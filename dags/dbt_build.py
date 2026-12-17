"""Run `dbt build` (models + tests) whenever new raw start.gg data lands in Databricks.

Why a separate DAG instead of a last task in startgg_raw_to_s3:
- That DAG runs once per *day of data*. A 30-day backfill is 30 runs, and dbt rebuilds every
  model from all the data (Elo needs the full history), so 30 builds would give the same
  result as one.
- This DAG is scheduled on the STARTGG_RAW_TABLES asset instead. Each successful load records
  an asset event. batch_asset_events=True plus max_active_runs=1 means events that arrive
  while dbt is running wait, and the next run consumes all of them at once. So a backfill
  triggers a few builds, not one per day, and a normal day triggers exactly one.
  (Without batching, Airflow 3.4's default, every event gets its own run: tested, a 7-day
  backfill gave 7 back-to-back builds.)

The build waits for a free slot in the 1-slot "databricks_raw" pool, which the raw load also
uses, so it only ever reads days that are fully loaded.

You can also trigger it by hand from the UI (e.g. after editing a model).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from airflow.timetables.assets import AssetTriggeredTimetable

from include.assets import STARTGG_RAW_TABLES


@dag(
    dag_id="dbt_build",
    # Same as schedule=[STARTGG_RAW_TABLES], plus batching (see docstring).
    schedule=AssetTriggeredTimetable(STARTGG_RAW_TABLES, batch_asset_events=True),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,  # never two dbt builds at once: they'd replace the same tables
    # One retry for passing glitches (warehouse waking up, network). A failing dbt test will
    # fail again; that's intended, and the run turns red so you notice.
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["dbt", "databricks"],
)
def dbt_build():
    BashOperator(
        task_id="dbt_build",
        # dbt lives in its own virtualenv (see Dockerfile). DBT_PROJECT_DIR and DBT_PROFILES_DIR
        # come from docker-compose.yml, and the profile reads the DATABRICKS_* values from .env.
        # `build` runs models, tests and functions in dependency order and stops downstream
        # models when a test fails, so a bad staging table never feeds the marts.
        # A non-zero exit code (any error or failed test) fails the task.
        bash_command="/opt/dbt-venv/bin/dbt build --project-dir $DBT_PROJECT_DIR --profiles-dir $DBT_PROFILES_DIR",
        env={"DBT_USE_COLORS": "false"},  # plain text in the Airflow log instead of colour codes
        append_env=True,                  # keep the container's environment and add to it
        # Shares one slot with startgg_raw_to_s3's copy_into_raw_tables, so dbt never runs while a
        # day is halfway through being reloaded. Without it, a build that started during a
        # backfill failed relationship tests on a half-loaded day (seen in testing).
        pool="databricks_raw",
    )


dbt_build()
