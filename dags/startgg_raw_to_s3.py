"""start.gg -> S3 raw JSON -> Databricks volume -> raw Delta tables, one date partition per run.

Each run covers one UTC day (its "data interval"): it finds that day's tournaments for the
game and region in `params`, pulls every matching completed event, and writes raw JSON to

    s3://$S3_BUCKET/raw/startgg/tournament_date=YYYY-MM-DD/...

then copies that partition to /Volumes/workspace/raw/landing/startgg/... and loads it into
workspace.raw.startgg_* Delta tables with COPY INTO (see include/startgg/databricks_load.py).

Why re-running is safe (idempotent):
  1. Keys are deterministic (date / tournament / event id, no run timestamp). Pulling again
     overwrites the same objects instead of adding copies.
  2. `finalize` then deletes anything in that date's partition the run didn't write, e.g. an
     event that was deleted on start.gg. So after any successful run, the partition matches
     start.gg exactly, however many times it ran before.
  3. `finalize` only runs if every extract succeeded, so a half-failed run never deletes good data.
  4. The Databricks steps mirror this: the volume copy overwrites the same paths and deletes
     extras, and each raw table's rows for the day are replaced, never appended twice.

Backfill a date range (each day becomes its own run):
    docker compose exec airflow-scheduler airflow backfill create --dag-id startgg_raw_to_s3 \\
        --from-date 2026-11-01 --to-date 2026-11-07 --reprocess-behavior completed
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import Param, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from include.assets import STARTGG_RAW_TABLES

# Defined in docker-compose.yml as AIRFLOW_CONN_DATABRICKS_DEFAULT, built from the DATABRICKS_* values in .env.
DATABRICKS_CONN_ID = "databricks_default"


def _make_storage(kind: str):
    """Build the storage backend. Imports live inside so the dag-processor's 30s re-parse stays fast."""
    if kind == "local":
        from pathlib import Path
        from include.startgg.storage import LocalStorage
        return LocalStorage(Path(os.environ["LOCAL_RAW_DIR"]))

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from include.startgg.storage import S3Storage
    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        raise ValueError("S3_BUCKET is not set in .env (or run with storage=local)")
    # The hook reads the "aws_default" Airflow connection (defined in docker-compose.yml).
    # Switching credentials later (say, to an IAM role) means editing the connection, not this code.
    return S3Storage(S3Hook(aws_conn_id="aws_default").get_conn(), bucket, prefix="raw")


def _filter(params: dict):
    from include.startgg.discovery import EventFilter
    return EventFilter(
        videogame_id=params["videogame_id"],
        state=params["state"] or None,
        min_entrants=params["min_entrants"],
    )


@dag(
    dag_id="startgg_raw_to_s3",
    # In Airflow 3, a plain "@daily" schedule gives each run a single point in time, not a
    # range. CronDataIntervalTimetable gives each run a [start, end) day instead, and that
    # day is the partition the run owns. Backfilling then means "one run per day".
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,  # enabling the DAG won't auto-run every day since Jan 1; use backfill on purpose
    max_active_runs=3,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={
        "storage": Param("s3", enum=["s3", "local"], description="local = write to data/raw instead of S3"),
        "state": Param("GA", type=["null", "string"], description="US state code; empty for all states"),
        "min_entrants": Param(8, type="integer", minimum=1),
        "videogame_id": Param(1386, type="integer", description="1386 = Smash Ultimate"),
    },
    tags=["startgg", "raw", "s3", "databricks"],
)
def startgg_raw_to_s3():
    # Tournaments are often still running when their day ends (evening weeklies, two-day
    # events), and only COMPLETED events are pulled. So each run waits until 2 days after
    # its day ends. "reschedule" mode frees the worker slot between checks.
    # Backfills of past dates pass straight through.
    wait_for_results = TimeDeltaSensor(
        task_id="wait_for_results",
        delta=timedelta(days=2),
        mode="reschedule",
        poke_interval=timedelta(hours=1),
        timeout=timedelta(days=3),
    )

    @task
    def discover_day(data_interval_start=None, data_interval_end=None, params=None) -> dict:
        """Find the day's tournaments and decide which events to pull. Returns a small plan (an XCom)."""
        from include.startgg.client import StartGGClient
        from include.startgg.discovery import discover, plan

        flt = _filter(params)
        tournaments = discover(StartGGClient(), data_interval_start, data_interval_end, flt)
        to_pull, not_completed = plan(tournaments, flt)
        for nc in not_completed:
            print(f"Not completed on start.gg, left out: {nc}")
        return {"to_pull": to_pull, "not_completed": not_completed}

    @task
    def tournaments_of(day_plan: dict) -> list[dict]:
        return day_plan["to_pull"]

    # Dynamic task mapping: one extract task instance per tournament, created at runtime.
    # Each instance shows up in the UI and retries on its own. max_active_tis_per_dag=1
    # runs them one at a time, across all runs of this DAG, because they share one start.gg
    # token and its rate limit.
    @task(max_active_tis_per_dag=1, retries=3)
    def extract(tournament: dict, params=None) -> list[str]:
        from include.startgg.client import StartGGClient
        from include.startgg.extract import extract_tournament

        return extract_tournament(
            StartGGClient(), tournament["slug"], _make_storage(params["storage"]),
            [e["id"] for e in tournament["events"]],
        )

    # none_failed: also run when there was nothing to extract (mapped over an empty list, so
    # the extracts are "skipped"). Then the manifest still gets written and stale files cleared.
    # It does NOT run if any extract failed.
    @task(trigger_rule="none_failed")
    def finalize(written, day_plan: dict, data_interval_start=None, run_id=None, params=None) -> dict:
        from include.startgg.storage import finalize_partition

        keys = [k for keys in (written or []) for k in keys]
        day = data_interval_start.date()
        storage = _make_storage(params["storage"])
        manifest = {
            "tournament_date": day.isoformat(),
            "airflow_run_id": run_id,
            "finalized_at": datetime.now(timezone.utc).isoformat(),
            "filters": _filter(params).as_dict(),
            "tournaments": day_plan["to_pull"],
            "not_completed": day_plan["not_completed"],
        }
        stale = finalize_partition(storage, day, keys, manifest)
        print(f"{day}: {len(keys)} files written, {len(stale)} stale files deleted: {stale}")
        return {"files": len(keys), "deleted_stale": len(stale)}

    # Default trigger rule (all_success): only runs once finalize has made the raw partition
    # complete and correct, so the volume never gets a half-written day.
    @task
    def copy_to_volume(finalized: dict, data_interval_start=None, params=None) -> dict:
        """Copy this run's partition from the raw store into the Databricks volume (mirror it)."""
        from include.startgg.databricks_load import sync_partition, target_from_env, workspace_client

        day = data_interval_start.date()
        target = target_from_env()
        # Reads from wherever this run wrote: S3 normally, data/raw for storage=local test runs.
        keys, stale = sync_partition(_make_storage(params["storage"]),
                                     workspace_client(DATABRICKS_CONN_ID), target, day)
        print(f"{day}: copied {len(keys)} files to {target.volume_path}, deleted {len(stale)} stale: {stale}")
        # Passed on via XCom so the next task loads exactly these files (small: a list of paths).
        return {"day": day.isoformat(), "keys": keys}

    # outlets: when this task succeeds, Airflow records an update to the asset, which is what
    # starts the dbt_build DAG. dbt isn't a task in this DAG because this DAG runs once per
    # day of data (a 30-day backfill = 30 runs), and rebuilding all the marts 30 times would
    # be wasted warehouse time; see dags/dbt_build.py.
    # pool: one slot shared with the dbt_build task (created in docker-compose.yml's airflow-init).
    # This load deletes a day's rows and then reloads them, table by table; dbt reading in between
    # would see half a day. Sharing a 1-slot pool means a load and a dbt build never overlap.
    @task(outlets=[STARTGG_RAW_TABLES], pool="databricks_raw")
    def copy_into_raw_tables(synced: dict) -> dict:
        """Replace the day's rows in each raw Delta table with the files now in the volume."""
        from datetime import date

        from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
        from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
        from include.startgg.databricks_load import load_statements, target_from_env

        # A hook inside @task rather than DatabricksSqlOperator: the SQL depends on the previous
        # task's output (the file list), which is plain Python here and awkward in a template.
        # The hook runs on the SQL warehouse named by http_path in the connection.
        hook = DatabricksSqlHook(databricks_conn_id=DATABRICKS_CONN_ID)
        stmts = load_statements(target_from_env(), date.fromisoformat(synced["day"]), synced["keys"])
        results = hook.run(stmts, handler=fetch_all_handler, return_last=False)

        loaded = 0
        for sql, rows in zip(stmts, results):
            if sql.startswith("COPY INTO"):
                inserted = rows[0].num_inserted_rows
                loaded += inserted
                print(f"{sql.split()[2]}: {inserted} rows")
        print(f"{synced['day']}: loaded {loaded} rows from {len(synced['keys'])} files")
        return {"rows_loaded": loaded}

    day_plan = discover_day()
    wait_for_results >> day_plan
    written = extract.expand(tournament=tournaments_of(day_plan))
    finalized = finalize(written, day_plan)
    copy_into_raw_tables(copy_to_volume(finalized))


startgg_raw_to_s3()
