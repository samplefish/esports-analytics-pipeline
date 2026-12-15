"""Smoke test: proves Airflow can run a task that writes to and reads from DuckDB.

Trigger it by hand from the UI. It has no schedule. Delete it once real DAGs exist.
"""

import os
from datetime import datetime

from airflow.sdk import dag, task  # Airflow 3's Task SDK: the stable API for DAG authors


@dag(
    schedule=None,  # manual trigger only
    start_date=datetime(2026, 1, 1),
    catchup=False,  # don't backfill a run for every interval since start_date
    tags=["smoke"],
)
def smoke_test_duckdb():
    @task
    def write_and_read_duckdb() -> dict:
        # Heavy imports go inside the task. The dag-processor re-parses this file
        # every 30s, and top-level imports would slow every parse.
        import duckdb

        path = os.environ["DUCKDB_PATH"]
        # "with" closes the connection, which releases DuckDB's single-writer file lock.
        with duckdb.connect(path) as con:
            con.execute("create schema if not exists smoke")
            con.execute(
                "create or replace table smoke.heartbeat as "
                "select now()::varchar as ran_at, version() as duckdb_version"
            )
            ran_at, version = con.execute("select * from smoke.heartbeat").fetchone()

        print(f"Wrote smoke.heartbeat to {path} at {ran_at} (DuckDB {version})")
        return {"ran_at": ran_at, "duckdb_version": version}  # return value is stored as an XCom

    write_and_read_duckdb()


smoke_test_duckdb()
