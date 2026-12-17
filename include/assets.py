"""Airflow Assets shared between DAGs.

An Asset is a named piece of data. A task that lists it in `outlets` records an "asset event"
each time it succeeds; a DAG with `schedule=[asset]` runs when such events arrive. That lets
one DAG start another based on data, instead of guessing with clock times.
"""

from airflow.sdk import Asset

# Updated by startgg_raw_to_s3's copy_into_raw_tables; consumed by the dbt_build DAG.
# Name only, no URI: a databricks:// URI must name a single catalog.schema.table, and this
# asset stands for the four workspace.raw.startgg_* tables together.
STARTGG_RAW_TABLES = Asset(name="startgg_raw_tables")
