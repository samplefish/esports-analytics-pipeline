"""Shared pipeline code (start.gg client, S3/DuckDB loaders) imported by DAGs.

Keep logic here and keep DAG files thin: plain functions are easy to test without Airflow.
Mounted at /opt/airflow/include, and PYTHONPATH=/opt/airflow, so DAGs do `from include.x import y`.
"""
