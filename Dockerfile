# Official Airflow image plus this project's Python packages.
# Pin the exact version so rebuilds are reproducible. Bump it on purpose, not by accident.
FROM apache/airflow:3.4.1-python3.12

COPY requirements.txt /requirements.txt

# Pinning apache-airflow in the same pip command stops pip from upgrading or downgrading
# Airflow itself to satisfy some other package (AIRFLOW_VERSION is set by the base image).
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# dbt gets its own virtualenv: dbt and Airflow pin conflicting versions of shared libraries,
# so installing both into one environment breaks one of them. Tasks and you call it as
# /opt/dbt-venv/bin/dbt. /opt is root-owned, hence the brief switch to root to create the folder.
ARG DBT_DATABRICKS_VERSION=1.13.1
USER root
RUN mkdir /opt/dbt-venv && chown airflow: /opt/dbt-venv
USER airflow
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-databricks==${DBT_DATABRICKS_VERSION}"
