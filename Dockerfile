# Official Airflow image plus this project's Python packages.
# Pin the exact version so rebuilds are reproducible. Bump it on purpose, not by accident.
FROM apache/airflow:3.4.1-python3.12

COPY requirements.txt /requirements.txt

# Pinning apache-airflow in the same pip command stops pip from upgrading or downgrading
# Airflow itself to satisfy some other package (AIRFLOW_VERSION is set by the base image).
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# Later: dbt goes into its own virtualenv in this image (dbt and Airflow pin conflicting
# versions of shared libraries), and DAGs call it at /opt/dbt-venv/bin/dbt.
