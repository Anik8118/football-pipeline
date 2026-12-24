# Airflow image for the Football Match Data Pipeline (Step 3).
# Based on the official image; adds only dbt (dbt-postgres), which the
# DAG's dbt_run / dbt_test tasks need. extract.py's own dependencies
# (requests, psycopg2, python-dotenv) are already in the Airflow image.
FROM apache/airflow:2.10.5

USER airflow
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt
