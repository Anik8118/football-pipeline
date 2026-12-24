"""Airflow DAG for the Football Match Data Pipeline (Step 3).

Task flow (runs in order, each step only if the previous one succeeded):

    run_extract  ->  dbt_run  ->  dbt_test

    run_extract : python extract.py — pulls teams, matches, standings and
                  scorers from football-data.org into the raw.* tables
                  in PostgreSQL (idempotent upserts).
    dbt_run     : dbt run — builds staging views and the four mart tables
                  (mart_team_form, mart_league_table, mart_head_to_head,
                  mart_top_scorers) in the dbt_dev schema.
    dbt_test    : dbt test — runs the data-quality tests on staging and
                  marts; the run fails if any test fails.

Schedule
--------
Daily (``@daily``), not hourly. Football data only changes once a day in
practice: matches finish, standings and scorer tables move overnight.
An hourly schedule would burn the free football-data.org quota
(10 requests/minute) for no fresher data, and would re-run identical
dbt models all day. Daily at midnight UTC keeps the dashboard fresh
every morning with one cheap run.

Secrets
-------
Nothing is hardcoded here. The API key and database credentials come
from the environment (Airflow/Docker Compose passes them through from
the host ``.env`` file); the only fallback is the local-dev database
URL already used by ``config.py`` / ``docker-compose.yml``.
``FOOTBALL_DATA_API_KEY`` must be set or ``run_extract`` fails with
extract.py's clear "missing key" error — use ``python extract.py
--sample`` by hand to test without a key.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Project root inside the Airflow container (mounted from the repo root
# by docker-compose.yml). Override with PROJECT_DIR when running the
# DAG file outside Docker, e.g. for a local parse check.
PROJECT_DIR = os.environ.get("PROJECT_DIR", "/opt/airflow/project")

# Environment passed to every task. All values come from the host
# environment / .env — no secrets in this file.
TASK_ENV = {
    # Database: the warehouse. In Docker this is the `postgres` service;
    # locally it falls back to the same local-dev default as config.py.
    "DATABASE_URL": os.environ.get(
        "DATABASE_URL", "postgresql://football:football@postgres:5432/football_db"
    ),
    "FOOTBALL_DATA_API_KEY": os.environ.get("FOOTBALL_DATA_API_KEY", ""),
    "COMPETITION_CODE": os.environ.get("COMPETITION_CODE", "PL"),
    "SEASON": os.environ.get("SEASON", ""),
    # dbt connects to the same Postgres; DBT_HOST is `postgres` in
    # Docker and `localhost` on a dev machine (see dbt/profiles.yml).
    "DBT_HOST": os.environ.get("DBT_HOST", "postgres"),
    "DBT_USER": os.environ.get("DBT_USER", "football"),
    "DBT_PASSWORD": os.environ.get("DBT_PASSWORD", "football"),
}

DEFAULT_ARGS = {
    "owner": "anik",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    # If the API is rate-limited (429) extract.py already backs off and
    # retries internally; Airflow retries only cover a hard failure.
    "email_on_failure": False,
}

with DAG(
    dag_id="football_pipeline",
    description="Daily football ETL: extract from football-data.org, "
    "then dbt run + dbt test.",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 12, 10),
    catchup=False,
    tags=["football", "etl", "dbt"],
) as dag:
    run_extract = BashOperator(
        task_id="run_extract",
        bash_command=f"python {PROJECT_DIR}/extract.py",
        env=TASK_ENV,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && "
            "dbt run --profiles-dir . --project-dir ."
        ),
        env=TASK_ENV,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && "
            "dbt test --profiles-dir . --project-dir ."
        ),
        env=TASK_ENV,
    )

    run_extract >> dbt_run >> dbt_test
