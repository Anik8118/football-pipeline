#!/usr/bin/env bash
# One-shot init for Airflow (runs as the `airflow-init` service).
# 1. Wait for the `postgres` service.
# 2. Create the `airflow` metadata database if it does not exist yet
#    (the warehouse database `football_db` is created by the postgres
#    image itself; the metadata DB is separate).
# 3. `airflow db migrate` — create/upgrade the metadata tables.
# 4. Create a local-dev admin user (admin/admin) if missing.
# Local-dev credentials only — never use this setup in production.
set -euo pipefail

echo "Waiting for Postgres..."
until python -c "import psycopg2; psycopg2.connect('postgresql://football:football@postgres:5432/postgres').close()" 2>/dev/null; do
  sleep 2
done

python - <<'PY'
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

conn = psycopg2.connect("postgresql://football:football@postgres:5432/postgres")
conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
with conn.cursor() as cur:
    cur.execute("SELECT 1 FROM pg_database WHERE datname = 'airflow'")
    if cur.fetchone() is None:
        cur.execute("CREATE DATABASE airflow")
        print("Created database 'airflow'.")
    else:
        print("Database 'airflow' already exists.")
conn.close()
PY

airflow db migrate

airflow users create \
  --username admin \
  --password admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com || echo "Admin user already exists."

echo "Airflow init complete."
