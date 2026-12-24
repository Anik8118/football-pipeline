# Football Match Data Pipeline

An end-to-end data engineering project: it collects football match results,
team info and league standings from the
[football-data.org](https://www.football-data.org/) API, loads them into
PostgreSQL, and (in later steps) transforms them with dbt, orchestrates
everything with Apache Airflow, and serves a dashboard.

This is the successor to the author's earlier
[Crypto Price ETL Pipeline](https://github.com/Anik8118/crypto-pipeline) —
same stack (Python, PostgreSQL, dbt, Airflow, Docker), a richer domain.

## Architecture (Steps 1–4 — complete)

```
football-data.org API ──► extract.py ──► PostgreSQL (raw schema)
                                            ├── raw.teams
                                            ├── raw.matches
                                            ├── raw.standings
                                            └── raw.scorers
                                                      │
                                                      ▼ dbt
                                            dbt_dev schema (staging views)
                                            ├── stg_teams / stg_matches
                                            ├── stg_standings / stg_scorers
                                                      │
                                                      ▼ dbt
                                            dbt_dev schema (mart tables)
                                            ├── mart_team_form
                                            ├── mart_league_table
                                            ├── mart_head_to_head
                                            └── mart_top_scorers
                                                      │
                                                      ▼ Streamlit
                                            dashboard/app.py (http://localhost:8501)
```

The daily run is orchestrated by Airflow (Step 3): the
`football_pipeline` DAG runs `run_extract → dbt_run → dbt_test`
once a day — see "Run with Airflow" below. The dashboard (Step 4)
reads the mart tables — see "Run the dashboard" below.

## Tech stack

Python 3.12, requests, psycopg2, PostgreSQL 16, dbt (dbt-postgres),
Apache Airflow 2.10 (LocalExecutor), Docker Compose.

## Data source

[football-data.org](https://www.football-data.org/) — free tier,
10 requests/minute, no credit card. Endpoints used:

- `GET /v4/competitions/{code}/teams`
- `GET /v4/competitions/{code}/matches`
- `GET /v4/competitions/{code}/standings`
- `GET /v4/competitions/{code}/scorers`

Competition codes: `PL` (Premier League), `PD` (La Liga), `BL1`
(Bundesliga), `SA` (Serie A), `FL1` (Ligue 1), `CL` (Champions League).

## How to run

### 1. Start PostgreSQL

```bash
docker compose up -d
```

### 2. Install dependencies

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3a. Test without an API key (sample mode)

Loads a small built-in dataset (Arsenal, Liverpool, Man City) through the
exact same code path as the live extract:

```bash
python extract.py --sample
```

### 3b. Live extract

Get a free token at https://www.football-data.org/, then:

```bash
cp .env.example .env   # then put your token in .env
python extract.py                    # Premier League, current season
python extract.py --competition PD --season 2024   # La Liga 2024/25
```

### 4. Check the data

```bash
psql "postgresql://football:football@localhost:5432/football_db" \
  -c "SELECT count(*) FROM raw.matches;"
```

### 5. Run dbt (transform raw → marts)

```bash
cd dbt
../.venv/bin/dbt build --profiles-dir .   # run models + tests
# or separately:
../.venv/bin/dbt run --profiles-dir .     # build staging views + mart tables
../.venv/bin/dbt test --profiles-dir .    # run the data tests
```

dbt connects to the same local PostgreSQL (`football_db`) and builds
into the `dbt_dev` schema. `--profiles-dir .` points dbt at the
project's own `profiles.yml` (local dev credentials only, matching
`docker-compose.yml`). `dbt build` is the normal command: it runs the
models and then the tests, and fails if any test fails.

## Raw tables

| Table | Key | Notes |
| --- | --- | --- |
| `raw.teams` | `team_id` | Team details + full API payload (`JSONB`) |
| `raw.matches` | `match_id` | Date (UTC), status, score, winner + payload |
| `raw.standings` | competition, season, stage, type, position | Points, W/D/L, goals, form + payload |
| `raw.scorers` | competition, season, player_id | Goals, assists, played matches + payload |

## dbt models (`dbt_dev` schema)

| Model | Type | What it does |
| --- | --- | --- |
| `stg_teams`, `stg_matches`, `stg_standings`, `stg_scorers` | view | Clean renames/casts over `raw.*` (unique + not_null tests on keys) |
| `mart_team_form` | table | Last-5-matches form per team, computed from finished matches (W/D/L, goals, points, `form` string like `W,W,D,W,W`, most recent last) — never copied from `raw.standings.form` |
| `mart_league_table` | table | League table recomputed from finished matches (played, W/D/L, goals, goal difference, points, `position` by rank) — cross-checkable against `raw.standings` |
| `mart_head_to_head` | table | Per pair of teams: matches played, wins each way, draws, goals each way |
| `mart_top_scorers` | table | Top scorers per competition/season, ranked by goals then assists |

Sample-mode check (2 finished matches: Arsenal 2–1 Liverpool,
Man City 0–3 Arsenal; 1 scheduled match ignored): Arsenal tops the
recomputed table with 2 wins, 6 points, form `W,W`; top scorer is
Mohamed Salah with 11 goals.

Loads are **idempotent**: every row is upserted with
`ON CONFLICT ... DO UPDATE`, so re-running never duplicates rows — it
refreshes scores and standings as matches progress. All timestamps are
stored in UTC.

## Run with Airflow (Step 3 — scheduled daily run)

The DAG is `football_pipeline` (`airflow/dags/football_pipeline_dag.py`):

```
run_extract  →  dbt_run  →  dbt_test
```

- `run_extract` — `python extract.py` (live API; needs `FOOTBALL_DATA_API_KEY`)
- `dbt_run` — `dbt run` (staging views + mart tables)
- `dbt_test` — `dbt test` (data-quality tests; the run fails if a test fails)

**Schedule: daily (`@daily`), not hourly.** Football data only changes
once a day in practice — matches finish and standings move overnight —
so a daily run keeps the dashboard fresh every morning while using just
one slice of the free API quota (10 requests/minute). Each task retries
twice, 5 minutes apart, if it fails.

```bash
cp .env.example .env   # put your football-data.org token in .env
docker compose up -d   # postgres + airflow-init + webserver + scheduler
```

Then open http://localhost:8080 (local-dev login `admin` / `admin`),
unpause the `football_pipeline` DAG, and it runs daily. Or trigger /
test a run by hand:

```bash
docker compose exec airflow-scheduler airflow dags trigger football_pipeline
docker compose exec airflow-scheduler airflow dags test football_pipeline 2026-12-10
docker compose logs -f airflow-scheduler   # watch the run
```

No secrets are in the DAG: the API key and DB credentials come from
the environment (`.env` → Compose → tasks). Without a key,
`run_extract` fails with extract.py's clear "missing key" message —
test without a key using `python extract.py --sample` instead.

## Run the dashboard (Step 4 — Streamlit)

The dashboard reads the dbt mart tables from PostgreSQL and shows:

- **League table** — recomputed from finished matches (position, P, W, D, L, GF, GA, GD, points)
- **Team form** — last 5 matches per team, with coloured W/D/L badges
- **Top scorers** — ranked by goals, then assists (with goals per match)
- **Head to head** — pick any two teams: matches played, wins each way, draws, goals, plus their past meetings
- **Recent results & upcoming fixtures** — finished matches and scheduled games

```bash
# from the project root, with PostgreSQL running and data loaded
pip install -r requirements.txt   # includes streamlit (step 4)
streamlit run dashboard/app.py
```

Then open http://localhost:8501. The sidebar lets you pick the
competition and refresh the data (queries are cached for 10 minutes).

It works with the sample dataset — no API key needed for the demo:

```bash
python extract.py --sample
cd dbt && ../.venv/bin/dbt build --profiles-dir . && cd ..
streamlit run dashboard/app.py
```

Sample-mode check: league table shows Arsenal top (2 wins, 6 points),
form `W,W`; top scorer is Mohamed Salah with 11 goals; head-to-head
Arsenal–Liverpool shows 1 match, Arsenal 2–1 Liverpool.

## Project structure

```
extract.py            Step 1: API client + loader (sample mode included)
config.py             Settings from env / .env (no secrets in code)
requirements.txt      Includes dbt-postgres (step 2) and streamlit (step 4)
.env.example          Placeholder values only — copy to .env
docker-compose.yml    PostgreSQL 16 + Airflow 2.10 (webserver, scheduler, init)
dbt/
  dbt_project.yml     dbt project: staging views, mart tables
  profiles.yml        Local Postgres profile (dev credentials only; DBT_HOST env for Docker)
  models/staging/     stg_teams, stg_matches, stg_standings, stg_scorers + sources.yml
  models/marts/       mart_team_form, mart_league_table, mart_head_to_head, mart_top_scorers
airflow/
  dags/football_pipeline_dag.py   DAG: run_extract → dbt_run → dbt_test, daily
  Dockerfile          apache/airflow:2.10.5 + dbt-postgres
  entrypoint.sh       airflow-init: create metadata DB, migrate, admin user
  requirements-airflow.txt  dbt-postgres for the Airflow image
dashboard/
  app.py              Step 4: Streamlit dashboard (league table, form,
                      top scorers, head-to-head, recent results, fixtures)
```

## Roadmap

- [x] Step 1 — Extract to raw PostgreSQL tables (+ sample mode)
- [x] Step 2 — dbt models: staging, team form, top scorers, head-to-head (verified: `dbt build` 32/32 pass, sample marts correct)
- [x] Step 3 — Airflow DAG: `football_pipeline`, daily, run_extract → dbt_run → dbt_test (verified: DAG parses, task chain correct; extract --sample + `dbt build` 32/32 pass locally. Full Docker run not verified here — no Docker in this VM; run `docker compose up -d` on a machine with Docker.)
- [x] Step 4 — Streamlit dashboard: league table, form, scorers, head-to-head, recent results, fixtures (verified: app runs headless via Streamlit AppTest with sample data — no exceptions; every section returns rows. `streamlit run dashboard/app.py`, http://localhost:8501.)

**Project complete.** All four steps are built and verified as far as
this VM allows: the full Docker stack (Airflow + dashboard in
containers) still needs Docker on the user's machine, and live data
needs a free football-data.org API key in `.env`.
