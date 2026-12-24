"""Football Match Data Pipeline — Streamlit dashboard (Step 4).

Reads the dbt mart tables in PostgreSQL and shows:

- League table (recomputed from finished matches)
- Team form — last 5 matches (W/D/L)
- Top scorers
- Head-to-head comparison (pick any two teams)
- Recent results + upcoming fixtures

Run from the project root:

    streamlit run dashboard/app.py

Database connection comes from the ``DATABASE_URL`` environment variable
(or a local ``.env`` file), the same setting as ``config.py``. No secrets
are stored in this file. Works with the sample dataset loaded by
``python extract.py --sample`` — no API key needed for the demo.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import streamlit as st

# Allow `import config` when run as `streamlit run dashboard/app.py`
# from the project root (and also when run from inside dashboard/).
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import load_settings  # noqa: E402

st.set_page_config(page_title="Football Match Data Pipeline", layout="wide")

FORM_COLOURS = {"W": "#2e9e44", "D": "#8a8f98", "L": "#d64545"}


# ---------------------------------------------------------------------------
# Data access
# ---------------------------------------------------------------------------
def _connect():
    """Open a PostgreSQL connection from DATABASE_URL (env / .env)."""
    import psycopg2

    return psycopg2.connect(load_settings().database_url)


def _fetchall(sql: str, params: tuple = ()) -> list[dict]:
    from psycopg2.extras import RealDictCursor

    with _connect() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]


@st.cache_data(ttl=600)
def get_competitions() -> list[str]:
    rows = _fetchall(
        "SELECT DISTINCT competition_code FROM dbt_dev.mart_league_table "
        "ORDER BY competition_code"
    )
    return [r["competition_code"] for r in rows]


@st.cache_data(ttl=600)
def get_teams(competition: str) -> list[dict]:
    return _fetchall(
        "SELECT team_id, team_name FROM dbt_dev.mart_team_form "
        "WHERE team_id IN (SELECT team_id FROM dbt_dev.mart_league_table "
        "WHERE competition_code = %s) ORDER BY team_name",
        (competition,),
    )


@st.cache_data(ttl=600)
def get_league_table(competition: str) -> list[dict]:
    return _fetchall(
        "SELECT position, team_name, played, won, drawn, lost, "
        "goals_for, goals_against, goal_difference, points "
        "FROM dbt_dev.mart_league_table WHERE competition_code = %s "
        "ORDER BY position",
        (competition,),
    )


@st.cache_data(ttl=600)
def get_team_form(competition: str) -> list[dict]:
    return _fetchall(
        "SELECT team_name, matches_played, wins, draws, losses, "
        "goals_for, goals_against, points, form "
        "FROM dbt_dev.mart_team_form f "
        "WHERE f.team_id IN (SELECT team_id FROM dbt_dev.mart_league_table "
        "WHERE competition_code = %s) ORDER BY points DESC, goals_for DESC",
        (competition,),
    )


@st.cache_data(ttl=600)
def get_top_scorers(competition: str, limit: int = 10) -> list[dict]:
    return _fetchall(
        "SELECT scorer_rank, player_name, team_name, goals, assists, "
        "played_matches, goals_per_match "
        "FROM dbt_dev.mart_top_scorers WHERE competition_code = %s "
        "ORDER BY scorer_rank LIMIT %s",
        (competition, limit),
    )


@st.cache_data(ttl=600)
def get_head_to_head(team_a_id: int, team_b_id: int) -> dict | None:
    a_id, b_id = min(team_a_id, team_b_id), max(team_a_id, team_b_id)
    rows = _fetchall(
        "SELECT team_a_name, team_b_name, matches_played, team_a_wins, "
        "team_b_wins, draws, team_a_goals, team_b_goals "
        "FROM dbt_dev.mart_head_to_head "
        "WHERE team_a_id = %s AND team_b_id = %s",
        (a_id, b_id),
    )
    return rows[0] if rows else None


@st.cache_data(ttl=600)
def get_matches_between(team_a_id: int, team_b_id: int) -> list[dict]:
    return _fetchall(
        "SELECT m.utc_date, ht.team_name AS home_team, m.home_score, "
        "m.away_score, at.team_name AS away_team, m.status "
        "FROM dbt_dev.stg_matches m "
        "JOIN dbt_dev.stg_teams ht ON ht.team_id = m.home_team_id "
        "JOIN dbt_dev.stg_teams at ON at.team_id = m.away_team_id "
        "WHERE (m.home_team_id = %s AND m.away_team_id = %s) "
        "   OR (m.home_team_id = %s AND m.away_team_id = %s) "
        "ORDER BY m.utc_date DESC",
        (team_a_id, team_b_id, team_b_id, team_a_id),
    )


@st.cache_data(ttl=600)
def get_recent_results(competition: str, limit: int = 10) -> list[dict]:
    return _fetchall(
        "SELECT m.utc_date, ht.team_name AS home_team, m.home_score, "
        "m.away_score, at.team_name AS away_team, m.status "
        "FROM dbt_dev.stg_matches m "
        "JOIN dbt_dev.stg_teams ht ON ht.team_id = m.home_team_id "
        "JOIN dbt_dev.stg_teams at ON at.team_id = m.away_team_id "
        "WHERE m.competition_code = %s AND m.status = 'FINISHED' "
        "ORDER BY m.utc_date DESC LIMIT %s",
        (competition, limit),
    )


@st.cache_data(ttl=600)
def get_upcoming(competition: str, limit: int = 10) -> list[dict]:
    return _fetchall(
        "SELECT m.utc_date, ht.team_name AS home_team, "
        "at.team_name AS away_team, m.status "
        "FROM dbt_dev.stg_matches m "
        "JOIN dbt_dev.stg_teams ht ON ht.team_id = m.home_team_id "
        "JOIN dbt_dev.stg_teams at ON at.team_id = m.away_team_id "
        "WHERE m.competition_code = %s AND m.status <> 'FINISHED' "
        "ORDER BY m.utc_date ASC LIMIT %s",
        (competition, limit),
    )


# ---------------------------------------------------------------------------
# Presentation helpers
# ---------------------------------------------------------------------------
def form_badges(form: str | None) -> str:
    """Render a form string like 'W,W' as coloured W/D/L badges."""
    if not form:
        return "—"
    badges = "".join(
        f'<span style="display:inline-block;background:{FORM_COLOURS.get(r, "#888")};'
        f"color:white;font-weight:bold;border-radius:4px;padding:1px 7px;"
        f'margin-right:3px;">{r}</span>'
        for r in form.split(",")
        if r.strip()
    )
    return badges or "—"


def _fmt_date(value) -> str:
    return value.strftime("%d %b %Y %H:%M") if value is not None else "—"


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------
def main() -> None:
    st.title("⚽ Football Match Data Pipeline")
    st.caption(
        "Matches, league table, form and scorers from football-data.org — "
        "extracted to PostgreSQL, transformed with dbt, scheduled by Airflow."
    )

    try:
        competitions = get_competitions()
    except Exception as exc:  # noqa: BLE001 — show a friendly error, not a crash
        st.error(
            "Could not connect to PostgreSQL. Is it running? "
            "Start it with `docker compose up -d`, then load data with "
            "`python extract.py --sample` (no API key needed) and run dbt "
            "with `cd dbt && dbt build --profiles-dir .`.\n\n"
            f"Technical detail: {exc}"
        )
        return

    if not competitions:
        st.warning(
            "Connected, but no league data yet. Load data first: "
            "`python extract.py --sample`, then `cd dbt && dbt build --profiles-dir .`."
        )
        return

    competition = st.sidebar.selectbox("Competition", competitions)
    if st.sidebar.button("Refresh data"):
        st.cache_data.clear()

    teams = get_teams(competition)
    team_names = [t["team_name"] for t in teams]
    team_id_by_name = {t["team_name"]: t["team_id"] for t in teams}

    # --- League table ------------------------------------------------------
    st.header("League table")
    table = get_league_table(competition)
    if table:
        st.dataframe(table, width="stretch", hide_index=True)
    else:
        st.info("No finished matches yet for this competition.")

    # --- Team form ---------------------------------------------------------
    st.header("Team form — last 5 matches")
    form_rows = get_team_form(competition)
    if form_rows:
        st.markdown(
            "| Team | P | W | D | L | GF | GA | Pts | Form |\n"
            "|---|---:|---:|---:|---:|---:|---:|---:|---|\n"
            + "\n".join(
                f"| {r['team_name']} | {r['matches_played']} | {r['wins']} | "
                f"{r['draws']} | {r['losses']} | {r['goals_for']} | "
                f"{r['goals_against']} | {r['points']} | "
                f"{form_badges(r['form'])} |"
                for r in form_rows
            ),
            unsafe_allow_html=True,
        )
    else:
        st.info("No form data yet.")

    # --- Top scorers -------------------------------------------------------
    st.header("Top scorers")
    scorers = get_top_scorers(competition)
    if scorers:
        st.dataframe(scorers, width="stretch", hide_index=True)
    else:
        st.info("No scorer data yet.")

    # --- Head to head ------------------------------------------------------
    st.header("Head to head")
    if len(team_names) >= 2:
        col1, col2 = st.columns(2)
        with col1:
            team_a = st.selectbox("Team A", team_names, index=0, key="h2h_a")
        with col2:
            default_b = 1 if len(team_names) > 1 else 0
            team_b = st.selectbox(
                "Team B", team_names, index=default_b, key="h2h_b"
            )
        if team_a and team_b and team_a != team_b:
            h2h = get_head_to_head(team_id_by_name[team_a], team_id_by_name[team_b])
            if h2h:
                # Present wins from each selected team's perspective.
                a_is_first = h2h["team_a_name"] == team_a
                a_wins = h2h["team_a_wins"] if a_is_first else h2h["team_b_wins"]
                b_wins = h2h["team_b_wins"] if a_is_first else h2h["team_a_wins"]
                a_goals = h2h["team_a_goals"] if a_is_first else h2h["team_b_goals"]
                b_goals = h2h["team_b_goals"] if a_is_first else h2h["team_a_goals"]
                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Matches", h2h["matches_played"])
                m2.metric(f"{team_a} wins", a_wins)
                m3.metric("Draws", h2h["draws"])
                m4.metric(f"{team_b} wins", b_wins)
                st.write(f"Goals: {team_a} {a_goals} – {b_goals} {team_b}")
                past = get_matches_between(
                    team_id_by_name[team_a], team_id_by_name[team_b]
                )
                if past:
                    st.subheader("Meetings")
                    for m in past:
                        score = (
                            f"{m['home_score']} – {m['away_score']}"
                            if m["status"] == "FINISHED"
                            else m["status"]
                        )
                        st.write(
                            f"{_fmt_date(m['utc_date'])}: "
                            f"{m['home_team']} {score} {m['away_team']}"
                        )
            else:
                st.info(f"{team_a} and {team_b} have not played each other yet.")
        else:
            st.info("Pick two different teams to compare.")
    else:
        st.info("Need at least two teams for a head-to-head comparison.")

    # --- Recent results & upcoming -----------------------------------------
    st.header("Recent results")
    results = get_recent_results(competition)
    if results:
        for m in results:
            st.write(
                f"{_fmt_date(m['utc_date'])}: {m['home_team']} "
                f"{m['home_score']} – {m['away_score']} {m['away_team']}"
            )
    else:
        st.info("No finished matches yet.")

    st.header("Upcoming fixtures")
    upcoming = get_upcoming(competition)
    if upcoming:
        for m in upcoming:
            st.write(
                f"{_fmt_date(m['utc_date'])}: {m['home_team']} vs "
                f"{m['away_team']} ({m['status']})"
            )
    else:
        st.info("No upcoming fixtures loaded.")


if __name__ == "__main__":
    main()
