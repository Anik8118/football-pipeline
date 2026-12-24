"""Step 1 — Extract football data into PostgreSQL raw tables.

Sources (football-data.org, free tier, API v4):
    GET /competitions/{code}/teams      -> raw.teams
    GET /competitions/{code}/matches   -> raw.matches
    GET /competitions/{code}/standings -> raw.standings
    GET /competitions/{code}/scorers   -> raw.scorers

Loads are idempotent: every row carries its natural key and is upserted
with ``ON CONFLICT ... DO UPDATE``, so re-running an extract never
duplicates rows — it only refreshes scores/standings as matches progress.
All timestamps are stored in UTC (``TIMESTAMPTZ``).

Usage:
    # Test the whole load path without an API key (built-in sample data):
    python extract.py --sample

    # Live extract (needs FOOTBALL_DATA_API_KEY in .env or the environment):
    python extract.py
    python extract.py --competition PD --season 2024

    # Point at a different database:
    python extract.py --sample --database-url postgresql://user:pass@localhost:5432/db
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from typing import Any

import psycopg2
import psycopg2.extras
import requests

from config import Settings, load_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("extract")

# ---------------------------------------------------------------------------
# Sample data (so the pipeline can be tested end-to-end without an API key)
# ---------------------------------------------------------------------------
SAMPLE_TEAMS: list[dict[str, Any]] = [
    {
        "id": 57,
        "name": "Arsenal FC",
        "shortName": "Arsenal",
        "tla": "ARS",
        "crest": "https://crests.football-data.org/57.png",
        "founded": 1886,
        "venue": "Emirates Stadium",
        "area": {"name": "England"},
    },
    {
        "id": 64,
        "name": "Liverpool FC",
        "shortName": "Liverpool",
        "tla": "LIV",
        "crest": "https://crests.football-data.org/64.png",
        "founded": 1892,
        "venue": "Anfield",
        "area": {"name": "England"},
    },
    {
        "id": 65,
        "name": "Manchester City FC",
        "shortName": "Man City",
        "tla": "MCI",
        "crest": "https://crests.football-data.org/65.png",
        "founded": 1880,
        "venue": "Etihad Stadium",
        "area": {"name": "England"},
    },
]

SAMPLE_MATCHES: list[dict[str, Any]] = [
    {
        "id": 1001,
        "utcDate": "2026-12-06T17:30:00Z",
        "status": "FINISHED",
        "matchday": 15,
        "stage": "REGULAR_SEASON",
        "homeTeam": {"id": 57, "name": "Arsenal FC"},
        "awayTeam": {"id": 64, "name": "Liverpool FC"},
        "score": {
            "winner": "HOME_TEAM",
            "fullTime": {"home": 2, "away": 1},
        },
    },
    {
        "id": 1002,
        "utcDate": "2026-12-07T20:00:00Z",
        "status": "FINISHED",
        "matchday": 15,
        "stage": "REGULAR_SEASON",
        "homeTeam": {"id": 65, "name": "Manchester City FC"},
        "awayTeam": {"id": 57, "name": "Arsenal FC"},
        "score": {
            "winner": "AWAY_TEAM",
            "fullTime": {"home": 0, "away": 3},
        },
    },
    {
        "id": 1003,
        "utcDate": "2026-12-13T16:30:00Z",
        "status": "SCHEDULED",
        "matchday": 16,
        "stage": "REGULAR_SEASON",
        "homeTeam": {"id": 64, "name": "Liverpool FC"},
        "awayTeam": {"id": 65, "name": "Manchester City FC"},
        "score": {"winner": None, "fullTime": {"home": None, "away": None}},
    },
]

SAMPLE_STANDINGS: list[dict[str, Any]] = [
    {
        "stage": "REGULAR_SEASON",
        "type": "TOTAL",
        "table": [
            {
                "position": 1,
                "team": {"id": 57, "name": "Arsenal FC"},
                "playedGames": 15,
                "won": 11,
                "draw": 3,
                "lost": 1,
                "points": 36,
                "goalsFor": 32,
                "goalsAgainst": 12,
                "goalDifference": 20,
                "form": "W,W,D,W,W",
            },
            {
                "position": 2,
                "team": {"id": 64, "name": "Liverpool FC"},
                "playedGames": 15,
                "won": 10,
                "draw": 3,
                "lost": 2,
                "points": 33,
                "goalsFor": 29,
                "goalsAgainst": 15,
                "goalDifference": 14,
                "form": "W,D,W,L,W",
            },
            {
                "position": 3,
                "team": {"id": 65, "name": "Manchester City FC"},
                "playedGames": 15,
                "won": 9,
                "draw": 4,
                "lost": 2,
                "points": 31,
                "goalsFor": 30,
                "goalsAgainst": 16,
                "goalDifference": 14,
                "form": "D,W,W,D,W",
            },
        ],
    }
]

SAMPLE_SCORERS: list[dict[str, Any]] = [
    {
        "player": {"id": 742, "name": "Mohamed Salah", "position": "Offence"},
        "team": {"id": 64, "name": "Liverpool FC"},
        "playedMatches": 15,
        "goals": 11,
        "assists": 5,
        "penalties": 2,
    },
    {
        "player": {"id": 318, "name": "Erling Haaland", "position": "Offence"},
        "team": {"id": 65, "name": "Manchester City FC"},
        "playedMatches": 15,
        "goals": 10,
        "assists": 2,
        "penalties": 1,
    },
    {
        "player": {"id": 7426, "name": "Bukayo Saka", "position": "Offence"},
        "team": {"id": 57, "name": "Arsenal FC"},
        "playedMatches": 15,
        "goals": 9,
        "assists": 6,
        "penalties": 0,
    },
    {
        "player": {"id": 8212, "name": "Cody Gakpo", "position": "Offence"},
        "team": {"id": 64, "name": "Liverpool FC"},
        "playedMatches": 14,
        "goals": 7,
        "assists": 3,
        "penalties": 0,
    },
    {
        "player": {"id": 7429, "name": "Martin Ødegaard", "position": "Midfield"},
        "team": {"id": 57, "name": "Arsenal FC"},
        "playedMatches": 14,
        "goals": 5,
        "assists": 7,
        "penalties": 0,
    },
]


# ---------------------------------------------------------------------------
# API client
# ---------------------------------------------------------------------------
class FootballDataClient:
    """Thin client for the football-data.org v4 API."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.session = requests.Session()
        self.session.headers.update(
            {"X-Auth-Token": settings.require_api_key()}
        )

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """GET with retries on rate limits (429) and transient 5xx errors."""
        url = f"{self.settings.api_base_url}{path}"
        last_error: Exception | None = None
        for attempt in range(1, self.settings.max_retries + 1):
            try:
                response = self.session.get(
                    url, params=params, timeout=self.settings.request_timeout_seconds
                )
            except requests.RequestException as exc:
                last_error = exc
                logger.warning("Request failed (attempt %d/%d): %s", attempt, self.settings.max_retries, exc)
                time.sleep(2**attempt)
                continue

            if response.status_code == 429:
                wait = int(response.headers.get("Retry-After", 60))
                logger.warning("Rate limited (429). Waiting %ds before retry...", wait)
                time.sleep(wait)
                last_error = RuntimeError("Rate limited by football-data.org (HTTP 429)")
                continue
            if response.status_code in (401, 403):
                raise RuntimeError(
                    f"API authentication failed (HTTP {response.status_code}). "
                    "Your FOOTBALL_DATA_API_KEY is missing, invalid or expired. "
                    "Get a new free token at https://www.football-data.org/"
                )
            if response.status_code == 404:
                raise RuntimeError(
                    f"Not found (HTTP 404) for {url}. Check the competition code "
                    f"({self.settings.competition_code}) and season."
                )
            if response.status_code >= 500:
                logger.warning(
                    "Server error (HTTP %d, attempt %d/%d), retrying...",
                    response.status_code, attempt, self.settings.max_retries,
                )
                last_error = RuntimeError(f"API server error: HTTP {response.status_code}")
                time.sleep(2**attempt)
                continue

            response.raise_for_status()
            return response.json()

        raise RuntimeError(f"API request failed after {self.settings.max_retries} attempts: {last_error}")

    def fetch_teams(self) -> list[dict[str, Any]]:
        data = self.get(f"/competitions/{self.settings.competition_code}/teams")
        return data.get("teams", [])

    def fetch_matches(self) -> list[dict[str, Any]]:
        params = {"season": self.settings.season} if self.settings.season else None
        data = self.get(
            f"/competitions/{self.settings.competition_code}/matches", params=params
        )
        return data.get("matches", [])

    def fetch_standings(self) -> list[dict[str, Any]]:
        params = {"season": self.settings.season} if self.settings.season else None
        data = self.get(
            f"/competitions/{self.settings.competition_code}/standings", params=params
        )
        return data.get("standings", [])

    def fetch_scorers(self) -> list[dict[str, Any]]:
        params = {"season": self.settings.season} if self.settings.season else None
        data = self.get(
            f"/competitions/{self.settings.competition_code}/scorers", params=params
        )
        return data.get("scorers", [])


# ---------------------------------------------------------------------------
# Database — raw tables + idempotent upserts
# ---------------------------------------------------------------------------
DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.teams (
    team_id     INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    short_name  TEXT,
    tla         TEXT,
    crest       TEXT,
    founded     INTEGER,
    venue       TEXT,
    area_name   TEXT,
    payload     JSONB NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.matches (
    match_id        INTEGER PRIMARY KEY,
    competition_code TEXT NOT NULL,
    season          INTEGER,
    utc_date        TIMESTAMPTZ,
    status          TEXT,
    matchday        INTEGER,
    stage           TEXT,
    home_team_id    INTEGER REFERENCES raw.teams (team_id),
    away_team_id    INTEGER REFERENCES raw.teams (team_id),
    home_score      INTEGER,
    away_score      INTEGER,
    winner          TEXT,
    payload         JSONB NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.standings (
    competition_code TEXT NOT NULL,
    season           INTEGER,
    stage            TEXT NOT NULL,
    type             TEXT NOT NULL,
    position         INTEGER NOT NULL,
    team_id          INTEGER REFERENCES raw.teams (team_id),
    played_games     INTEGER,
    won              INTEGER,
    draw             INTEGER,
    lost             INTEGER,
    points           INTEGER,
    goals_for        INTEGER,
    goals_against    INTEGER,
    goal_difference  INTEGER,
    form             TEXT,
    payload          JSONB NOT NULL,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (competition_code, season, stage, type, position)
);

CREATE TABLE IF NOT EXISTS raw.scorers (
    competition_code TEXT NOT NULL,
    season           INTEGER,
    player_id        INTEGER NOT NULL,
    player_name      TEXT NOT NULL,
    team_id          INTEGER REFERENCES raw.teams (team_id),
    goals            INTEGER,
    assists          INTEGER,
    played_matches   INTEGER,
    payload          JSONB NOT NULL,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (competition_code, season, player_id)
);
"""

UPSERT_TEAM = """
INSERT INTO raw.teams
    (team_id, name, short_name, tla, crest, founded, venue, area_name, payload)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (team_id) DO UPDATE SET
    name = EXCLUDED.name, short_name = EXCLUDED.short_name,
    tla = EXCLUDED.tla, crest = EXCLUDED.crest,
    founded = EXCLUDED.founded, venue = EXCLUDED.venue,
    area_name = EXCLUDED.area_name, payload = EXCLUDED.payload,
    loaded_at = now()
"""

UPSERT_MATCH = """
INSERT INTO raw.matches
    (match_id, competition_code, season, utc_date, status, matchday, stage,
     home_team_id, away_team_id, home_score, away_score, winner, payload)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (match_id) DO UPDATE SET
    competition_code = EXCLUDED.competition_code, season = EXCLUDED.season,
    utc_date = EXCLUDED.utc_date, status = EXCLUDED.status,
    matchday = EXCLUDED.matchday, stage = EXCLUDED.stage,
    home_team_id = EXCLUDED.home_team_id, away_team_id = EXCLUDED.away_team_id,
    home_score = EXCLUDED.home_score, away_score = EXCLUDED.away_score,
    winner = EXCLUDED.winner, payload = EXCLUDED.payload, loaded_at = now()
"""

UPSERT_STANDING = """
INSERT INTO raw.standings
    (competition_code, season, stage, type, position, team_id, played_games,
     won, draw, lost, points, goals_for, goals_against, goal_difference,
     form, payload)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (competition_code, season, stage, type, position) DO UPDATE SET
    team_id = EXCLUDED.team_id, played_games = EXCLUDED.played_games,
    won = EXCLUDED.won, draw = EXCLUDED.draw, lost = EXCLUDED.lost,
    points = EXCLUDED.points, goals_for = EXCLUDED.goals_for,
    goals_against = EXCLUDED.goals_against,
    goal_difference = EXCLUDED.goal_difference, form = EXCLUDED.form,
    payload = EXCLUDED.payload, loaded_at = now()
"""


UPSERT_SCORER = """
INSERT INTO raw.scorers
    (competition_code, season, player_id, player_name, team_id, goals,
     assists, played_matches, payload)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (competition_code, season, player_id) DO UPDATE SET
    player_name = EXCLUDED.player_name, team_id = EXCLUDED.team_id,
    goals = EXCLUDED.goals, assists = EXCLUDED.assists,
    played_matches = EXCLUDED.played_matches, payload = EXCLUDED.payload,
    loaded_at = now()
"""


def parse_utc(value: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp (e.g. '2026-12-06T17:30:00Z') to UTC."""
    if not value:
        return None
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc)


def load_teams(cur: Any, teams: list[dict[str, Any]]) -> int:
    for team in teams:
        cur.execute(
            UPSERT_TEAM,
            (
                team["id"],
                team.get("name"),
                team.get("shortName"),
                team.get("tla"),
                team.get("crest"),
                team.get("founded"),
                team.get("venue"),
                (team.get("area") or {}).get("name"),
                json.dumps(team),
            ),
        )
    return len(teams)


def load_matches(
    cur: Any, matches: list[dict[str, Any]], competition_code: str
) -> int:
    for match in matches:
        score = match.get("score") or {}
        full_time = score.get("fullTime") or {}
        cur.execute(
            UPSERT_MATCH,
            (
                match["id"],
                competition_code,
                match.get("season", {}).get("id") if isinstance(match.get("season"), dict) else match.get("season"),
                parse_utc(match.get("utcDate")),
                match.get("status"),
                match.get("matchday"),
                match.get("stage"),
                (match.get("homeTeam") or {}).get("id"),
                (match.get("awayTeam") or {}).get("id"),
                full_time.get("home"),
                full_time.get("away"),
                score.get("winner"),
                json.dumps(match),
            ),
        )
    return len(matches)


def load_standings(
    cur: Any,
    standings_groups: list[dict[str, Any]],
    competition_code: str,
    season: int | None,
) -> int:
    count = 0
    for group in standings_groups:
        for row in group.get("table", []):
            cur.execute(
                UPSERT_STANDING,
                (
                    competition_code,
                    season,
                    group.get("stage"),
                    group.get("type"),
                    row.get("position"),
                    (row.get("team") or {}).get("id"),
                    row.get("playedGames"),
                    row.get("won"),
                    row.get("draw"),
                    row.get("lost"),
                    row.get("points"),
                    row.get("goalsFor"),
                    row.get("goalsAgainst"),
                    row.get("goalDifference"),
                    row.get("form"),
                    json.dumps(row),
                ),
            )
            count += 1
    return count


def load_scorers(
    cur: Any,
    scorers: list[dict[str, Any]],
    competition_code: str,
    season: int | None,
) -> int:
    for scorer in scorers:
        player = scorer.get("player") or {}
        cur.execute(
            UPSERT_SCORER,
            (
                competition_code,
                season,
                player.get("id"),
                player.get("name"),
                (scorer.get("team") or {}).get("id"),
                scorer.get("goals"),
                scorer.get("assists"),
                scorer.get("playedMatches"),
                json.dumps(scorer),
            ),
        )
    return len(scorers)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract football data into PostgreSQL raw tables.")
    parser.add_argument("--sample", action="store_true",
                        help="Load the built-in sample dataset instead of calling the API (no key needed).")
    parser.add_argument("--competition", default=None,
                        help="Competition code, e.g. PL, PD, BL1 (default: PL or $COMPETITION_CODE).")
    parser.add_argument("--season", default=None,
                        help="Season start year, e.g. 2024 (default: current season).")
    parser.add_argument("--database-url", default=None,
                        help="PostgreSQL DSN (default: $DATABASE_URL or local docker-compose DB).")
    args = parser.parse_args(argv)

    settings = load_settings()
    if args.competition:
        settings = Settings(
            football_data_api_key=settings.football_data_api_key,
            competition_code=args.competition,
            season=args.season or settings.season,
            database_url=args.database_url or settings.database_url,
        )
    elif args.season or args.database_url:
        settings = Settings(
            football_data_api_key=settings.football_data_api_key,
            competition_code=settings.competition_code,
            season=args.season or settings.season,
            database_url=args.database_url or settings.database_url,
        )

    if args.sample:
        logger.info("Sample mode: loading built-in dataset (no API call).")
        teams, matches, standings = SAMPLE_TEAMS, SAMPLE_MATCHES, SAMPLE_STANDINGS
        scorers = SAMPLE_SCORERS
        season: int | None = 2026
    else:
        try:
            client = FootballDataClient(settings)  # raises a clear error if the key is missing
            logger.info("Fetching %s data from football-data.org ...", settings.competition_code)
            teams = client.fetch_teams()
            matches = client.fetch_matches()
            standings = client.fetch_standings()
            scorers = client.fetch_scorers()
        except RuntimeError as exc:
            logger.error("%s", exc)
            return 2
        season = int(settings.season) if settings.season else None
        logger.info("Fetched %d teams, %d matches, %d standing groups, %d scorers.",
                    len(teams), len(matches), len(standings), len(scorers))

    try:
        conn = psycopg2.connect(settings.database_url)
    except psycopg2.OperationalError as exc:
        logger.error(
            "Could not connect to PostgreSQL at %s\n"
            "  Start the database first:  docker compose up -d\n"
            "  Or point --database-url at your own Postgres.\n"
            "  Details: %s",
            settings.database_url, exc,
        )
        return 1

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(DDL)
                # Teams first: matches and standings reference raw.teams.
                n_teams = load_teams(cur, teams)
                n_matches = load_matches(cur, matches, settings.competition_code)
                n_standings = load_standings(cur, standings, settings.competition_code, season)
                n_scorers = load_scorers(cur, scorers, settings.competition_code, season)
        logger.info(
            "Loaded into raw schema: %d teams, %d matches, %d standing rows, "
            "%d scorers (competition=%s, idempotent — safe to re-run).",
            n_teams, n_matches, n_standings, n_scorers, settings.competition_code,
        )
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
