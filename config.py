"""Configuration for the Football Match Data Pipeline.

All settings come from environment variables (or a local ``.env`` file).
No secrets are stored in the repository — see ``.env.example``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # python-dotenv is optional; env vars still work
    pass


@dataclass(frozen=True)
class Settings:
    """Runtime settings, loaded once from the environment."""

    # football-data.org (free tier). Get a key at https://www.football-data.org/
    football_data_api_key: str | None = field(
        default_factory=lambda: os.environ.get("FOOTBALL_DATA_API_KEY") or None
    )
    api_base_url: str = "https://api.football-data.org/v4"
    # Competition code, e.g. PL (Premier League), PD (La Liga), BL1 (Bundesliga),
    # SA (Serie A), FL1 (Ligue 1). See https://www.football-data.org/documentation/quickstart
    competition_code: str = field(
        default_factory=lambda: os.environ.get("COMPETITION_CODE", "PL")
    )
    # Season starting year, e.g. 2024 means the 2024/25 season. Empty = API default.
    season: str | None = field(
        default_factory=lambda: os.environ.get("SEASON") or None
    )

    # PostgreSQL connection (psycopg2 DSN). Default matches docker-compose.yml.
    database_url: str = field(
        default_factory=lambda: os.environ.get(
            "DATABASE_URL",
            "postgresql://football:football@localhost:5432/football_db",
        )
    )

    request_timeout_seconds: int = 30
    max_retries: int = 3

    def require_api_key(self) -> str:
        """Return the API key, or raise a clear error telling the user how to get one."""
        if not self.football_data_api_key:
            raise RuntimeError(
                "Missing FOOTBALL_DATA_API_KEY.\n"
                "  1. Create a free account at https://www.football-data.org/\n"
                "  2. Copy your API token from the dashboard.\n"
                "  3. Put it in a .env file (copy .env.example) or export it:\n"
                "       export FOOTBALL_DATA_API_KEY=your_token_here\n"
                "  Or test the pipeline without a key first:\n"
                "       python extract.py --sample"
            )
        return self.football_data_api_key


def load_settings() -> Settings:
    """Build settings from the current environment."""
    return Settings()
