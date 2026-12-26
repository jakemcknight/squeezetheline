"""NBA player stats & positions, sourced from ESPN.

Replaces scrapers/nba.py for season stats: NBA.com stalls or blocks requests
from cloud servers, so the board never loaded there. Slate-scoped like the NFL
wrapper: only the prop players on today's teams are fetched.

The rest of the app (career data, logos, defense ranks) uses its own team codes,
so ESPN's are translated on the way in and out.
"""
from __future__ import annotations

import pandas as pd

from config import SEASON_YEAR
from scrapers import espn

LEAGUE = "nba"

TO_ESPN = {"GSW": "GS", "NOP": "NO", "NYK": "NY", "SAS": "SA", "UTA": "UTAH",
           "WAS": "WSH", "BRK": "BKN", "CHH": "CHA"}
FROM_ESPN = {v: k for k, v in TO_ESPN.items()}


def _to_espn(team_codes):
    return [TO_ESPN.get(c, c) for c in team_codes] if team_codes else None


def get_current_season_stats(team_codes=None, player_names=None) -> pd.DataFrame:
    """Per-game stats: name, team-code, opponent, gameday, minutes, points, ..."""
    df = espn.get_slate_stats(LEAGUE, team_codes=_to_espn(team_codes),
                              player_names=player_names, season=SEASON_YEAR)
    for col in ("team-code", "opponent"):
        if col in df.columns:
            df[col] = df[col].replace(FROM_ESPN)
    return df


def get_player_positions(team_codes=None) -> pd.DataFrame:
    """Columns: name, position (PG/SG/SF/PF/C), player_id, player_url."""
    return espn.get_player_positions(LEAGUE, team_codes=_to_espn(team_codes))
