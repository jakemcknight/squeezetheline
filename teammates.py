"""How much more a player does when regular teammates are newly out (NBA only).

Someone has to take the missing player's shots, rebounds and passes. Measured on
ten seasons of NBA box scores (fit through 2021-22, checked on later seasons):
when 40+ minutes of regulars are newly missing, teammates beat their recent form
by roughly 8-12%. The lift is proportional to how much of the team's usual total
is missing.

"Newly" matters. After a few weeks without a star, the teammates' own averages
already include the extra work, so a long absence counts for little.
"""
from __future__ import annotations

import pandas as pd

SPORT = "basketball_nba"

# stat -> (typical team total per game, share of the missing production that
# shows up as a proportional lift). Steals and blocks aren't redistributed.
LIFT = {
    "points": (112, 0.55), "rebounds": (44, 0.375), "assists": (25, 0.62),
    "threes": (12.5, 0.47), "pra": (181, 0.49),
}
MAX_LIFT = 1.25
# The same fit puts everyone's starting point about 4% under their recent average.
# The two belong together: replayed on the Dec 26-27, 2026 pick log, the lift
# alone made the projections worse, and with this it made them slightly better.
BASELINE = 0.96
MIN_MINUTES = 18  # smaller roles don't leave enough behind to matter
MIN_GAMES = 8
OUT_STATUSES = ("OUT", "DBT", "SUS")


def out_players(injuries: pd.DataFrame) -> list[str]:
    """Names on the injury report who aren't expected to play."""
    if injuries.empty or "status_short" not in injuries.columns:
        return []
    return sorted(injuries.loc[injuries["status_short"].isin(OUT_STATUSES), "name"].dropna().unique())


def _freshness(played: set, team_dates: list) -> float:
    """1 = played every recent game, 0 = long gone. Weighted like project(), so
    it is the share of the teammates' averages built with this player there."""
    def share(dates):
        return sum(d in played for d in dates) / len(dates)
    return 0.5 * share(team_dates[-5:]) + 0.3 * share(team_dates[-10:]) + 0.2 * share(team_dates)


def adjust(sport: str, stat: str, lift: float) -> float:
    """What to multiply a recent-form projection by."""
    return BASELINE * lift if sport == SPORT and stat in LIFT else 1.0


def lifts(stats: pd.DataFrame, out: list[str]) -> dict[str, dict[str, float]]:
    """{team: {stat: multiplier}} for teams with regulars newly out.

    `stats` is the season's game log and must include the missing players.
    """
    if stats.empty or not out:
        return {}
    played = stats[stats["minutes"] > 0]
    result = {}
    for team in played.loc[played["name"].isin(out), "team-code"].dropna().unique():
        squad = played[played["team-code"] == team]
        # Logs carry each player's current team, so a newcomer's old games are in
        # here too. Real team games are shared by several players.
        counts = squad.groupby("gameday")["name"].nunique()
        dates = sorted(counts[counts >= 3].index)
        if len(dates) < MIN_GAMES:
            continue
        missing = dict.fromkeys(LIFT, 0.0)
        for _, games in squad[squad["name"].isin(out)].groupby("name"):
            recent = games.sort_values("gameday").tail(10)
            if len(recent) < MIN_GAMES or recent["minutes"].mean() < MIN_MINUTES:
                continue
            weight = _freshness(set(games["gameday"]), dates)
            for stat in LIFT:
                values = (recent[["points", "rebounds", "assists"]].sum(axis=1)
                          if stat == "pra" else recent[stat])
                missing[stat] += weight * float(values.mean())
        lift = {s: min(MAX_LIFT, 1 + k * missing[s] / total) for s, (total, k) in LIFT.items()}
        if max(lift.values()) > 1:
            result[team] = lift
    return result
