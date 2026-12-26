import time

import pandas as pd
import requests
from bs4 import BeautifulSoup

from config import SEASON_YEAR


def get_player_positions() -> pd.DataFrame:
    """Scrape player position data from Basketball Reference play-by-play page."""
    url = f"https://www.basketball-reference.com/leagues/NBA_{SEASON_YEAR}_play-by-play.html"
    response = requests.get(url, timeout=(5, 20))
    soup = BeautifulSoup(response.text, "lxml")
    table = soup.find_all("table", id="pbp_stats")
    rows = table[0].find_all("tr")

    positions = []
    for row in rows:
        cells = row.find_all("td")
        if len(cells) > 0:
            positions.append({"name": cells[0].text, "position": cells[3].text})
    return pd.DataFrame(positions)


DEFENSE_COLUMNS = ["position", "team", "stat", "value", "rank"]
DEFENSE_URL = "https://hashtagbasketball.com/nba-defense-vs-position"
# Column heading on the page -> our stat name.
_DEFENSE_STATS = {"PTS": "points", "3PM": "threes", "REB": "rebounds",
                  "AST": "assists", "STL": "steals", "BLK": "blocks"}
_DEFENSE_TTL = 6 * 3600  # the page changes once a day; don't re-read it every refresh
_defense_cache: dict = {}


def _heading(cell) -> str:
    # Some headings hold two labels ("Sort: Position", "Sort: POS" for phones).
    words = cell.get_text(" ", strip=True).upper().split()
    return words[-1] if words else ""


def parse_defense(html: str) -> pd.DataFrame:
    """Rank the 30 defenses at each position from the page's Position Data table.

    The table is found by its headings, not its styling, because a restyle broke
    this before. The page's own ranks run 1-150 across all positions together,
    so a center's rebounds would always look like a soft matchup; we rank within
    each position instead (1 = allows the least, 30 = allows the most).
    """
    for table in BeautifulSoup(html, "lxml").find_all("table"):
        rows = table.find_all("tr")
        heads = [_heading(c) for c in rows[0].find_all(["th", "td"])] if rows else []
        if len(rows) > 100 and {"POS", "TEAM", *_DEFENSE_STATS} <= set(heads):
            break
    else:
        soup = BeautifulSoup(html, "lxml")
        title = soup.title.get_text(strip=True) if soup.title else "no title"
        raise ValueError(f"defense-vs-position table not found in {len(html)} characters "
                         f"titled {title[:60]!r}, {len(soup.find_all('table'))} tables")

    data = []
    for row in rows[1:]:
        cells = [c.get_text(" ", strip=True).split() for c in row.find_all("td")]
        if len(cells) != len(heads):
            continue
        cell = dict(zip(heads, cells))
        entry = {"position": cell["POS"][0], "team": cell["TEAM"][0],
                 **{stat: float(cell[head][0]) for head, stat in _DEFENSE_STATS.items()}}
        entry["pra"] = entry["points"] + entry["rebounds"] + entry["assists"]
        data.append(entry)
    df = pd.DataFrame(data).melt(["position", "team"], var_name="stat", value_name="value")
    if df["team"].nunique() != 30:
        raise ValueError(f"expected 30 teams, found {df['team'].nunique()}")
    df["rank"] = df.groupby(["position", "stat"])["value"].rank(method="average")
    return df[DEFENSE_COLUMNS]


def get_defense_by_position(sport_key: str = "basketball_nba") -> pd.DataFrame:
    """Defense-vs-position ranks from HashtagBasketball (NBA only).

    Other sports have no such page and get an empty frame, which the analysis
    treats as "no matchup information".
    """
    if sport_key != "basketball_nba":
        return pd.DataFrame(columns=DEFENSE_COLUMNS)
    hit = _defense_cache.get("nba")
    if hit and time.monotonic() - hit[0] < _DEFENSE_TTL:
        return hit[1].copy()
    response = requests.get(DEFENSE_URL, timeout=(5, 20))
    response.raise_for_status()
    df = parse_defense(response.text)
    _defense_cache["nba"] = (time.monotonic(), df)
    return df.copy()
