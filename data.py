import os
from functools import lru_cache

import pandas as pd
from pandas.api.types import union_categoricals
from unidecode import unidecode

from config import DATA_DIR

# --- File paths ---

HISTORICAL_DATA_PATH = os.path.join(DATA_DIR, "historical_data.csv")
HISTORICAL_DATA_GZ_PATH = os.path.join(DATA_DIR, "historical_data.csv.gz")
HISTORICAL_PROPS_PATH = os.path.join(DATA_DIR, "historical_props.csv")
STATS_PATH = os.path.join(DATA_DIR, "stats.csv")
SKIP_DATES_PATH = os.path.join(DATA_DIR, "skip_dates.csv")

# --- Name normalization ---

# Basketball Reference uses different name formats than NatStat.
# This map translates Basketball Reference names -> NatStat names.
NAME_REPLACEMENTS = {
    " Jr.": "",
    " Sr.": "",
    "Herbert Jones": "Herb Jones",
    "Vince Williams": "Vincent Williams",
    "Nicolas Claxton": "Nic Claxton",
    "Cui Yongxi": "Yongxi Cui",
    "E.J. Liddell": "EJ Liddell",
    "Dereck Lively II": "Dereck Lively",
    "P.J. Washington": "PJ Washington",
    "Tim Hardaway": "Tim Hardaway Jr",
    "Ron Holland": "Ronald Holland",
    "Lindy Waters III": "Lindy Waters",
    "Gary Payton II": "Gary Payton",
    "T.J. McConnell": "TJ McConnell",
    "Jeenathan Williams": "Nate Williams",
    "A.J. Green": "AJ Green",
    "Terrence Shannon ": "Terrence Shannon",
    "CJ McCollum": "C.J. McCollum",
    "Jae'Sean Tate": "Jae'sean Tate",
    "Ricky Council IV": "Ricky Council",
    "D.J. Steward": "DJ Steward",
    "A.J. Lawson": "AJ Lawson",
    "Marvin Bagley III": "Marvin Bagley",
    "Trey Murphy III": "Trey Murphy",
    "Tristan Da Silva": "Tristan da Silva",
}


def normalize_names(df: pd.DataFrame, column: str = "name") -> pd.DataFrame:
    """Apply unidecode and known name replacements to a name column."""
    df[column] = df[column].apply(lambda x: unidecode(str(x)))
    for old, new in NAME_REPLACEMENTS.items():
        df[column] = df[column].str.replace(old, new, regex=False)
    return df


# --- CSV loading / saving ---

def load_historical_data() -> pd.DataFrame:
    """Load the historical player performance data.

    Prefers the uncompressed .csv (written by backfill), falls back to the
    .csv.gz snapshot that's committed to the repo for fresh deploys.
    """
    if os.path.exists(HISTORICAL_DATA_PATH):
        return pd.read_csv(HISTORICAL_DATA_PATH, low_memory=False)
    if os.path.exists(HISTORICAL_DATA_GZ_PATH):
        return pd.read_csv(HISTORICAL_DATA_GZ_PATH, low_memory=False, compression="gzip")
    return pd.DataFrame()


_CAREER_COLUMNS = ["player", "team_code", "opponent_code", "game_gameday", "game_loc",
                   "game_home-code", "min", "pts", "reb", "ast", "threefm", "stl", "blk"]


@lru_cache(maxsize=1)
def _career_games() -> pd.DataFrame:
    path = HISTORICAL_DATA_PATH if os.path.exists(HISTORICAL_DATA_PATH) else HISTORICAL_DATA_GZ_PATH
    if not os.path.exists(path):
        return pd.DataFrame()
    text = ["player", "team_code", "opponent_code", "game_gameday", "game_loc", "game_home-code"]
    # In chunks: parsing the file in one go briefly needs over 600 MB.
    chunks = list(pd.read_csv(path, usecols=lambda c: c in _CAREER_COLUMNS, chunksize=20_000, low_memory=False,
                              dtype={c: "category" for c in text}))
    columns = {}
    for col in chunks[0].columns:
        if col in text:
            columns[col] = union_categoricals([c[col] for c in chunks])
        else:
            columns[col] = pd.concat([pd.to_numeric(c[col], errors="coerce") for c in chunks],
                                     ignore_index=True).fillna(0).astype("float32")
    return pd.DataFrame(columns)


def load_career_games(names) -> pd.DataFrame:
    """Career box scores for the given players only.

    The full file takes over 500 MB in memory, more than the API server has, and
    it was being re-read for every stat. This keeps one compact copy and hands
    out just the rows a slate needs.
    """
    games = _career_games()
    if games.empty:
        return games
    games = games[games["player"].isin(set(names))].copy()
    for col in games.columns:
        if isinstance(games[col].dtype, pd.CategoricalDtype):
            games[col] = games[col].astype(object)
        else:
            games[col] = games[col].astype("float64")
    return games


def save_historical_data(df: pd.DataFrame):
    """Save historical data locally (uncompressed). The .csv.gz in the repo
    is the deploy snapshot — refresh it manually when needed."""
    df.to_csv(HISTORICAL_DATA_PATH, index=False)


def load_historical_props() -> pd.DataFrame:
    if os.path.exists(HISTORICAL_PROPS_PATH):
        return pd.read_csv(HISTORICAL_PROPS_PATH)
    return pd.DataFrame()


def save_historical_props(df: pd.DataFrame):
    df.to_csv(HISTORICAL_PROPS_PATH, index=False)


def load_skip_dates() -> list[str]:
    if os.path.exists(SKIP_DATES_PATH):
        sd = pd.read_csv(SKIP_DATES_PATH)
        return list(sd["dates"].unique())
    return []


def save_skip_dates(dates: list[str]):
    df = pd.DataFrame({"dates": dates})
    df.to_csv(SKIP_DATES_PATH, index=False)


def save_stats(df: pd.DataFrame):
    df.to_csv(STATS_PATH, index=False)


# --- Data transformations ---

def prepare_player_data(players: pd.DataFrame, positions: pd.DataFrame) -> pd.DataFrame:
    """Merge players with positions, normalize names, drop missing positions."""
    players["name"] = players["name"].apply(lambda x: unidecode(x))
    positions = normalize_names(positions)
    players = players.merge(positions, how="left")
    players = players[~players["position"].isna()]
    return players


def prepare_stats(stats: pd.DataFrame, positions: pd.DataFrame) -> pd.DataFrame:
    """Merge stats with positions, sort, rank, and filter zero-minute games.

    Expects stats to already have: name, team-code, gameday, minutes, points,
    rebounds, assists (as produced by scrapers.nba.get_current_season_stats).
    """
    # Both sides, or anyone whose name gets normalized ("Jr.", "III") drops out.
    positions = normalize_names(positions.copy())
    stats = normalize_names(stats.copy()) if "name" in stats.columns else stats
    df = stats.merge(positions, on="name", how="left")
    df = df[~df["position"].isna()]
    df = df.sort_values("gameday", ascending=False)
    df = df[df["minutes"] != 0]
    df["rank"] = df.groupby("name")["gameday"].rank(method="dense", ascending=False)
    return df


def prepare_props(props: pd.DataFrame) -> pd.DataFrame:
    """Rename columns and deduplicate to one line per player per prop type."""
    props = props.rename(columns={"player": "name"})
    props["spread"] = props["spread"].astype(float)
    group_cols = ["type", "name"]
    if "team" in props.columns:
        group_cols.append("team")
    best = props.groupby(group_cols)["spread"].max().reset_index()
    if {"price", "under_price"}.issubset(props.columns):  # keep the odds for that line
        odds = props[group_cols + ["spread", "price", "under_price"]]
        best = best.merge(odds.drop_duplicates(group_cols + ["spread"]), how="left")
    return best


def match_prop_names(props: pd.DataFrame, stats: pd.DataFrame) -> pd.DataFrame:
    """Relabel prepared props with the stats feed's spelling of each player.

    Sportsbooks and ESPN disagree on suffixes, accents and name order. Players
    with no match keep their name and simply get no projection.
    """
    if props.empty or stats.empty:
        return props
    from scrapers.espn import match_names_by_tokens
    alias = match_names_by_tokens(props["name"].dropna().unique(), stats["name"].dropna().unique())
    props = props.copy()
    props["name"] = props["name"].map(lambda n: alias.get(n, n))
    return props


def pivot_props(props: pd.DataFrame) -> pd.DataFrame:
    """Pivot props so each prop type becomes its own column."""
    return props.pivot(index=["name"], columns="type", values="spread").reset_index()
