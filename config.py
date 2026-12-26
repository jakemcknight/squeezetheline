from __future__ import annotations

import os
import datetime

# --- NatStat API (player stats, backfill) ---
API_BASE = "https://api3.natst.at/6843-c01eff"

# Current NBA season identifier used in the NatStat API
SEASON_TAG = "season_2026"
SEASON_YEAR = 2026

# Rate limiting for backfill
BACKFILL_REQUEST_LIMIT = 480
BACKFILL_COOLDOWN_SECONDS = 3600

# Data directory (relative to project root)
DATA_DIR = "data"

# --- Sport configuration ---
# The Odds API supports many sports. Players, line types, and data sources
# differ per sport, so each sport declares which sources back it. Per-sport
# fields:
#   key          — The Odds API sport key (used for odds/props)
#   active        — whether the sport shows in the sport selector
#   projections   — whether we can produce stat projections (needs a player
#                   season-stats source). Sports with projections=False still
#                   show odds + injuries but no Picks-Board edge analysis.
#   stats_source  — which scraper backs season stats / positions
#                   ("nba_api" | "espn" | None)
#   espn_league   — ESPN league slug for injuries/rosters (None if unsupported)
#   ml_models     — whether trained XGBoost models exist for this sport
#                   (only NBA, which has the historical box-score dataset)
#   markets       — Odds API player-prop markets to request
#
# stat_categories — human-readable list of the headline stats for the sport,
#                   shown in the UI. The actual projection math is driven by
#                   SPORT_STAT_CONFIGS below (one entry per Odds-API prop
#                   market), which maps each prop line to the stat column the
#                   analysis engine averages and grades against.
#
# Coverage today:
#   NBA   — fully wired (nba_api stats, HashtagBasketball defense, ML models).
#   WNBA  — odds + ESPN injuries + ESPN player stats/positions. No
#           defense-vs-position source (HashtagBasketball has no WNBA page) and
#           no ML models (no historical dataset) — analysis degrades gracefully.
#   NCAAB — odds + ESPN injuries wired. No player season-stats source yet
#           (~360 D1 teams; see scrapers/ncaa.py), so projections are off.
#   MLB   — full projections via ESPN baseball game logs. Batters (hits, total
#           bases, HR, RBI, runs, SB) and pitchers (Ks, hits allowed, earned
#           runs, outs) share one stat table; each row carries only its side's
#           columns. No defense-vs-position or historical (career) dataset, so
#           those columns degrade gracefully (same as WNBA).
#   NFL / NCAA Football — full projections via ESPN football game logs
#           (passing/rushing/receiving). Football is weekly, so the "slate" is
#           the games on the selected date; recent-form windows use the last
#           N games regardless of how far back they span. NCAAF walks every FBS
#           roster, so its refresh is the slowest (see scrapers/ncaaf.py).
#
# Sports without projections (NCAAB) still show odds + injuries via the
# odds-only view; see app.py and scrapers/ncaa.py.
SPORTS = {
    "NBA": {
        "key": "basketball_nba",
        "active": True,
        "projections": True,
        "stats_source": "nba_api",
        "espn_league": "nba",
        "ml_models": True,
        "markets": [
            "player_points", "player_rebounds", "player_assists",
            "player_points_rebounds_assists", "player_threes",
            "player_steals", "player_blocks",
        ],
        "stat_categories": ["Points", "Rebounds", "Assists", "PRA", "3PM", "Steals", "Blocks"],
    },
    "WNBA": {
        "key": "basketball_wnba",
        "active": True,
        "projections": True,
        "stats_source": "espn",
        "espn_league": "wnba",
        "ml_models": False,
        "markets": [
            "player_points", "player_rebounds", "player_assists",
            "player_points_rebounds_assists", "player_threes",
            "player_steals", "player_blocks",
        ],
        "stat_categories": ["Points", "Rebounds", "Assists", "PRA", "3PM", "Steals", "Blocks"],
    },
    "NCAA Men's Basketball": {
        "key": "basketball_ncaab",
        "active": True,
        # No scalable player season-stats source wired yet, so we can pull
        # odds + injuries but can't compute projection edges. See scrapers/ncaa.py.
        "projections": False,
        "stats_source": None,
        "espn_league": "mens-college-basketball",
        "ml_models": False,
        "markets": ["player_points", "player_rebounds", "player_assists"],
        "stat_categories": ["Points", "Rebounds", "Assists"],
    },
    "MLB": {
        "key": "baseball_mlb",
        "active": True,
        # Full projections via ESPN baseball game logs (batters + pitchers).
        # See scrapers/mlb.py and config.SPORT_STAT_CONFIGS["baseball_mlb"].
        "projections": True,
        "stats_source": "espn",
        "espn_league": "mlb",
        "ml_models": False,
        "markets": [
            "batter_hits", "batter_total_bases", "batter_home_runs",
            "batter_rbis", "batter_runs_scored", "batter_stolen_bases",
            "pitcher_strikeouts", "pitcher_hits_allowed",
            "pitcher_earned_runs", "pitcher_outs",
        ],
        "stat_categories": [
            "Hits", "Total Bases", "Home Runs", "RBIs", "Runs", "Stolen Bases",
            "Pitcher Ks", "Hits Allowed", "Earned Runs", "Outs",
        ],
    },
    "NFL": {
        "key": "americanfootball_nfl",
        "active": True,
        # Full projections via ESPN football game logs (QB/RB/WR/TE).
        # See scrapers/nfl.py and config.SPORT_STAT_CONFIGS["americanfootball_nfl"].
        "projections": True,
        "stats_source": "espn",
        "espn_league": "nfl",
        "ml_models": False,
        "markets": [
            "player_pass_yds", "player_pass_tds", "player_pass_completions",
            "player_pass_interceptions", "player_rush_yds",
            "player_rush_attempts", "player_receptions", "player_reception_yds",
        ],
        "stat_categories": [
            "Pass Yards", "Pass TDs", "Completions", "Interceptions",
            "Rush Yards", "Rush Attempts", "Receptions", "Receiving Yards",
        ],
    },
    "NCAA Football": {
        "key": "americanfootball_ncaaf",
        "active": True,
        # Full projections via ESPN football game logs. ~130 FBS teams, no
        # team-name map (pass-through); ESPN logos resolve by team id, not
        # abbreviation, so logos are limited. Walking every FBS roster's game
        # logs is the slowest refresh (see scrapers/ncaaf.py).
        "projections": True,
        "stats_source": "espn",
        "espn_league": "college-football",
        "ml_models": False,
        "markets": [
            "player_pass_yds", "player_pass_tds", "player_rush_yds",
            "player_rush_attempts", "player_receptions", "player_reception_yds",
        ],
        "stat_categories": [
            "Pass Yards", "Pass TDs", "Rush Yards", "Rush Attempts",
            "Receptions", "Receiving Yards",
        ],
    },
    "FIFA World Cup": {
        "key": "soccer_fifa_world_cup",
        "active": True,
        # Full projections via ESPN's free soccer endpoints. Unlike the other
        # ESPN-backed sports, soccer has no league-wide per-game-log endpoint;
        # each player's recent *club* match form (goals, shots, shots on target,
        # assists, cards) comes from the athlete "overview" feed, which the
        # soccer scraper turns into per-match rate rows (see scrapers/soccer.py
        # and scrapers/espn.py:_parse_soccer). Projections use a Poisson model
        # (soccer_model.py) rather than the linear blend the US sports use,
        # because soccer counting stats are low and Poisson-distributed.
        #
        # Market shapes differ from the US sports: shots / shots on target /
        # assists are true over/under lines, while "anytime goalscorer" and
        # "to receive a card" are Yes/No markets that the odds layer maps onto a
        # synthetic over-0.5 line on the goals / cards stat (Over 0.5 goals ==
        # scores == anytime goalscorer). See scrapers/odds_api.SOCCER_YES_NO_MARKETS.
        "projections": True,
        "stats_source": "espn",
        "espn_league": "fifa.world",
        "ml_models": False,
        "markets": [
            "player_goal_scorer_anytime", "player_shots_on_target",
            "player_shots", "player_assists", "player_to_receive_card",
        ],
        "stat_categories": [
            "Goals", "Shots", "Shots on Target", "Assists", "Cards",
        ],
    },
}

DEFAULT_SPORT = "NBA"


# --- Per-sport projection stat definitions ----------------------------------
# Each sport's projectable stats, as (stat_key, prop_type, label):
#   stat_key  — the column the stats scraper emits and analysis.analyze_stat
#               averages (recent/season) and grades vs the line.
#   prop_type — the prop-line "type" string from scrapers/odds_api.MARKET_MAP;
#               must match exactly so lines join to the right stat.
#   label     — short UI label for the stat pills / picks-board columns.
#
# This is the single source of truth that makes the pipeline sport-aware: app.py
# (STAT_CONFIGS / STAT_LABELS), analysis.build_player_summaries, and the scrapers
# all read from here. Keyed by Odds-API sport key. Sports absent from this map
# have no projections (NCAAB) and fall back to the odds-only view.
SPORT_STAT_CONFIGS = {
    "basketball_nba": [
        ("points", "Total Points", "Points"),
        ("rebounds", "Total Rebounds", "Rebounds"),
        ("assists", "Total Assists", "Assists"),
        ("pra", "Total PRA", "PRA"),
        ("threes", "Total 3PM", "3PM"),
        ("steals", "Total Steals", "Steals"),
        ("blocks", "Total Blocks", "Blocks"),
    ],
    "basketball_wnba": [
        ("points", "Total Points", "Points"),
        ("rebounds", "Total Rebounds", "Rebounds"),
        ("assists", "Total Assists", "Assists"),
        ("pra", "Total PRA", "PRA"),
        ("threes", "Total 3PM", "3PM"),
        ("steals", "Total Steals", "Steals"),
        ("blocks", "Total Blocks", "Blocks"),
    ],
    # MLB: batter stats then pitcher stats. Batters carry 0 for pitcher columns
    # and vice versa (the two player groups are disjoint under the universal DH).
    "baseball_mlb": [
        ("hits", "Hits", "Hits"),
        ("total_bases", "Total Bases", "Total Bases"),
        ("home_runs", "Home Runs", "HR"),
        ("rbis", "RBIs", "RBIs"),
        ("runs", "Runs", "Runs"),
        ("stolen_bases", "Stolen Bases", "SB"),
        ("strikeouts_pitcher", "Pitcher Ks", "Pitcher Ks"),
        ("hits_allowed", "Hits Allowed", "Hits Allowed"),
        ("earned_runs", "Earned Runs", "Earned Runs"),
        ("outs", "Outs", "Outs"),
    ],
    "americanfootball_nfl": [
        ("pass_yards", "Pass Yards", "Pass Yds"),
        ("pass_tds", "Pass TDs", "Pass TDs"),
        ("completions", "Completions", "Cmp"),
        ("interceptions", "Interceptions", "INT"),
        ("rush_yards", "Rush Yards", "Rush Yds"),
        ("rush_attempts", "Rush Attempts", "Rush Att"),
        ("receptions", "Receptions", "Rec"),
        ("receiving_yards", "Receiving Yards", "Rec Yds"),
    ],
    # NCAAF offers a narrower prop menu than the NFL (no completions/INT props).
    "americanfootball_ncaaf": [
        ("pass_yards", "Pass Yards", "Pass Yds"),
        ("pass_tds", "Pass TDs", "Pass TDs"),
        ("rush_yards", "Rush Yards", "Rush Yds"),
        ("rush_attempts", "Rush Attempts", "Rush Att"),
        ("receptions", "Receptions", "Rec"),
        ("receiving_yards", "Receiving Yards", "Rec Yds"),
    ],
    # Soccer / World Cup. The prop_type strings must match scrapers/odds_api.
    # MARKET_MAP: "Anytime Goalscorer" and "To Receive a Card" are Yes/No
    # markets the odds layer rewrites to a synthetic Over-0.5 line on goals /
    # cards; "Shots", "Shots on Target" and "Total Assists" are real lines.
    # ("player_assists" reuses the existing "Total Assists" prop_type so it
    # doesn't collide with basketball's mapping of the same Odds-API key.)
    "soccer_fifa_world_cup": [
        ("goals", "Anytime Goalscorer", "Goals"),
        ("shots", "Shots", "Shots"),
        ("shots_on_target", "Shots on Target", "SOT"),
        ("assists", "Total Assists", "Assists"),
        ("cards", "To Receive a Card", "Cards"),
    ],
}


def stat_configs_for(sport_key: str = "basketball_nba") -> list[tuple[str, str, str]]:
    """Return [(stat_key, prop_type, label), ...] for a sport (NBA fallback)."""
    return SPORT_STAT_CONFIGS.get(sport_key, SPORT_STAT_CONFIGS["basketball_nba"])


def stat_keys_for(sport_key: str = "basketball_nba") -> list[str]:
    """Return the ordered stat-column keys the sport projects."""
    return [key for key, _pt, _label in stat_configs_for(sport_key)]


def stat_labels_for(sport_key: str = "basketball_nba") -> dict[str, str]:
    """Return an ordered {label: stat_key} map for the stat selector pills."""
    return {label: key for key, _pt, label in stat_configs_for(sport_key)}


def prop_to_stat_for(sport_key: str = "basketball_nba") -> dict[str, str]:
    """Return a {prop_type: stat_key} map for joining odds lines to stats."""
    return {pt: key for key, pt, _label in stat_configs_for(sport_key)}


def stat_label_map(sport_key: str = "basketball_nba") -> dict[str, str]:
    """Return a {stat_key: label} map (column headers / detail rows)."""
    return {key: label for key, _pt, label in stat_configs_for(sport_key)}


def active_sports() -> dict:
    """Return the subset of SPORTS that should appear in the sport selector."""
    return {name: cfg for name, cfg in SPORTS.items() if cfg.get("active")}


def sport_config(name: str) -> dict:
    """Look up a sport's config by display name, falling back to the default."""
    return SPORTS.get(name, SPORTS[DEFAULT_SPORT])


def sport_key_for(name: str) -> str:
    """Return the Odds API sport key for a sport display name."""
    return sport_config(name).get("key", SPORTS[DEFAULT_SPORT]["key"])


# --- The Odds API (player props) ---
# Sign up for a free key at https://the-odds-api.com
# Set ODDS_API_KEY as an environment variable, or in .streamlit/secrets.toml when deployed
def get_odds_api_key() -> str:
    """Read the Odds API key lazily so Streamlit secrets are available at call time."""
    key = os.environ.get("ODDS_API_KEY")
    if key:
        return key
    try:
        import streamlit as st
        return st.secrets["ODDS_API_KEY"]
    except Exception:
        return ""


ODDS_API_BASE = "https://api.the-odds-api.com/v4"


# --- PropLine (free player props) ---
# Free key (1,000 requests/day) at https://prop-line.com. When PROPLINE_API_KEY
# is set, scrapers/odds_api.py uses PropLine instead of The Odds API; remove it
# to switch back.
def get_propline_api_key() -> str:
    """Read the PropLine key lazily (env var, then Streamlit secrets)."""
    key = os.environ.get("PROPLINE_API_KEY")
    if key:
        return key
    try:
        import streamlit as st
        return st.secrets["PROPLINE_API_KEY"]
    except Exception:
        return ""


PROPLINE_API_BASE = "https://api.prop-line.com/v1"
PREFERRED_BOOKMAKER = "draftkings"  # fallback to first available if not found

# HashtagBasketball defense abbreviations → the 3-letter codes we use elsewhere
# (NatStat-style codes for BRK/CHH, standard codes everywhere else).
TEAM_CODE_MAP = {
    "GS": "GSW",
    "BKN": "BRK",
    "SA": "SAS",
    "NO": "NOP",
    "NY": "NYK",
    "CHA": "CHH",
    "PHO": "PHX",
}

# nba_api team abbreviations → NatStat-style codes (for historical data consistency)
NBA_API_TEAM_CODE_MAP = {
    "BKN": "BRK",
    "CHA": "CHH",
}

# NBA team IDs — used to construct cdn.nba.com logo URLs.
# These IDs are stable; map our 3-letter codes (NatStat-style: BRK/CHH).
NBA_TEAM_IDS = {
    "ATL": 1610612737, "BOS": 1610612738, "BRK": 1610612751,
    "CHH": 1610612766, "CHI": 1610612741, "CLE": 1610612739,
    "DAL": 1610612742, "DEN": 1610612743, "DET": 1610612765,
    "GSW": 1610612744, "HOU": 1610612745, "IND": 1610612754,
    "LAC": 1610612746, "LAL": 1610612747, "MEM": 1610612763,
    "MIA": 1610612748, "MIL": 1610612749, "MIN": 1610612750,
    "NOP": 1610612740, "NYK": 1610612752, "OKC": 1610612760,
    "ORL": 1610612753, "PHI": 1610612755, "PHX": 1610612756,
    "POR": 1610612757, "SAC": 1610612758, "SAS": 1610612759,
    "TOR": 1610612761, "UTA": 1610612762, "WAS": 1610612764,
}


# ESPN league slug per Odds API sport key — used to build ESPN logo/headshot
# URLs for sports whose stats come from ESPN (e.g. WNBA).
ESPN_LEAGUE_BY_KEY = {cfg["key"]: cfg.get("espn_league") for cfg in SPORTS.values()}


def team_logo_url(team_code: str, sport_key: str = "basketball_nba") -> str:
    """Return a team-logo URL for a team code, or '' if unknown.

    NBA logos come from cdn.nba.com (by numeric team id); other ESPN-backed
    sports use ESPN's logo CDN (by lowercase abbreviation). Soccer national
    teams live under ESPN's "countries" logo set, keyed by the same 3-letter
    code (verified: .../teamlogos/countries/500/arg.png resolves).
    """
    if sport_key == "basketball_nba":
        team_id = NBA_TEAM_IDS.get(team_code)
        if not team_id:
            return ""
        return f"https://cdn.nba.com/logos/nba/{team_id}/global/L/logo.svg"
    if not team_code:
        return ""
    if sport_key == "soccer_fifa_world_cup":
        return f"https://a.espncdn.com/i/teamlogos/countries/500/{team_code.lower()}.png"
    league = ESPN_LEAGUE_BY_KEY.get(sport_key)
    if not league:
        return ""
    return f"https://a.espncdn.com/i/teamlogos/{league}/500/{team_code.lower()}.png"


def player_photo_url(player_id: int | str, sport_key: str = "basketball_nba") -> str:
    """Return a player-headshot URL for a player id, or '' if unknown.

    NBA ids come from nba_api (cdn.nba.com headshots); ESPN-backed sports use
    ESPN athlete ids and ESPN's headshot CDN.
    """
    if not player_id:
        return ""
    if sport_key == "basketball_nba":
        return f"https://cdn.nba.com/headshots/nba/latest/1040x760/{player_id}.png"
    # ESPN doesn't publish soccer headshots by athlete id under a stable path
    # (the /i/headshots/soccer/... assets 404 for most players), so we skip them
    # and let the frontend fall back to initials. Logos still render.
    if sport_key == "soccer_fifa_world_cup":
        return ""
    league = ESPN_LEAGUE_BY_KEY.get(sport_key)
    if not league:
        return ""
    return f"https://a.espncdn.com/i/headshots/{league}/players/full/{player_id}.png"


# The Odds API full team names → 3-letter codes
TEAM_NAME_TO_CODE = {
    "Atlanta Hawks": "ATL",
    "Boston Celtics": "BOS",
    "Brooklyn Nets": "BRK",
    "Charlotte Hornets": "CHH",
    "Chicago Bulls": "CHI",
    "Cleveland Cavaliers": "CLE",
    "Dallas Mavericks": "DAL",
    "Denver Nuggets": "DEN",
    "Detroit Pistons": "DET",
    "Golden State Warriors": "GSW",
    "Houston Rockets": "HOU",
    "Indiana Pacers": "IND",
    "Los Angeles Clippers": "LAC",
    "Los Angeles Lakers": "LAL",
    "Memphis Grizzlies": "MEM",
    "Miami Heat": "MIA",
    "Milwaukee Bucks": "MIL",
    "Minnesota Timberwolves": "MIN",
    "New Orleans Pelicans": "NOP",
    "New York Knicks": "NYK",
    "Oklahoma City Thunder": "OKC",
    "Orlando Magic": "ORL",
    "Philadelphia 76ers": "PHI",
    "Phoenix Suns": "PHX",
    "Portland Trail Blazers": "POR",
    "Sacramento Kings": "SAC",
    "San Antonio Spurs": "SAS",
    "Toronto Raptors": "TOR",
    "Utah Jazz": "UTA",
    "Washington Wizards": "WAS",
}

# WNBA: The Odds API full team names → ESPN team abbreviations (so odds-derived
# team codes match the codes ESPN stats/positions use, keeping opponent and
# game-status mapping consistent). Codes verified against ESPN's WNBA teams
# endpoint. Includes the 2025–26 expansion clubs (Golden State, Toronto,
# Portland) so the map stays valid as the league grows.
# TODO: verify the exact Odds API display strings once a WNBA slate is live
# (these follow ESPN's "City Nickname" naming, which the Odds API also uses).
WNBA_TEAM_NAME_TO_CODE = {
    "Atlanta Dream": "ATL",
    "Chicago Sky": "CHI",
    "Connecticut Sun": "CON",
    "Dallas Wings": "DAL",
    "Golden State Valkyries": "GS",
    "Indiana Fever": "IND",
    "Las Vegas Aces": "LV",
    "Los Angeles Sparks": "LA",
    "Minnesota Lynx": "MIN",
    "New York Liberty": "NY",
    "Phoenix Mercury": "PHX",
    "Portland Fire": "POR",
    "Seattle Storm": "SEA",
    "Toronto Tempo": "TOR",
    "Washington Mystics": "WSH",
}

# MLB: The Odds API full team names → ESPN abbreviations (lowercased when used
# to build ESPN logo URLs). Codes follow ESPN's MLB team set.
# TODO: verify exact Odds API display strings against a live MLB slate; the A's
# relocation means the Odds API may list "Athletics" rather than "Oakland
# Athletics", so both are mapped.
MLB_TEAM_NAME_TO_CODE = {
    "Arizona Diamondbacks": "ARI",
    "Atlanta Braves": "ATL",
    "Baltimore Orioles": "BAL",
    "Boston Red Sox": "BOS",
    "Chicago Cubs": "CHC",
    "Chicago White Sox": "CHW",
    "Cincinnati Reds": "CIN",
    "Cleveland Guardians": "CLE",
    "Colorado Rockies": "COL",
    "Detroit Tigers": "DET",
    "Houston Astros": "HOU",
    "Kansas City Royals": "KC",
    "Los Angeles Angels": "LAA",
    "Los Angeles Dodgers": "LAD",
    "Miami Marlins": "MIA",
    "Milwaukee Brewers": "MIL",
    "Minnesota Twins": "MIN",
    "New York Mets": "NYM",
    "New York Yankees": "NYY",
    "Athletics": "OAK",
    "Oakland Athletics": "OAK",
    "Philadelphia Phillies": "PHI",
    "Pittsburgh Pirates": "PIT",
    "San Diego Padres": "SD",
    "San Francisco Giants": "SF",
    "Seattle Mariners": "SEA",
    "St. Louis Cardinals": "STL",
    "Tampa Bay Rays": "TB",
    "Texas Rangers": "TEX",
    "Toronto Blue Jays": "TOR",
    "Washington Nationals": "WSH",
}

# NFL: The Odds API full team names → ESPN abbreviations. Codes follow ESPN's
# NFL team set (JAX, LAR/LAC, LV, WSH).
# TODO: verify exact Odds API display strings against a live NFL slate.
NFL_TEAM_NAME_TO_CODE = {
    "Arizona Cardinals": "ARI",
    "Atlanta Falcons": "ATL",
    "Baltimore Ravens": "BAL",
    "Buffalo Bills": "BUF",
    "Carolina Panthers": "CAR",
    "Chicago Bears": "CHI",
    "Cincinnati Bengals": "CIN",
    "Cleveland Browns": "CLE",
    "Dallas Cowboys": "DAL",
    "Denver Broncos": "DEN",
    "Detroit Lions": "DET",
    "Green Bay Packers": "GB",
    "Houston Texans": "HOU",
    "Indianapolis Colts": "IND",
    "Jacksonville Jaguars": "JAX",
    "Kansas City Chiefs": "KC",
    "Las Vegas Raiders": "LV",
    "Los Angeles Chargers": "LAC",
    "Los Angeles Rams": "LAR",
    "Miami Dolphins": "MIA",
    "Minnesota Vikings": "MIN",
    "New England Patriots": "NE",
    "New Orleans Saints": "NO",
    "New York Giants": "NYG",
    "New York Jets": "NYJ",
    "Philadelphia Eagles": "PHI",
    "Pittsburgh Steelers": "PIT",
    "San Francisco 49ers": "SF",
    "Seattle Seahawks": "SEA",
    "Tampa Bay Buccaneers": "TB",
    "Tennessee Titans": "TEN",
    "Washington Commanders": "WSH",
}

# FIFA World Cup: The Odds API country name → ESPN national-team abbreviation.
# Codes verified against ESPN's soccer/fifa.world teams endpoint for the full
# expanded 48-team field. The Odds API names national teams by country, so this
# is a country → code map. Common Odds-API naming variants (e.g. "USA",
# "Turkey", "Korea Republic") are mapped to the same code as the canonical name
# so odds-derived team codes line up with the ESPN stat/opponent codes.
WORLD_CUP_TEAM_NAME_TO_CODE = {
    "Algeria": "ALG", "Argentina": "ARG", "Australia": "AUS", "Austria": "AUT",
    "Belgium": "BEL", "Bosnia-Herzegovina": "BIH", "Bosnia and Herzegovina": "BIH",
    "Brazil": "BRA", "Canada": "CAN", "Cape Verde": "CPV", "Cabo Verde": "CPV",
    "Colombia": "COL", "Congo DR": "COD", "DR Congo": "COD", "Croatia": "CRO",
    "Curaçao": "CUW", "Curacao": "CUW", "Czechia": "CZE", "Czech Republic": "CZE",
    "Ecuador": "ECU", "Egypt": "EGY", "England": "ENG", "France": "FRA",
    "Germany": "GER", "Ghana": "GHA", "Haiti": "HAI", "Iran": "IRN",
    "Iraq": "IRQ", "Ivory Coast": "CIV", "Côte d'Ivoire": "CIV", "Japan": "JPN",
    "Jordan": "JOR", "Mexico": "MEX", "Morocco": "MAR", "Netherlands": "NED",
    "New Zealand": "NZL", "Norway": "NOR", "Panama": "PAN", "Paraguay": "PAR",
    "Portugal": "POR", "Qatar": "QAT", "Saudi Arabia": "KSA", "Scotland": "SCO",
    "Senegal": "SEN", "South Africa": "RSA", "South Korea": "KOR",
    "Korea Republic": "KOR", "Spain": "ESP", "Sweden": "SWE", "Switzerland": "SUI",
    "Tunisia": "TUN", "Türkiye": "TUR", "Turkey": "TUR", "United States": "USA",
    "USA": "USA", "Uruguay": "URU", "Uzbekistan": "UZB",
}

# The Odds API team-name → code map per sport key. Sports without a map (e.g.
# NCAA, with hundreds of teams) fall back to passing the name through unchanged.
TEAM_NAME_TO_CODE_BY_SPORT = {
    "basketball_nba": TEAM_NAME_TO_CODE,
    "basketball_wnba": WNBA_TEAM_NAME_TO_CODE,
    "baseball_mlb": MLB_TEAM_NAME_TO_CODE,
    "americanfootball_nfl": NFL_TEAM_NAME_TO_CODE,
    "soccer_fifa_world_cup": WORLD_CUP_TEAM_NAME_TO_CODE,
    # americanfootball_ncaaf: no map (~130 FBS teams) → names pass through.
}


def team_name_to_code(full_name: str, sport_key: str = "basketball_nba") -> str:
    """Convert an Odds API full team name to its short code for the sport.

    Falls back to the original name when the sport has no map or the name is
    unrecognized (so downstream code still has a usable, if verbose, key).
    """
    mapping = TEAM_NAME_TO_CODE_BY_SPORT.get(sport_key, {})
    return mapping.get(full_name, full_name)


def format_date(date: datetime.date) -> str:
    """Format a date as YYYY-MM-DD with zero-padded month/day."""
    return date.strftime("%Y-%m-%d")


def flatten_json(y):
    """Recursively flatten a nested dict/list structure into a single-level dict."""
    out = {}

    def flatten(x, name=""):
        if type(x) is dict:
            for a in x:
                flatten(x[a], name + a + "_")
        elif type(x) is list:
            i = 0
            for a in x:
                flatten(a, name + str(i) + "_")
                i += 1
        else:
            out[name[:-1]] = x

    flatten(y)
    return out
