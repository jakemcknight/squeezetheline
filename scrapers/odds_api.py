"""
Fetch player prop lines from PropLine or The Odds API.

PropLine (free, 1,000 requests/day) is used when PROPLINE_API_KEY is set;
otherwise The Odds API is used with ODDS_API_KEY. PropLine's responses follow
The Odds API's shape, so everything past the request layer is shared.

Replaces the Selenium-based Bovada scraper with a fast, stable REST API.
Free tier: 500 credits/month at https://the-odds-api.com

Usage:
    Set your API key in config.py (ODDS_API_KEY), then call get_all_props().
"""

from __future__ import annotations

import datetime

import requests
import pandas as pd
from zoneinfo import ZoneInfo

from config import (
    ODDS_API_BASE, PREFERRED_BOOKMAKER, team_name_to_code, get_odds_api_key,
    SPORTS, DEFAULT_SPORT, PROPLINE_API_BASE, get_propline_api_key,
)

# Map The Odds API market keys to the prop type names used in the analysis.
# Basketball keys feed the projection pipeline (the prop_type strings must match
# STAT_CONFIGS in app.py). Baseball/football keys are display-only: those sports
# have projections=False, so their props are shown as an odds table, not graded
# against a projection. A market not in this map is skipped.
MARKET_MAP = {
    # --- Basketball (NBA/WNBA/NCAAB) ---
    "player_points": "Total Points",
    "player_rebounds": "Total Rebounds",
    "player_assists": "Total Assists",
    "player_points_rebounds_assists": "Total PRA",
    "player_threes": "Total 3PM",
    "player_steals": "Total Steals",
    "player_blocks": "Total Blocks",
    # --- Baseball (MLB) ---
    "batter_hits": "Hits",
    "batter_total_bases": "Total Bases",
    "batter_home_runs": "Home Runs",
    "batter_rbis": "RBIs",
    "batter_runs_scored": "Runs",
    "batter_stolen_bases": "Stolen Bases",
    "batter_walks": "Walks",
    "batter_singles": "Singles",
    "batter_doubles": "Doubles",
    "batter_triples": "Triples",
    "batter_hits_runs_rbis": "Hits+Runs+RBIs",
    "pitcher_strikeouts": "Pitcher Ks",
    "pitcher_hits_allowed": "Hits Allowed",
    "pitcher_earned_runs": "Earned Runs",
    "pitcher_outs": "Outs",
    "pitcher_walks": "Walks Allowed",
    # --- Football (NFL/NCAAF) ---
    "player_pass_yds": "Pass Yards",
    "player_pass_tds": "Pass TDs",
    "player_pass_completions": "Completions",
    "player_pass_attempts": "Pass Attempts",
    "player_pass_interceptions": "Interceptions",
    "player_rush_yds": "Rush Yards",
    "player_rush_attempts": "Rush Attempts",
    "player_rush_tds": "Rush TDs",
    "player_receptions": "Receptions",
    "player_reception_yds": "Receiving Yards",
    "player_reception_tds": "Receiving TDs",
    "player_kicking_points": "Kicking Points",
    # --- Soccer (FIFA World Cup) ---
    # "Shots", "Shots on Target" and assists (reusing "Total Assists") are real
    # over/under lines. "Anytime Goalscorer" and "To Receive a Card" are Yes/No
    # markets the parser rewrites to a synthetic Over-0.5 line on goals / cards
    # (see SOCCER_YES_NO_MARKETS). first/last goalscorer and red-card markets are
    # intentionally NOT mapped — they're event-timing/ordering bets the projection
    # model can't ground in per-player rates, so they're left unsupported.
    "player_goal_scorer_anytime": "Anytime Goalscorer",
    "player_shots": "Shots",
    "player_shots_on_target": "Shots on Target",
    "player_to_receive_card": "To Receive a Card",
}

# Soccer Yes/No prop markets (no numeric line in the feed). We map each to a
# synthetic Over-0.5 line on the matching counting stat so they flow through the
# same over/under pipeline as every other prop: scoring ≥1 goal == "Over 0.5
# goals" == anytime goalscorer; ≥1 card == "Over 0.5 cards". Only the "Yes"
# outcome is kept (its price is the book's implied scorer/card probability).
SOCCER_YES_NO_MARKETS = {"player_goal_scorer_anytime", "player_to_receive_card"}
SYNTHETIC_YESNO_LINE = 0.5

# Odds API sport key -> the markets to request, taken from config.SPORTS so the
# list stays in one place. Defaults to the NBA set for unknown keys.
_MARKETS_BY_KEY = {cfg["key"]: cfg.get("markets", []) for cfg in SPORTS.values()}
_DEFAULT_MARKETS = SPORTS[DEFAULT_SPORT]["markets"]


def markets_for(sport_key: str = "basketball_nba") -> str:
    """Return the comma-separated Odds API markets string for a sport."""
    markets = _MARKETS_BY_KEY.get(sport_key) or _DEFAULT_MARKETS
    return ",".join(markets)

# Alternate-line markets (each line + odds) — these are SGP/parlay-friendly
# markets where bookmakers offer multiple lines at different prices for the
# same stat. Used by the alt-line lookup helper, not the main pipeline.
ALT_MARKET_MAP = {
    "player_points_alternate": "Alt Points",
    "player_rebounds_alternate": "Alt Rebounds",
    "player_assists_alternate": "Alt Assists",
    "player_points_rebounds_assists_alternate": "Alt PRA",
    "player_threes_alternate": "Alt 3PM",
}

# Default (NBA) markets string, kept for backward compatibility. Per-sport
# requests use markets_for(sport_key); don't request every sport's markets at
# once (each costs credits and most won't exist for a given event).
MARKETS = markets_for(DEFAULT_SPORT)

# (connect, read) timeout for every Odds API call. Without one, a stalled
# upstream socket blocks the caller forever (requests' default is no timeout).
ODDS_API_TIMEOUT = (5, 20)

# Timezone for determining game dates (NBA schedule uses Eastern)
EASTERN = ZoneInfo("America/New_York")


class OddsAPIQuotaError(Exception):
    """Raised when the odds provider rejects a request (bad key or quota used up)."""
    pass


# --- PropLine ---------------------------------------------------------------
# Market keys that PropLine names differently from The Odds API.
_PROPLINE_MARKET_ALIASES = {"batter_runs_scored": "batter_runs"}
_PROPLINE_MARKETS_BACK = {v: k for k, v in _PROPLINE_MARKET_ALIASES.items()}

# US sportsbooks to request, in fallback order after PREFERRED_BOOKMAKER. DFS
# apps (PrizePicks, Underdog...) are left out: their lines aren't two-way odds.
_PROPLINE_BOOKS = ["draftkings", "fanduel", "betmgm", "betrivers", "bovada"]


def _using_propline() -> bool:
    return bool(get_propline_api_key())


def _propline_get(path: str, params: dict = None):
    """GET a PropLine path. Returns parsed JSON, or None on 404.

    PropLine answers 404 for a sport it doesn't carry and for an event that has
    dropped off the board; both just mean "no props". The key goes in a header
    so it can't leak into logs through an error message's URL.
    """
    resp = requests.get(
        f"{PROPLINE_API_BASE}{path}", params=params or {},
        headers={"X-API-Key": get_propline_api_key()}, timeout=ODDS_API_TIMEOUT,
    )
    if resp.status_code == 404:
        print(f"  PropLine has nothing at {path} (404)")
        return None
    if resp.status_code == 401:
        raise OddsAPIQuotaError("PropLine rejected the API key (401). Check PROPLINE_API_KEY.")
    if resp.status_code == 429:
        raise OddsAPIQuotaError(
            "PropLine request limit reached (429). The free plan allows 1,000 "
            "requests/day, resetting at 00:00 UTC."
        )
    resp.raise_for_status()
    missing = resp.headers.get("X-PropLine-Missing-Markets")
    if missing:
        print(f"  PropLine has no lines for: {missing}")
    return resp.json()


def _implied(price) -> float | None:
    """American odds -> implied probability."""
    if not price:
        return None
    price = float(price)
    return 100 / (price + 100) if price > 0 else -price / (-price + 100)


def _main_lines(outcomes: list[dict]) -> list[dict]:
    """Keep one Over outcome per player: the main line.

    PropLine can list alternate lines under the same market key, and some books
    flag every line as "main", so line_type alone can't be trusted. The main
    line is the one priced closest to even between Over and Under.
    """
    unders = {
        (o.get("description"), o.get("point")): o.get("price")
        for o in outcomes if o.get("name") == "Under"
    }
    best: dict = {}
    for o in outcomes:
        player, point = o.get("description"), o.get("point")
        if o.get("name") != "Over" or not player or point is None:
            continue
        if o.get("line_type") in ("alternate", "milestone"):
            continue
        over = _implied(o.get("price"))
        under = _implied(unders.get((player, point)))
        if over is None:
            imbalance = 1.0
        elif under is None:
            imbalance = abs(over - 0.5238) + 0.5  # one-sided: rank after two-way
        else:
            imbalance = abs(over - under)
        if player not in best or imbalance < best[player][0]:
            best[player] = (imbalance, {**o, "under_price": unders.get((player, point))})
    return [o for _, o in best.values()]


def _normalize_propline(data: dict) -> dict:
    """Reshape a PropLine odds response into The Odds API's market keys/lines."""
    books = []
    for book in data.get("bookmakers") or []:
        markets = []
        for market in book.get("markets") or []:
            outcomes = _main_lines(market.get("outcomes") or [])
            if outcomes:
                key = market.get("key", "")
                markets.append({"key": _PROPLINE_MARKETS_BACK.get(key, key), "outcomes": outcomes})
        if markets:
            books.append({"key": book.get("key", ""), "markets": markets})
    rank = {b: i for i, b in enumerate(_PROPLINE_BOOKS)}
    books.sort(key=lambda b: rank.get(b["key"], len(rank)))
    return {"bookmakers": books}


def get_events(sport_key: str = "basketball_nba") -> list[dict]:
    """
    Fetch all upcoming events (games) for a sport. This endpoint is free — no
    credit cost.

    Returns a list of dicts with keys: id, home_team, away_team, commence_time.
    """
    if _using_propline():
        return _propline_get(f"/sports/{sport_key}/events") or []

    url = f"{ODDS_API_BASE}/sports/{sport_key}/events"
    resp = requests.get(url, params={"apiKey": get_odds_api_key()}, timeout=ODDS_API_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


# Backwards-compatible alias (NBA was the only sport originally).
def get_nba_events() -> list[dict]:
    return get_events("basketball_nba")


def get_events_for_date(date: datetime.date = None, sport_key: str = "basketball_nba") -> list[dict]:
    """
    Return only the events whose game time falls on the given date (Eastern time).
    Defaults to today.
    """
    if date is None:
        date = datetime.date.today()
    all_events = get_events(sport_key)
    filtered = []
    for event in all_events:
        utc_time = datetime.datetime.fromisoformat(event["commence_time"].replace("Z", "+00:00"))
        eastern_date = utc_time.astimezone(EASTERN).date()
        if eastern_date == date:
            filtered.append(event)
    return filtered


def get_event_alt_props(event_id: str, player: str, stat_market: str,
                        sport_key: str = "basketball_nba") -> list[dict]:
    """Fetch alternate-line offerings for a single event + market.

    Returns a list of {line, price, book} sorted by line.
    Useful for SGP-style alternate-line shopping on the player detail page.
    """
    if _using_propline():
        # Alternate lines sit under the base market key on PropLine.
        try:
            data = _propline_get(f"/sports/{sport_key}/events/{event_id}/odds", {
                "markets": stat_market.replace("_alternate", ""),
                "bookmakers": ",".join(_PROPLINE_BOOKS),
            }) or {}
        except Exception:
            return []
        return _alt_rows(data, player)

    url = f"{ODDS_API_BASE}/sports/{sport_key}/events/{event_id}/odds"
    try:
        resp = requests.get(url, params={
            "apiKey": get_odds_api_key(),
            "regions": "us",
            "markets": stat_market,
            "oddsFormat": "american",
        }, timeout=ODDS_API_TIMEOUT)
        if resp.status_code != 200:
            return []
        data = resp.json()
    except Exception:
        return []
    return _alt_rows(data, player)


def _alt_rows(data: dict, player: str) -> list[dict]:
    """Flatten an odds response into {line, price, book} rows for one player."""
    rows = []
    for book in data.get("bookmakers", []):
        book_key = book.get("key", "")
        for market in book.get("markets", []):
            for outcome in market.get("outcomes", []):
                # Alt markets list each line as a separate "Over" outcome
                if outcome.get("name") != "Over":
                    continue
                if outcome.get("description") != player or outcome.get("point") is None:
                    continue
                rows.append({
                    "line": float(outcome["point"]),
                    "price": int(outcome.get("price") or -110),
                    "book": book_key,
                })
    rows.sort(key=lambda r: r["line"])
    return rows


def _outcome_line(market_key: str, outcome: dict):
    """Extract (player, spread) from a single odds outcome, or None to skip.

    Over/under markets contribute their "Over" outcome (carrying a numeric
    point). Soccer Yes/No markets (SOCCER_YES_NO_MARKETS) have no point, so we
    take the "Yes" outcome and synthesize an Over-0.5 line on the matching stat.
    """
    name = outcome.get("name")
    if market_key in SOCCER_YES_NO_MARKETS:
        if name != "Yes":
            return None
        return outcome.get("description"), SYNTHETIC_YESNO_LINE
    if name == "Over":
        return outcome.get("description"), outcome.get("point")
    return None


def get_event_props(event_id: str, all_books: bool = False,
                    sport_key: str = "basketball_nba") -> list[dict]:
    """
    Fetch player prop lines for a single event.

    By default returns only the PREFERRED_BOOKMAKER's lines (one entry per
    player/stat). If `all_books=True`, returns one entry per book per
    player/stat with a `book` field for line shopping.

    Returns a list of dicts: {type, player, spread, price, book}, plus
    under_price in single-book mode (None when the provider doesn't pair it).
    """
    if _using_propline():
        markets = [_PROPLINE_MARKET_ALIASES.get(m, m) for m in markets_for(sport_key).split(",")]
        data = _propline_get(f"/sports/{sport_key}/events/{event_id}/odds", {
            "markets": ",".join(markets),
            "bookmakers": ",".join(_PROPLINE_BOOKS),
        })
        return _parse_props(_normalize_propline(data or {}), all_books)

    url = f"{ODDS_API_BASE}/sports/{sport_key}/events/{event_id}/odds"
    resp = requests.get(url, params={
        "apiKey": get_odds_api_key(),
        "regions": "us",
        "markets": markets_for(sport_key),
        "oddsFormat": "american",
    }, timeout=ODDS_API_TIMEOUT)

    # Surface remaining quota for diagnostics
    remaining = resp.headers.get("x-requests-remaining")
    used = resp.headers.get("x-requests-used")
    if remaining is not None:
        print(f"  Odds API credits — used: {used}, remaining: {remaining}")

    if resp.status_code == 401:
        # Most common cause: monthly credit limit exhausted.
        # The events endpoint is free, props endpoint costs ~7 credits per game.
        raise OddsAPIQuotaError(
            f"The Odds API rejected the request (401). "
            f"Remaining credits: {remaining}. Most likely your monthly "
            f"credit allowance is exhausted — visit https://the-odds-api.com to check "
            f"or upgrade your plan."
        )
    resp.raise_for_status()
    return _parse_props(resp.json(), all_books)


def _parse_props(data: dict, all_books: bool) -> list[dict]:
    """Turn an event-odds response into the prop rows described above."""
    bookmakers = data.get("bookmakers", [])
    if not bookmakers:
        return []

    if all_books:
        # Return outcomes from every bookmaker
        props = []
        for book in bookmakers:
            book_key = book.get("key", "")
            for market in book.get("markets", []):
                prop_type = MARKET_MAP.get(market["key"])
                if prop_type is None:
                    continue
                for outcome in market.get("outcomes", []):
                    parsed = _outcome_line(market["key"], outcome)
                    if parsed is None:
                        continue
                    player, spread = parsed
                    props.append({
                        "type": prop_type,
                        "player": player,
                        "spread": spread,
                        "price": outcome.get("price"),
                        "book": book_key,
                    })
        return props

    # Single-book mode: prefer DraftKings, fall back to whatever is available
    book = None
    for b in bookmakers:
        if b["key"] == PREFERRED_BOOKMAKER:
            book = b
            break
    if book is None:
        book = bookmakers[0]

    props = []
    for market in book.get("markets", []):
        prop_type = MARKET_MAP.get(market["key"])
        if prop_type is None:
            continue
        for outcome in market.get("outcomes", []):
            parsed = _outcome_line(market["key"], outcome)
            if parsed is None:
                continue
            player, spread = parsed
            props.append({
                "type": prop_type,
                "player": player,
                "spread": spread,
                "price": outcome.get("price"),
                "under_price": outcome.get("under_price"),
                "book": book["key"],
            })
    return props


def _team_code(full_name: str, sport_key: str = "basketball_nba") -> str:
    """Convert a full team name to its short code for the given sport."""
    return team_name_to_code(full_name, sport_key)


def get_todays_teams(date: datetime.date = None, sport_key: str = "basketball_nba") -> list[str]:
    """Return a list of team codes playing on the given date."""
    events = get_events_for_date(date, sport_key)
    teams = []
    for event in events:
        teams.append(_team_code(event["away_team"], sport_key))
        teams.append(_team_code(event["home_team"], sport_key))
    return teams


def get_todays_games(date: datetime.date = None, sport_key: str = "basketball_nba") -> dict[str, str]:
    """Return a dict mapping each team code to its opponent for the given date."""
    events = get_events_for_date(date, sport_key)
    games = {}
    for event in events:
        away = _team_code(event["away_team"], sport_key)
        home = _team_code(event["home_team"], sport_key)
        games[away] = home
        games[home] = away
    return games


def get_game_times(date: datetime.date = None, sport_key: str = "basketball_nba") -> dict[str, str]:
    """Return a dict mapping each team code to its game's commence_time (ISO string)."""
    events = get_events_for_date(date, sport_key)
    times = {}
    for event in events:
        commence = event.get("commence_time", "")
        if not commence:
            continue
        away = _team_code(event["away_team"], sport_key)
        home = _team_code(event["home_team"], sport_key)
        times[away] = commence
        times[home] = commence
    return times


def get_all_props(date: datetime.date = None, all_books: bool = False,
                  sport_key: str = "basketball_nba") -> pd.DataFrame:
    """
    Fetch player prop lines for all games on the given date.

    By default returns one row per player/stat (preferred book only).
    With `all_books=True` returns one row per book per player/stat
    (use for line shopping).

    Returns a DataFrame with columns: type, player, spread (and book, price
    when `all_books=True`).
    """
    events = get_events_for_date(date, sport_key)
    print(f"  Found {len(events)} games on {date or datetime.date.today()}")

    all_props = []
    for event in events:
        home = event.get("home_team", "")
        away = event.get("away_team", "")
        print(f"  Fetching props: {away} @ {home}...")
        event_props = get_event_props(event["id"], all_books=all_books, sport_key=sport_key)
        all_props.extend(event_props)

    print(f"  {len(all_props)} total prop lines fetched")
    if all_props:
        return pd.DataFrame(all_props)
    return pd.DataFrame(columns=["type", "player", "spread"])
