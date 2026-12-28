"""Pick log: save every pick before kickoff, grade it afterwards, explain misses.

    python pick_log.py save     # log every prop for today's games not yet started
    python pick_log.py check    # same as save, but only prints totals
    python pick_log.py grade    # settle finished games and tag each miss
    python pick_log.py report   # how each confidence band has actually done

Every prop the pipeline can project is logged, not just the ones on the board:
judging only the favorites would hide what the score gets wrong. Each row holds
what was known before kickoff, both confidence formulas, and later the result.

Storage is a private Supabase table (pick_log_schema.sql). This repo is public
and PropLine's terms don't allow republishing its data in bulk, so never commit
the log. Set PICK_LOG_FILE to use a local JSON file instead (gitignored).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from zoneinfo import ZoneInfo

import requests

ET = ZoneInfo("America/New_York")
SPORTS = ["americanfootball_nfl", "basketball_nba"]
TIMEOUT = 30

# Leave a game alone until this long after kickoff, so partial box scores are
# never graded. After VOID_AFTER, a player missing from the box score is void.
FINAL_AFTER = dt.timedelta(hours=5)
VOID_AFTER = dt.timedelta(hours=36)

# --- storage ----------------------------------------------------------------

class SupabaseStore:
    def __init__(self, url: str, key: str):
        self.url = f"{url.rstrip('/')}/rest/v1/pick_log"
        self.headers = {"apikey": key, "Authorization": f"Bearer {key}"}

    def rows(self, **filters) -> list[dict]:
        """Rows matching column=value filters (paged: the API caps each reply)."""
        out, page = [], 1000
        params = {k: f"eq.{v}" for k, v in filters.items()}
        while True:
            resp = requests.get(
                self.url, headers=self.headers, timeout=TIMEOUT,
                params={**params, "select": "*", "order": "id", "limit": page, "offset": len(out)},
            )
            resp.raise_for_status()
            batch = resp.json()
            out += batch
            if not batch:
                return out

    def upsert(self, rows: list[dict]) -> None:
        for i in range(0, len(rows), 500):
            resp = requests.post(
                self.url, params={"on_conflict": "id"}, json=rows[i:i + 500], timeout=TIMEOUT,
                headers={**self.headers, "Prefer": "resolution=merge-duplicates,return=minimal"},
            )
            if not resp.ok:
                # Only the summary: the workflow log is public, the rows aren't.
                raise RuntimeError(f"Supabase rejected the save ({resp.status_code}): "
                                   f"{resp.json().get('message', '')}")


class FileStore:
    def __init__(self, path: str):
        self.path = path

    def _load(self) -> dict:
        if not os.path.exists(self.path):
            return {}
        with open(self.path, encoding="utf-8") as f:
            return {r["id"]: r for r in json.load(f)}

    def rows(self, **filters) -> list[dict]:
        return [r for r in self._load().values()
                if all(r.get(k) == v for k, v in filters.items())]

    def upsert(self, rows: list[dict]) -> None:
        data = self._load()
        for r in rows:
            data[r["id"]] = {**data.get(r["id"], {}), **r}
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(list(data.values()), f, indent=1)


def get_store():
    if os.environ.get("PICK_LOG_FILE"):
        return FileStore(os.environ["PICK_LOG_FILE"])
    url, key = os.environ.get("SUPABASE_URL"), os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    if url and key:
        return SupabaseStore(url, key)
    raise SystemExit("Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY (or PICK_LOG_FILE).")


# --- helpers ----------------------------------------------------------------

def _clean(value):
    """NaN and numpy scalars -> plain JSON values."""
    if hasattr(value, "item"):
        value = value.item()
    return None if value is None or value != value else value


def _round(value, digits=2):
    value = _clean(value)
    return None if value is None else round(float(value), digits)


def _parse_time(value: str) -> dt.datetime:
    t = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def pick_id(source, date, player, stat) -> str:
    return "|".join([source, str(date), player, stat])


# --- save -------------------------------------------------------------------

def build_rows(sport: str, now: dt.datetime) -> list[dict]:
    """One row per projectable prop in today's games that haven't kicked off."""
    import pandas as pd
    import teammates
    from analysis import analyze_stat
    from config import TEAM_CODE_MAP, stat_configs_for, team_name_to_code
    from data import match_prop_names, prepare_props, prepare_stats
    from scrapers.espn import name_tokens
    from scrapers.odds_api import get_event_props, get_events_for_date
    from scrapers.sources import get_defense_by_position, get_injury_report, get_positions, get_season_stats

    today = now.astimezone(ET).date()
    events = [e for e in get_events_for_date(today, sport) if _parse_time(e["commence_time"]) > now]
    if not events:
        return []

    raw, games, event_by_team = [], {}, {}
    for e in events:
        home, away = (team_name_to_code(e[k], sport) for k in ("home_team", "away_team"))
        games[home], games[away] = away, home
        event_by_team[home] = event_by_team[away] = e
        raw += get_event_props(e["id"], sport_key=sport)
    if not raw:
        return []

    raw = pd.DataFrame(raw)
    props = prepare_props(raw)
    prices = {(r["type"], name_tokens(r["player"]), float(r["spread"])): r for r in raw.to_dict("records")}
    teams, players = list(games), sorted(raw["player"].dropna().unique())
    injuries = get_injury_report(sport)
    # Players who are out have no props, but their stats say what's missing.
    out = teammates.out_players(injuries) if sport == teammates.SPORT else []
    stats = prepare_stats(
        get_season_stats(sport, team_codes=teams, player_names=players + out),
        get_positions(sport, team_codes=teams),
    )
    if stats.empty:
        return []
    props = match_prop_names(props, stats)
    defense = get_defense_by_position(sport)
    if not defense.empty:
        ours = {TEAM_CODE_MAP.get(t, t) for t in defense["team"]}
        missing = sorted(set(teams) - ours)
        print(f"  defense ranks loaded; teams without one: {missing or 'none'}")
    lifts = teammates.lifts(stats, out)
    if not injuries.empty:  # ESPN also lists healthy players, as "Active"
        injuries = injuries[injuries["status"] != "Active"]
    injured = {} if injuries.empty else injuries.drop_duplicates("name").set_index("name").to_dict("index")

    rows = []
    for stat, prop_type, label in stat_configs_for(sport):
        result = analyze_stat(stat, prop_type, stats, props, games, defense,
                              game_date=today, sport_key=sport, teammate_lifts=lifts)
        for r in result.to_dict("records"):
            event = event_by_team.get(r["team-code"])
            if event is None or _clean(r["projection"]) is None:
                continue
            line = float(r["spread"])
            price = prices.get((prop_type, name_tokens(r["name"]), line), {})
            injury = injured.get(r["name"], {})
            rows.append({
                "id": pick_id("model", today, r["name"], stat),
                "source": "model", "sport": sport, "date": str(today),
                "event_id": str(event["id"]), "commence_time": event["commence_time"],
                "player": r["name"], "team": r["team-code"], "opponent": r["opponent"],
                "stat": stat, "stat_label": label,
                "line": line, "open_line": line,
                "price_over": _clean(price.get("price")), "price_under": _clean(price.get("under_price")),
                "book": price.get("book"),
                "side": "over" if r["projection"] >= line else "under",
                "projection": _round(r["projection"]),
                "confidence": _round(r["confidence"], 1), "confidence_v1": _round(r["confidence_v1"], 1),
                "over_rate": _round((r["hit%"] or 0) / 100, 3), "games": None if _clean(r["games"]) is None else int(r["games"]),
                "std_dev": _round(r["std_dev"]),
                "usage_recent": _round(r["usage_recent"]),
                "usage_season": _round(r["usage_season"]),
                "teammate_lift": _round(r["teammate_lift"], 3),
                "injury_status": injury.get("status") or None,
                "on_board": False, "review_rank": None, "note": None,
                "saved_at": now.isoformat(timespec="seconds"),
                "actual": None, "usage_actual": None, "result": "pending",
                "miss_reason": None, "graded_at": None,
            })

    # The board shows each player's single highest-confidence stat.
    best = {}
    for row in rows:
        if row["player"] not in best or row["confidence"] > best[row["player"]]["confidence"]:
            best[row["player"]] = row
    for row in best.values():
        row["on_board"] = True
    return rows


def save(store, sport: str, now: dt.datetime) -> int:
    """Log the slate. Later runs refresh games that haven't started, so the last
    save before kickoff is the one that gets graded; the first line is kept."""
    rows = build_rows(sport, now)
    if rows:
        before = {r["id"]: r for r in store.rows(sport=sport, date=rows[0]["date"])}
        for row in rows:
            if row["id"] in before:
                row["open_line"] = before[row["id"]]["open_line"]
        store.upsert(rows)
    return len(rows)


# --- grade ------------------------------------------------------------------

def settle(side: str, line: float, actual: float) -> str:
    if actual == line:
        return "push"
    return "won" if (actual > line) == (side == "over") else "lost"


def miss_reason(row: dict) -> str:
    """Most likely explanation for a losing pick, from simple rules.

    First match wins. These are leads to look into, not proof of a cause.
    """
    over = row["side"] == "over"
    season, recent, actual = (row.get(k) for k in ("usage_season", "usage_recent", "usage_actual"))
    if over and row.get("injury_status"):
        return "injured"
    if season:
        if over and actual is not None and actual <= 0.4 * season:
            return "barely_used"
        if over and recent is not None and recent <= 0.6 * season:
            return "role_shrank"
        if not over and recent is not None and recent >= 1.4 * season:
            return "role_grew"
        if not over and actual is not None and actual >= 1.5 * season:
            return "used_more_than_usual"
    if abs(row["actual"] - row["line"]) <= max(1.0, 0.1 * row["line"]):
        return "near_miss"
    rate = row.get("over_rate")
    if rate is not None and (rate < 0.5 if over else rate > 0.5):
        return "average_was_misleading"
    return "projection_off"


def grade(store, sport: str, now: dt.datetime) -> dict:
    from analysis import USAGE_STAT
    from scrapers.espn import name_tokens
    from scrapers.sources import get_season_stats

    due = [r for r in store.rows(sport=sport, result="pending")
           if now - _parse_time(r["commence_time"]) >= FINAL_AFTER]
    counts = {"won": 0, "lost": 0, "push": 0, "void": 0, "waiting": 0}
    if not due:
        return counts
    stats = get_season_stats(
        sport, team_codes=sorted({r["team"] for r in due}), player_names=sorted({r["player"] for r in due}),
    )
    logs: dict = {}
    for g in stats.to_dict("records"):
        logs.setdefault(name_tokens(g["name"]), []).append(g)

    def box_score(row):
        kickoff = _parse_time(row["commence_time"]).replace(tzinfo=None)
        for g in logs.get(name_tokens(row["player"]), []):
            if abs(g["gameday"].to_pydatetime() - kickoff) < dt.timedelta(hours=12):
                return g
        return None

    boxes = {r["id"]: box_score(r) for r in due}
    # Only call a player absent if the same game's box score clearly loaded.
    loaded = {r["event_id"] for r in due if boxes[r["id"]]}
    done = []
    for row in due:
        box = boxes[row["id"]]
        if box is None:
            if row["event_id"] in loaded and now - _parse_time(row["commence_time"]) >= VOID_AFTER:
                row["result"] = "void"
            else:
                counts["waiting"] += 1
                continue
        else:
            row["actual"] = float(box[row["stat"]])
            row["usage_actual"] = _clean(box.get(USAGE_STAT.get(row["stat"], "")))
            row["result"] = settle(row["side"], row["line"], row["actual"])
            if row["result"] == "lost":
                row["miss_reason"] = miss_reason(row)
        row["graded_at"] = now.isoformat(timespec="seconds")
        counts[row["result"]] += 1
        done.append(row)
    if done:
        store.upsert(done)
    return counts


# --- report -----------------------------------------------------------------

MIN_SAMPLE = 300  # graded picks before the formula should be tuned on results


def _record(rows: list[dict]) -> str:
    won = sum(r["result"] == "won" for r in rows)
    lost = sum(r["result"] == "lost" for r in rows)
    n = won + lost
    if not n:
        return "0-0 | - | -"
    margin = 1.96 * (0.25 / n) ** 0.5
    return f"{won}-{lost} | {won / n:.0%} | ±{margin:.0%}"


def report(store, sport: str) -> str:
    """Markdown summary. Totals only, so it is safe in public workflow logs."""
    graded = [r for r in store.rows(sport=sport) if r["result"] in ("won", "lost")]
    model = [r for r in graded if r["source"] == "model"]
    review = [r for r in graded if r["source"] == "review"]
    head = "| | Record | Win rate | Margin |\n|---|---|---|---|"
    out = [f"## Pick log: {sport}", f"{len(model)} graded model picks. Break-even at -110 is about 52.4%.", ""]
    if len(model) < MIN_SAMPLE:
        out += [f"**Too early to tune the formula** (waiting for {MIN_SAMPLE}).", ""]
    out += [head, f"| All model picks | {_record(model)} |",
            f"| On the board | {_record([r for r in model if r['on_board']])} |",
            f"| Reviewed picks | {_record(review)} |", ""]
    for key, name in (("confidence", "New confidence"), ("confidence_v1", "Old confidence")):
        out += [f"### {name}", head]
        for lo, hi in ((0, 20), (20, 40), (40, 55), (55, 72), (72, 101)):
            band = [r for r in model if r[key] is not None and lo <= r[key] < hi]
            out.append(f"| {lo}-{min(hi, 100)} | {_record(band)} |")
        days: dict = {}
        for r in model:
            if r[key] is not None:
                days.setdefault(r["date"], []).append(r)
        top = [r for rs in days.values() for r in sorted(rs, key=lambda r: -r[key])[:5]]
        out += [f"| Top 5 each day | {_record(top)} |", ""]
    misses: dict = {}
    for r in model:
        if r["miss_reason"]:
            misses[r["miss_reason"]] = misses.get(r["miss_reason"], 0) + 1
    if misses:
        out += ["### Why picks missed", "| Reason | Picks |", "|---|---|"]
        out += [f"| {k.replace('_', ' ')} | {v} |" for k, v in sorted(misses.items(), key=lambda kv: -kv[1])]
    return "\n".join(out)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["save", "check", "grade", "report"])
    parser.add_argument("--sport", choices=SPORTS, help="default: every sport")
    args = parser.parse_args(argv)
    store, now = get_store(), dt.datetime.now(dt.timezone.utc)
    failed = False
    for sport in [args.sport] if args.sport else SPORTS:
        try:
            if args.command == "save":
                print(f"{sport}: saved {save(store, sport, now)} picks.")
            elif args.command == "check":  # totals only: the workflow log is public
                rows = build_rows(sport, now)
                lifted = {r["team"]: r["teammate_lift"] for r in rows if r["teammate_lift"] > 1}
                print(f"{sport}: {len(rows)} picks ready, nothing saved. "
                      f"Overs {sum(r['side'] == 'over' for r in rows)}, "
                      f"teams with regulars newly out {len(lifted)}, "
                      f"biggest lift {max([r['teammate_lift'] for r in rows], default=1):.2f}.")
            elif args.command == "grade":
                counts = grade(store, sport, now)
                print(f"{sport}: graded", ", ".join(f"{k} {v}" for k, v in counts.items()))
            else:
                print(report(store, sport), "\n")
        except Exception as exc:  # one sport's outage shouldn't cost the other
            print(f"{sport}: failed ({type(exc).__name__}: {str(exc)[:200]})")
            failed = True
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
