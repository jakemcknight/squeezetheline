"""Pick log: save before kickoff, grade after, explain misses. No network."""
import datetime as dt

import pandas as pd
import pytest

import pick_log
from scrapers import odds_api, sources

NFL = "americanfootball_nfl"
UTC = dt.timezone.utc
KICKOFF = dt.datetime(2026, 12, 27, 1, 0, tzinfo=UTC)  # 8pm ET on Dec 26
BEFORE = KICKOFF - dt.timedelta(hours=2)


def _game(name, day, yards, targets, team="WSH", opp="MIN"):
    row = {k: 0.0 for k in ("pass_yards", "pass_tds", "completions", "pass_attempts", "interceptions",
                            "rush_yards", "rush_attempts", "rush_tds", "receptions", "receiving_tds")}
    return {**row, "name": name, "team-code": team, "opponent": opp, "minutes": 1.0,
            "gameday": pd.Timestamp(day), "receiving_yards": float(yards), "targets": float(targets)}


@pytest.fixture
def world(monkeypatch, tmp_path):
    state = {
        "line": 41.5,
        "games": [_game("Stefon Diggs", f"2026-11-{d:02d} 18:00", y, 7)
                  for d, y in ((1, 60), (8, 50), (15, 45), (22, 70), (29, 30))]
        + [_game("Bench Guy", f"2026-11-{d:02d} 18:00", 20, t)
           for d, t in ((1, 8), (8, 8), (15, 1), (22, 1), (29, 1))],
        "events": [
            {"id": "77", "home_team": "Minnesota Vikings", "away_team": "Washington Commanders",
             "commence_time": "2026-12-27T01:00:00Z"},
            {"id": "66", "home_team": "Indianapolis Colts", "away_team": "Cincinnati Bengals",
             "commence_time": "2026-12-26T21:30:00Z"},
        ],
        "asked": [],
    }

    def props(event_id, **kw):
        state["asked"].append(event_id)
        return [
            {"type": "Receiving Yards", "player": "Stefon Diggs", "spread": state["line"],
             "price": -115, "under_price": -105, "book": "draftkings"},
            {"type": "Receiving Yards", "player": "Bench Guy", "spread": 9.5,
             "price": -110, "under_price": -110, "book": "draftkings"},
        ]

    positions = pd.DataFrame([{"name": n, "position": "WR", "player_id": i, "player_url": ""}
                              for i, n in enumerate(("Stefon Diggs", "Bench Guy"))])
    monkeypatch.setattr(odds_api, "get_events", lambda sport: state["events"])
    monkeypatch.setattr(odds_api, "get_event_props", props)
    monkeypatch.setattr(sources, "get_season_stats", lambda *a, **k: pd.DataFrame(state["games"]))
    monkeypatch.setattr(sources, "get_positions", lambda *a, **k: positions)
    monkeypatch.setattr(sources, "get_injury_report", lambda *a, **k: pd.DataFrame([
        {"name": "Stefon Diggs", "status": "Active"}, {"name": "Bench Guy", "status": "Questionable"}]))
    return state, pick_log.FileStore(str(tmp_path / "log.json"))


def test_save_then_grade_round_trip(world):
    state, store = world
    assert pick_log.save(store, NFL, BEFORE) == 2
    assert state["asked"] == ["77"]  # the 4:30 game had already started
    diggs = next(r for r in store.rows() if r["player"] == "Stefon Diggs")
    assert (diggs["line"], diggs["side"], diggs["result"]) == (41.5, "over", "pending")
    assert (diggs["price_over"], diggs["price_under"]) == (-115, -105)
    assert (diggs["over_rate"], diggs["games"]) == (0.8, 5)
    assert type(diggs["games"]) is int  # the database rejects 5.0
    assert diggs["date"] == "2026-12-26"  # ET date although kickoff is the 27th in UTC
    assert diggs["on_board"] and diggs["confidence"] and diggs["confidence_v1"]

    # A later run before kickoff takes the new line and keeps the first one.
    state["line"] = 44.5
    pick_log.save(store, NFL, BEFORE + dt.timedelta(hours=1))
    diggs = next(r for r in store.rows() if r["player"] == "Stefon Diggs")
    assert (diggs["line"], diggs["open_line"]) == (44.5, 41.5)

    # Mid-game: nothing is graded.
    state["games"].append(_game("Stefon Diggs", "2026-12-27 01:00", 74, 9))
    assert pick_log.grade(store, NFL, KICKOFF + dt.timedelta(hours=2))["won"] == 0

    state["games"].append(_game("Bench Guy", "2026-12-27 01:00", 0, 0))
    counts = pick_log.grade(store, NFL, KICKOFF + dt.timedelta(hours=12))
    assert (counts["won"], counts["lost"]) == (1, 1)
    bench = next(r for r in store.rows() if r["player"] == "Bench Guy")
    assert (diggs["injury_status"], bench["injury_status"]) == (None, "Questionable")
    assert bench["miss_reason"] == "injured"

    # Once started, a new save must not touch settled rows.
    assert pick_log.save(store, NFL, KICKOFF + dt.timedelta(hours=1)) == 0
    assert "Too early to tune" in pick_log.report(store, NFL)


def test_missing_player_is_void_only_when_the_box_score_loaded(world):
    state, store = world
    pick_log.save(store, NFL, BEFORE)
    later = KICKOFF + dt.timedelta(hours=40)
    assert pick_log.grade(store, NFL, later)["waiting"] == 2  # feed has nothing yet
    state["games"].append(_game("Stefon Diggs", "2026-12-27 01:00", 74, 9))
    counts = pick_log.grade(store, NFL, later)
    assert (counts["won"], counts["void"]) == (1, 1)


@pytest.mark.parametrize("side,actual,expected", [
    ("over", 50, "won"), ("over", 30, "lost"), ("under", 30, "won"), ("under", 50, "lost"), ("over", 40, "push"),
])
def test_settle(side, actual, expected):
    assert pick_log.settle(side, 40, actual) == expected


@pytest.mark.parametrize("changes,expected", [
    ({"injury_status": "Questionable"}, "injured"),
    ({"usage_actual": 1}, "barely_used"),
    ({"usage_recent": 2}, "role_shrank"),
    ({"side": "under", "actual": 80, "usage_recent": 12}, "role_grew"),
    ({"side": "under", "actual": 80, "usage_actual": 14}, "used_more_than_usual"),
    ({"actual": 38}, "near_miss"),
    ({"over_rate": 0.3}, "average_was_misleading"),
    ({}, "projection_off"),
])
def test_miss_reasons(changes, expected):
    row = {"side": "over", "line": 40.5, "actual": 20.0, "over_rate": 0.7, "injury_status": None,
           "usage_season": 7, "usage_recent": 7, "usage_actual": 7}
    assert pick_log.miss_reason({**row, **changes}) == expected
