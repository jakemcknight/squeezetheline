"""NBA stats from ESPN: team codes, names, preseason, and the career loader."""
import datetime

import pandas as pd
import pytest

import data
from scrapers import espn, nba_espn


class _Resp:
    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


_NAMES = ["minutes", "threePointFieldGoalsMade-threePointFieldGoalsAttempted",
          "totalRebounds", "assists", "blocks", "steals", "points"]


@pytest.fixture
def fake_espn(monkeypatch):
    asked = []

    def teams(url, **kw):
        listing = [("9", "GS", "Golden State Warriors"), ("18", "NY", "New York Knicks"),
                   ("23", "SAC", "Sacramento Kings")]
        return _Resp({"sports": [{"leagues": [{"teams": [
            {"team": {"id": i, "abbreviation": a, "displayName": d}} for i, a, d in listing]}]}]})

    class Session:
        def get(self, url, **kw):
            asked.append((url, kw.get("params")))
            if url.endswith("/teams/9/roster"):
                return _Resp({"athletes": [
                    {"id": "1", "displayName": "Jimmy Butler III", "position": {"abbreviation": "F"}},
                    {"id": "2", "displayName": "No Props Guy", "position": {"abbreviation": "G"}}]})
            if "/roster" in url:
                return _Resp({"athletes": []})

            def kind(name, eid, pts):
                return {"displayName": name, "categories": [
                    {"events": [{"eventId": eid, "stats": ["30", "2-5", "6", "5", "1", "2", pts]}]}]}
            return _Resp({
                "names": _NAMES,
                "events": {"a": {"gameDate": "2026-12-20T03:00:00Z", "opponent": {"abbreviation": "NY"}},
                           "p": {"gameDate": "2026-10-05T03:00:00Z", "opponent": {"abbreviation": "SA"}}},
                "seasonTypes": [kind("2026-27 Regular Season", "a", "21"), kind("2026-27 Preseason", "p", "3")]})

    monkeypatch.setattr(espn.requests, "get", teams)
    monkeypatch.setattr(espn, "_session", Session)
    return asked


def test_nba_stats_use_our_codes_and_match_suffixed_names(fake_espn):
    df = nba_espn.get_current_season_stats(["GSW", "NYK"], ["Jimmy Butler"])
    assert len(df) == 1  # preseason game left out, player without props not fetched
    g = df.iloc[0]
    assert (g["team-code"], g["opponent"]) == ("GSW", "NYK")
    assert (g["points"], g["pra"], g["threes"]) == (21, 32, 2)
    assert not any("/teams/23/" in url for url, _ in fake_espn)  # "SA"/"SAC" etc. don't collide


def test_suffixed_names_survive_the_join():
    stats = pd.DataFrame([{"name": "Jaren Jackson Jr.", "team-code": "MEM", "minutes": 30.0,
                           "gameday": pd.Timestamp("2026-12-20"), "points": 20.0}])
    positions = pd.DataFrame([{"name": "Jaren Jackson Jr.", "position": "PF"}])
    ready = data.prepare_stats(stats, positions)
    assert len(ready) == 1
    props = pd.DataFrame([{"name": "Jaren Jackson", "type": "Total Points", "spread": 19.5}])
    assert data.match_prop_names(props, ready)["name"].iloc[0] == ready["name"].iloc[0]


def test_career_loader_returns_only_requested_players():
    games = data.load_career_games(["LeBron James"])
    assert set(games["player"]) == {"LeBron James"} and len(games) > 300
    assert data._career_games().memory_usage(deep=True).sum() < 60e6


def test_season_status():
    live = pytest.importorskip("providers.live")
    dec, jul = datetime.date(2026, 12, 26), datetime.date(2027, 7, 1)
    assert live._season_status("americanfootball_nfl", dec) == "in-season"
    assert live._season_status("baseball_mlb", dec) == "offseason"
    assert live._season_status("basketball_nba", jul) == "offseason"
    assert live._season_status("soccer_fifa_world_cup", jul) == "offseason"
