"""PropLine request layer: provider selection, market keys, main-line choice."""
import pytest

from scrapers import odds_api


class _Resp:
    def __init__(self, body=None, status=200):
        self._body, self.status_code, self.headers = body, status, {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def json(self):
        return self._body


@pytest.fixture
def propline(monkeypatch):
    calls = []
    reply = {"resp": _Resp([])}

    def fake_get(url, **kw):
        calls.append((url, kw))
        return reply["resp"]

    monkeypatch.setenv("PROPLINE_API_KEY", "pl-key")
    monkeypatch.setattr(odds_api.requests, "get", fake_get)
    return calls, reply


def _ou(player, point, over, under, **extra):
    return [
        {"name": "Over", "description": player, "point": point, "price": over, **extra},
        {"name": "Under", "description": player, "point": point, "price": under, **extra},
    ]


def _odds(*books):
    return {"bookmakers": [{"key": b, "markets": [{"key": m, "outcomes": o}]} for b, m, o in books]}


def test_odds_api_still_used_without_propline_key(monkeypatch):
    urls = []
    monkeypatch.delenv("PROPLINE_API_KEY", raising=False)
    monkeypatch.setattr(odds_api, "get_propline_api_key", lambda: "")
    monkeypatch.setattr(odds_api, "get_odds_api_key", lambda: "old")
    monkeypatch.setattr(odds_api.requests, "get", lambda url, **kw: urls.append(url) or _Resp([]))
    odds_api.get_events("basketball_nba")
    assert urls[0].startswith("https://api.the-odds-api.com/")


def test_key_is_sent_as_header_not_in_url(propline):
    calls, _ = propline
    odds_api.get_events("basketball_nba")
    url, kw = calls[0]
    assert url == "https://api.prop-line.com/v1/sports/basketball_nba/events"
    assert kw["headers"] == {"X-API-Key": "pl-key"}
    assert "pl-key" not in str(kw["params"])
    assert kw["timeout"]


def test_main_line_beats_alternates_even_when_all_unflagged(propline):
    _, reply = propline
    outcomes = (_ou("A Player", 19.5, -300, 230) + _ou("A Player", 24.5, -112, -108)
                + _ou("A Player", 29.5, 240, -310)
                + [{"name": "25+", "description": "A Player", "point": None, "price": 100}])
    reply["resp"] = _Resp(_odds(("draftkings", "player_points", outcomes)))
    assert odds_api.get_event_props("1") == [
        {"type": "Total Points", "player": "A Player", "spread": 24.5,
         "price": -112, "under_price": -108, "book": "draftkings"}]


def test_prefers_draftkings_then_falls_back(propline):
    _, reply = propline
    fd = ("fanduel", "player_points", _ou("P", 10.5, -110, -110))
    dk = ("draftkings", "player_points", _ou("P", 11.5, -110, -110))
    reply["resp"] = _Resp(_odds(fd, dk))
    assert odds_api.get_event_props("1")[0]["spread"] == 11.5
    reply["resp"] = _Resp(_odds(fd))
    assert odds_api.get_event_props("1")[0]["spread"] == 10.5


def test_mlb_runs_market_is_translated_both_ways(propline):
    calls, reply = propline
    reply["resp"] = _Resp(_odds(("draftkings", "batter_runs", _ou("B", 0.5, 110, -140))))
    props = odds_api.get_event_props("1", sport_key="baseball_mlb")
    requested = calls[0][1]["params"]["markets"].split(",")
    assert "batter_runs" in requested and "batter_runs_scored" not in requested
    assert [(p["type"], p["player"], p["spread"]) for p in props] == [("Runs", "B", 0.5)]


def test_unknown_sport_is_empty_and_bad_key_or_limit_raises(propline):
    _, reply = propline
    reply["resp"] = _Resp(status=404)
    assert odds_api.get_events("soccer_fifa_world_cup") == []
    for status in (401, 429):
        reply["resp"] = _Resp(status=status)
        with pytest.raises(odds_api.OddsAPIQuotaError):
            odds_api.get_events("basketball_nba")


def test_alternate_lines_lookup(propline):
    calls, reply = propline
    outcomes = _ou("P", 24.5, -110, -110) + _ou("P", 19.5, -300, 230, line_type="alternate")
    reply["resp"] = _Resp(_odds(("draftkings", "player_points", outcomes)))
    rows = odds_api.get_event_alt_props("1", "P", "player_points_alternate")
    assert [r["line"] for r in rows] == [19.5, 24.5]
    assert calls[0][1]["params"]["markets"] == "player_points"
