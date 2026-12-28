"""Projections rise when regular teammates are newly out. No network."""
import pandas as pd
import pytest

import teammates
from analysis import analyze_stat
from backend.providers.live import LiveProvider

DAYS = pd.date_range("2026-11-01", periods=20, freq="2D")


def _log(name, points, minutes, days=DAYS, team="AAA"):
    return [{"name": name, "team-code": team, "position": "SG", "opponent": "BBB", "gameday": d,
             "minutes": float(minutes), "points": float(points), "rebounds": 5.0, "assists": 5.0,
             "threes": 2.0, "steals": 1.0, "blocks": 0.0} for d in days]


def _team(star_days=DAYS, star_minutes=35):
    rows = _log("Star", 28, star_minutes, star_days)
    for n in ("Mate", "Third", "Fourth"):
        rows += _log(n, 15, 30)
    df = pd.DataFrame(rows)
    df["rank"] = df.groupby("name")["gameday"].rank(ascending=False)
    return df


def test_newly_missing_star_lifts_teammates_in_proportion():
    lift = teammates.lifts(_team(), ["Star"])["AAA"]
    assert lift["points"] == pytest.approx(1 + 0.55 * 28 / 112)
    assert "steals" not in lift


def test_long_absence_is_mostly_already_in_the_averages():
    fresh = teammates.lifts(_team(), ["Star"])["AAA"]["points"]
    old = teammates.lifts(_team(star_days=DAYS[:10]), ["Star"])["AAA"]["points"]
    assert 1 < old < 1 + (fresh - 1) / 5


def test_bench_players_and_unknown_names_change_nothing():
    assert teammates.lifts(_team(star_minutes=9), ["Star"]) == {}
    assert teammates.lifts(_team(), ["Nobody"]) == {}
    assert teammates.lifts(pd.DataFrame(), ["Star"]) == {}


def test_a_newcomers_old_games_are_not_team_games():
    df = _team()
    extra = pd.DataFrame(_log("Newcomer", 10, 25, DAYS + pd.Timedelta("1D")))
    both = teammates.lifts(pd.concat([df, extra]), ["Star"])
    assert both == teammates.lifts(df, ["Star"])


def test_lift_is_capped():
    df = _team()
    assert teammates.lifts(df, ["Star", "Mate", "Third", "Fourth"])["AAA"]["points"] == teammates.MAX_LIFT


def test_only_players_not_expected_to_play_count():
    report = pd.DataFrame({"name": ["A", "B", "C", "D"], "status_short": ["OUT", "DTD", "DBT", "ACT"]})
    assert teammates.out_players(report) == ["A", "C"]
    assert teammates.out_players(pd.DataFrame()) == []


def test_lift_reaches_the_projection_and_can_change_the_side():
    props = pd.DataFrame({"name": ["Mate"], "type": ["player_points"], "spread": [15.5]})
    def run(lifts):
        return analyze_stat("points", "player_points", _team(), props, {"AAA": "BBB"},
                            pd.DataFrame(), teammate_lifts=lifts).iloc[0]
    assert run(None)["projection"] == pytest.approx(15 * teammates.BASELINE)
    lifted = run(teammates.lifts(_team(), ["Star"]))
    assert lifted["projection"] == pytest.approx(15 * teammates.BASELINE * lifted["teammate_lift"])
    assert lifted["projection"] > 15.5
    pick = LiveProvider()._row_to_pick("basketball_nba", "points", "Points", lifted, {})
    assert pick.projection == round(lifted["projection"], 2)
    assert pick.recommendation.side == "over"


def test_only_the_measured_nba_stats_are_adjusted():
    assert teammates.adjust("americanfootball_nfl", "receptions", 1.0) == 1
    assert teammates.adjust(teammates.SPORT, "blocks", 1.0) == 1


def test_no_score_earns_a_strong_label():
    for side in ("over", "under"):
        rec = LiveProvider._recommend(side)
        assert (rec.side, rec.label) == (side, f"Lean {side.capitalize()}")
