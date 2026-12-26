"""Confidence score: the three faults of the original formula stay fixed."""
import confidence as c


def test_hit_rate_against_the_pick_lowers_confidence():
    # Same over projection; the player clears this line 4 of 13 vs 9 of 13.
    against = c.score(90.8, 79.5, std_dev=47, overs=4, games=13)
    backing = c.score(90.8, 79.5, std_dev=47, overs=9, games=13)
    assert against == 0
    assert backing > 25


def test_unders_mirror_overs():
    over = c.score(24, 20, std_dev=8, overs=9, games=12)
    under = c.score(16, 20, std_dev=8, overs=3, games=12)
    assert over == under


def test_missing_career_data_is_not_counted_as_hit_rate_again():
    # v1 fell back to hit% as "history", so the same evidence scored twice.
    neutral_history = c.score(24, 20, std_dev=8, overs=9, games=12, history_over_pct=50)
    no_history = c.score(24, 20, std_dev=8, overs=9, games=12)
    assert no_history > neutral_history  # left out, not treated as a coin flip


def test_edge_is_measured_in_the_players_own_swing():
    points = c.score(25, 20, std_dev=5)        # 5 NBA points, steady scorer
    yards = c.score(65, 60, std_dev=40)        # 5 receiving yards, volatile
    assert points == 100 and yards < 15


def test_line_far_from_usual_numbers_is_distrusted():
    # A backup averaging 7 carries gets a 14.5 line because the starter is out.
    assert c.score(7.11, 14.5, std_dev=3.9, overs=0, games=14) == 40
    assert c.score(10.5, 14.5, std_dev=3.9, overs=0, games=14) > 72


def test_small_samples_count_for_less():
    assert c.score(24, 20, 8, overs=3, games=3) < c.score(24, 20, 8, overs=13, games=13)


def test_missing_inputs_are_safe():
    nan = float("nan")
    assert c.project(nan, None, nan) is None
    assert c.score(None, 10) == 0
    assert 0 <= c.score(12, 10, std_dev=nan, overs=nan, games=nan, history_over_pct=nan) <= 100


def test_role_moving_against_the_pick_caps_confidence():
    # Under on a bench player who is now a regular target; over on a back whose
    # carries have dried up. Both looked great on season averages.
    grew = dict(std_dev=1.1, overs=1, games=11)
    assert c.score(1.53, 2.5, **grew) > 80
    assert c.score(1.53, 2.5, **grew, usage_recent=4.33, usage_season=1.91) == 40
    shrank = dict(std_dev=18, overs=10, games=13)
    assert c.score(14.3, 4.5, **shrank, usage_recent=1.67, usage_season=5.69) == 40
    # The same changes in the pick's favor, or small ones, don't cap it.
    assert not c.role_changed("over", 4.33, 1.91)
    assert not c.role_changed("over", 5.33, 6.77)
    assert not c.role_changed("over", 1, 1.5)
    assert not c.role_changed("over", None, 5)
    # Minutes are steadier than targets, so 31 -> 23 counts.
    assert c.role_changed("over", 23, 30.7)
    assert not c.role_changed("over", 24.7, 28.7)


def test_heavy_favorites_need_evidence_beyond_the_price():
    pick = dict(projection=0.82, line=1.5, std_dev=0.8, overs=4, games=28)
    even = c.score(**pick, price_over=-110, price_under=-110)
    favorite = c.score(**pick, price_over=176, price_under=-238)
    assert even == c.score(**pick) and favorite < even - 25
    # An underdog the numbers like is worth more than the same case at even money.
    assert c.score(**pick, price_over=-150, price_under=125) >= even


def test_fair_over():
    assert c.fair_over(-110, -110) == 0.5
    assert c.fair_over(None, -110) == 0.5
    assert 0.33 < c.fair_over(176, -238) < 0.35


def test_prices_follow_the_line_that_is_used():
    import data
    import pandas as pd
    props = data.prepare_props(pd.DataFrame([
        {"type": "T", "player": "A", "spread": 9.5, "price": -200, "under_price": 160},
        {"type": "T", "player": "A", "spread": 10.5, "price": -110, "under_price": -110}]))
    assert props[["spread", "price"]].values.tolist() == [[10.5, -110]]
