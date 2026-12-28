"""Projection and confidence score for over/under props.

One place for the math, so the board (backend/providers/live.py), the analysis
tables (analysis.py) and the pick log (pick_log.py) can't drift apart.

Confidence is a 0-100 ranking score, NOT a win probability. pick_log.py records
how each score band really performs, which is what it should be tuned against.

Status after the first 1,373 graded picks (Dec 26-27, 2026): high scores have NOT
won more often than low ones, and on held-out games the sportsbook's own odds
predicted better alone than with the gap, hit rate and workload added. The site
therefore shows this as experimental. Two days is too little to reweight on.
"""
from __future__ import annotations

from statistics import NormalDist
from typing import Optional

# Most points each kind of evidence can add. Hit rate and career history can
# also subtract that much when they contradict the pick.
EDGE_POINTS = 40
HIT_POINTS = 25
HISTORY_POINTS = 20
# Small on purpose: over ten NBA seasons, players facing the softest fifth of
# defenses beat their projection by only about 4% more than against the toughest.
DEFENSE_POINTS = 5

# Hit rates are pulled toward the market's estimate (50% without prices) as if we
# had also seen this many games at that rate, so 3-for-3 doesn't outrank 9-for-13.
PRIOR_GAMES = 10

# When a line sits this many typical swings from the projection, the sportsbook
# almost certainly knows something our averages don't (a new starter, an injury,
# a changed role). That's a reason to doubt the projection, so confidence is
# capped below any recommendation.
SUSPICIOUS_GAP = 1.25
SUSPICIOUS_CAP = 40

# Same cap when the player's workload has moved against the pick: an over on
# someone being used much less lately, or an under on someone used much more.
# Season averages describe a role the player no longer has.
ROLE_SHRANK, ROLE_GREW = 0.7, 1.4
# Minutes, or a starter's carries and attempts, barely move from game to game, so
# smaller shifts mean something. "Big" is this many per game.
BIG_WORKLOAD = 12
BIG_ROLE_SHRANK, BIG_ROLE_GREW = 0.8, 1.25


def _num(value) -> Optional[float]:
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return None if value != value else value  # NaN


def project(last5, last10, season) -> Optional[float]:
    """Recent-form-weighted average of the windows that are available."""
    parts = [(_num(last5), 0.5), (_num(last10), 0.3), (_num(season), 0.2)]
    parts = [(v, w) for v, w in parts if v is not None]
    if not parts:
        return None
    return sum(v * w for v, w in parts) / sum(w for _, w in parts)


def side_for(projection: float, line: float) -> str:
    return "over" if projection >= line else "under"


def role_changed(side: str, usage_recent, usage_season) -> bool:
    """True when recent workload contradicts the pick. The +1 keeps tiny
    workloads (1 target vs 2) from looking like big swings."""
    recent, season = _num(usage_recent), _num(usage_season)
    if recent is None or season is None:
        return False
    ratio = (recent + 1) / (season + 1)
    big = season >= BIG_WORKLOAD
    if side == "over":
        return ratio < (BIG_ROLE_SHRANK if big else ROLE_SHRANK)
    return ratio > (BIG_ROLE_GREW if big else ROLE_GREW)


def fair_over(price_over, price_under) -> float:
    """The market's own chance of the over, with the book's cut removed.
    0.5 when either price is missing."""
    chances = []
    for price in (_num(price_over), _num(price_under)):
        if not price:
            return 0.5
        chances.append(100 / (price + 100) if price > 0 else -price / (100 - price))
    return chances[0] / sum(chances)


def _agreement(over_rate: float, side: str, fair: float = 0.5) -> float:
    """-1..1: how far an over rate (0-1) backs `side` beyond the market's own
    estimate. 25 points better than the market is full marks."""
    signed = over_rate - fair if side == "over" else fair - over_rate
    return max(-1.0, min(1.0, signed / 0.25))


def score(projection, line, std_dev=None, overs=None, games=None,
          history_over_pct=None, defense_rank=None,
          usage_recent=None, usage_season=None,
          price_over=None, price_under=None) -> float:
    """Confidence (0-100) in the side the projection points to.

    projection, line   the projection and the posted line
    std_dev            the player's game-to-game spread in this stat
    overs, games       games over this line, and games played, this season
    history_over_pct   career % over this line; None when there is no career data
    defense_rank       opponent rank vs the position (1 = toughest, 30 = softest)
    usage_recent, usage_season   targets, carries, attempts or minutes per game
    price_over, price_under      American odds. A -230 favorite is expected to
                       win often, so only evidence beyond the price counts.

    Evidence that isn't available is left out of the total instead of being
    guessed, and the rest is scaled back up to 0-100.
    """
    projection, line = _num(projection), _num(line)
    if projection is None or line is None:
        return 0.0
    side = side_for(projection, line)

    # Gap measured in the player's own typical swing, so 10 receiving yards and
    # 10 NBA points aren't treated as the same size of edge.
    swing = max(_num(std_dev) or 0.0, 0.25 * abs(line), 0.5)
    gap = abs(projection - line) / swing
    # Lopsided odds mean the market's real expectation sits off the posted line.
    fair = fair_over(price_over, price_under)
    expected = line + swing * NormalDist().inv_cdf(min(0.99, max(0.01, fair)))
    value = (projection - expected if side == "over" else expected - projection) / swing
    points = EDGE_POINTS * max(0.0, min(1.0, value))
    available = EDGE_POINTS

    overs, games = _num(overs), _num(games)
    if overs is not None and games:
        rate = (overs + PRIOR_GAMES * fair) / (games + PRIOR_GAMES)
        points += HIT_POINTS * _agreement(rate, side, fair)
        available += HIT_POINTS

    history = _num(history_over_pct)
    if history is not None:
        points += HISTORY_POINTS * _agreement(history / 100, side, fair)
        available += HISTORY_POINTS

    rank = _num(defense_rank)
    if rank is not None:
        helps = rank - 15 if side == "over" else 15 - rank
        points += DEFENSE_POINTS * max(0.0, min(1.0, helps / 15))
        available += DEFENSE_POINTS

    doubtful = gap > SUSPICIOUS_GAP or role_changed(side, usage_recent, usage_season)
    limit = SUSPICIOUS_CAP if doubtful else 100
    return round(max(0.0, min(limit, 100 * points / available)), 1)


def score_v1(delta, last5, last10, line, hit_pct, history_pct, defense_rank) -> float:
    """The original formula, kept only so the pick log can compare against it.

    Known faults: it ignores whether hit rate agrees with the pick, counts hit
    rate twice when there's no career data, and measures the gap in raw units.
    """
    delta, line = _num(delta) or 0.0, _num(line) or 0.0
    d5 = abs(_num(last5) - line) if _num(last5) is not None else 0
    d10 = abs(_num(last10) - line) if _num(last10) is not None else 0
    points = min(40, (abs(delta) + d5 + d10) * 4)
    points += min(25, abs((_num(hit_pct) or 50) - 50) * 0.5)
    points += min(20, abs((_num(history_pct) or 50) - 50) * 0.4)
    rank = _num(defense_rank)
    if rank is not None and delta:
        helps = rank - 15 if delta > 0 else 15 - rank
        points += min(15, max(0, helps) * 0.5)
    return round(min(100.0, points), 1)
