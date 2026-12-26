"""Defense-vs-position parsing: survives restyling, ranks within a position."""
import pytest

from scrapers import basketball_ref as br

HEADS = ["<span>Sort: Position</span><span>Sort: POS</span>", "Sort: Team", "Sort: PTS", "Sort: FG%", "Sort: FT%", "Sort: 3PM",
         "Sort: REB", "Sort: AST", "Sort: STL", "Sort: BLK", "Sort: TO"]


def _page(teams=30, css="anything new-class"):
    rows = []
    for p, base in (("PG", 0), ("SG", 0), ("SF", 0), ("PF", 0), ("C", 10)):  # centers rebound more
        for t in range(teams):
            vals = [20 + t, 45, 78, 2, 5 + base + t, 6, 1, 0.5, 2]
            cells = [p, f"T{t} {t + 1}"] + [f"{v} 99" for v in vals]  # 99: the page's own rank
            rows.append("<tr>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr>")
    head = "<tr>" + "".join(f"<th>{h}</th>" for h in HEADS) + "</tr>"
    small = f"<table class='{css}'>{head}<tr><td>PG</td></tr></table>"
    return f"{small}<table class='{css}'>{head}{''.join(rows)}</table>"


def test_ranks_are_within_position_and_cover_every_stat():
    df = br.parse_defense(_page())
    assert set(df["stat"]) == {"points", "threes", "rebounds", "assists", "steals", "blocks", "pra"}
    reb = df[(df["stat"] == "rebounds") & (df["position"] == "C")].set_index("team")["rank"]
    assert (reb["T0"], reb["T29"]) == (1, 30)
    assert df["rank"].between(1, 30).all()


def test_a_changed_page_fails_loudly():
    with pytest.raises(ValueError):
        br.parse_defense("<table><tr><td>nothing here</td></tr></table>")
    with pytest.raises(ValueError):
        br.parse_defense(_page(teams=25))
