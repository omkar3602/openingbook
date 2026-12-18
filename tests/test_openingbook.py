import pytest

from openingbook.ingest import games
from openingbook.transform import _family, _time_class, family, time_class

PGN = """[Event "Rated Blitz game"]
[Site "https://lichess.org/abcd1234"]
[WhiteElo "1500"]
[BlackElo "1600"]
[Result "0-1"]
[Opening "Sicilian Defense: Najdorf Variation"]
[TimeControl "300+3"]

1. e4 c5 2. Nf3 d6 0-1

[Event "Rated Bullet game"]
[TimeControl "60+0"]
[Opening "Queen's Gambit Declined, Exchange"]

1. d4 d5 1-0
"""


def test_games_are_split_and_headers_kept():
    g = list(games(PGN.splitlines(True)))
    assert len(g) == 2 and g[0]["WhiteElo"] == "1500" and g[0]["Plies"] == 2 and "Event" in g[1]


@pytest.fixture(scope="module")
def spark():
    from openingbook.spark import session
    return session(cores=1)


def test_spark_expressions_match_the_python_ones(spark):
    rows = [("300+3", "Sicilian Defense: Najdorf Variation"), ("60+0", "Queen's Gambit Declined, Exchange"), ("-", None),
            ("15+0", "King's Pawn Game"), ("900+10", "Ruy Lopez: Berlin Defense"), ("1800+30", "English Opening")]
    df = spark.createDataFrame(rows, "tc string, name string")
    got = df.select(time_class(df.tc).alias("t"), family(df.name).alias("f")).collect()
    assert [(r.t, r.f) for r in got] == [(_time_class(tc), _family(n)) for tc, n in rows]


def test_first_moves_drop_numbers_clocks_and_annotations():
    from openingbook.ingest import first_moves
    line = "1. e4 { [%clk 0:03:00] } 1... c5?! { [%eval 0.3] } 2. Nf3 d6 3. d4 cxd4 4. Nxd4 Nf6 5. Nc3 a6 6. Be3 1-0"
    assert first_moves(line) == "e4 c5 Nf3 d6 d4 cxd4 Nxd4 Nf6 Nc3 a6"
    assert first_moves("1. e4 e5 0-1") == "e4 e5"
