"""Answers from gold.opening_stats, timed before and after compacting and Z-ordering the silver table.

    python -m openingbook.report
"""
import json
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from .spark import session, settings
from .transform import LAKE

OUT = Path(__file__).parent / "results.json"
MIN_GAMES = 2000


def best_openings(s, band_low, band_high, time_class="blitz", n=8):
    """Openings families with the best score for White among games in a rating range."""
    g = s.read.format("delta").load(str(LAKE / "gold_opening_stats"))
    return (g.where((F.col("rating_band") >= band_low) & (F.col("rating_band") < band_high) & (F.col("time_class") == time_class))
            .groupBy("family").agg(F.sum("games").alias("games"), (F.sum(F.col("white_score") * F.col("games")) / F.sum("games")).alias("white_score"),
                                   (F.sum("draws") / F.sum("games")).alias("draw_rate"))
            .where(F.col("games") >= MIN_GAMES).orderBy(F.desc("white_score")).limit(n))


def by_band(s, family_name):
    g = s.read.format("delta").load(str(LAKE / "gold_opening_stats"))
    return (g.where(F.col("family") == family_name).groupBy("rating_band")
            .agg(F.sum("games").alias("games"), (F.sum(F.col("white_score") * F.col("games")) / F.sum("games")).alias("white_score"))
            .where(F.col("games") >= 500).orderBy("rating_band"))


def point_query(s):
    """A lookup straight on silver: one opening's games between two ratings. Data skipping helps this one."""
    g = s.read.format("delta").load(str(LAKE / "silver_games"))
    return g.where((F.col("eco") == "B90") & F.col("white_elo").between(2000, 2200)).agg(F.count("*"), F.avg("white_score")).collect()


def timed(f, runs=3):
    f()   # once to warm up
    t = []
    for _ in range(runs):
        a = time.perf_counter(); f(); t.append(time.perf_counter() - a)
    return round(sorted(t)[len(t) // 2], 2)


def main():
    s = session()
    settings(s, True)
    silver = DeltaTable.forPath(s, str(LAKE / "silver_games"))
    before = {"point_query_s": timed(lambda: point_query(s)), "files": silver.detail().select("numFiles").first()[0]}
    silver.optimize().executeZOrderBy("eco", "white_elo")
    after = {"point_query_s": timed(lambda: point_query(s)), "files": silver.detail().select("numFiles").first()[0]}
    rows = lambda df: [r.asDict() for r in df.collect()]       # noqa: E731
    out = {"games": s.read.format("delta").load(str(LAKE / "silver_games")).count(),
           "months": [r[0] for r in s.read.format("delta").load(str(LAKE / "silver_games")).select("month").distinct().orderBy("month").collect()],
           "optimize": {"before": before, "after": after},
           "best_blitz_under_1400": rows(best_openings(s, 0, 1400)), "best_blitz_2000_plus": rows(best_openings(s, 2000, 4000)),
           "sicilian_by_band": rows(by_band(s, "Sicilian Defense")), "queens_gambit_by_band": rows(by_band(s, "Queen's Gambit Declined"))}
    OUT.write_text(json.dumps(out, indent=1, default=float))
    print(json.dumps(out["optimize"]), out["games"])


if __name__ == "__main__":
    main()
