"""Answers from the gold tables, and timings of three layouts for the silver table.

    python -m openingbook.report [--no-layouts]     # --no-layouts keeps the last layout timings

Win rates come with a 95% margin of error; an opening is shown only when that margin is within ±2 points,
rather than above a fixed number of games.
"""
import json
import shutil
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from .spark import session, settings
from .transform import LAKE

OUT = Path(__file__).parent / "site" / "results.json"
MARGIN = 0.02
MIN_GAMES = 2401
TIME_CLASSES = ["bullet", "blitz", "rapid"]


def with_margin(df):
    """White's score per game is 0, 0.5 or 1; its variance is E[s²] − E[s]², so the margin is 1.96·sd/√n."""
    mean = (F.col("white_wins") + 0.5 * F.col("draws")) / F.col("games")
    var = (F.col("white_wins") + 0.25 * F.col("draws")) / F.col("games") - mean * mean
    return df.withColumn("white_score", mean).withColumn("margin", 1.96 * F.sqrt(var / F.col("games")))


def openings(s):
    """Per opening family, rating band and time class, for the dashboard."""
    g = s.read.format("delta").load(str(LAKE / "gold_opening_stats")).where(F.col("time_class").isin(TIME_CLASSES))
    agg = g.groupBy("family", "rating_band", "time_class").agg(*(F.sum(c).alias(c) for c in ("games", "white_wins", "draws", "black_wins")))
    # A handful of games that all went one way has zero spread, so the margin alone would let it through:
    # also require enough games for ±2 points at a 50% score (1.96 * 0.5 / sqrt(n) <= 0.02, so n >= 2,401).
    rows = with_margin(agg).where((F.col("margin") <= MARGIN) & (F.col("games") >= MIN_GAMES) & (F.col("family") != "?")).withColumn("draw_rate", F.col("draws") / F.col("games"))
    return [r.asDict() for r in rows.select("family", "rating_band", "time_class", "games", "white_score", "margin", "draw_rate").collect()]


def trends(s, families=("Sicilian Defense", "Queen's Pawn Game", "French Defense", "Scandinavian Defense", "Italian Game", "English Opening")):
    t = s.read.format("delta").load(str(LAKE / "gold_opening_trends"))
    totals = t.groupBy("month").agg(F.sum("games").alias("all"))
    share = (t.where(F.col("family").isin(list(families))).groupBy("family", "month").agg(F.sum("games").alias("games"))
             .join(totals, "month").withColumn("share", F.col("games") / F.col("all")).orderBy("family", "month"))
    return [r.asDict() for r in share.collect()]


def transpositions(s, n=10):
    """Six-move sequences that Lichess files under more than one opening name: the reason to group by moves."""
    l = s.read.format("delta").load(str(LAKE / "gold_lines"))
    top = (l.groupBy("line").agg(F.sum("games").alias("games"), F.max("names").alias("names"), F.first("example_name").alias("example_name"))
           .orderBy(F.desc("games")).limit(200))
    return {"lines_with_several_names": top.where(F.col("names") > 1).count(), "of_top": 200,
            "examples": [r.asDict() for r in top.where(F.col("names") > 1).limit(n).collect()]}


def point_query(s, path):
    g = s.read.format("delta").load(path)
    return g.where((F.col("eco") == "B90") & F.col("white_elo").between(2000, 2200)).agg(F.count("*"), F.avg("white_score")).collect()


def timed(f, runs=5):
    f()
    t = []
    for _ in range(runs):
        a = time.perf_counter(); f(); t.append(time.perf_counter() - a)
    return round(sorted(t)[len(t) // 2], 3)


def layouts(s):
    """The same lookup on three layouts of the same games. Each copy is a fresh table, deleted afterwards:
    Delta keeps every overwritten version, so leftover copies grow by the size of the table on each run."""
    zpath, lpath = str(LAKE / "bench_zorder"), str(LAKE / "bench_liquid")
    try:
        return _layouts(s, zpath, lpath)
    finally:
        for p in (zpath, lpath):
            shutil.rmtree(p, ignore_errors=True)


def _layouts(s, zpath, lpath):
    src, out = str(LAKE / "silver_games"), {}
    s.read.format("delta").load(src).write.format("delta").mode("overwrite").partitionBy("month").save(zpath)
    out["partitioned by month"] = {"query_s": timed(lambda: point_query(s, zpath)), "files": DeltaTable.forPath(s, zpath).detail().first()["numFiles"]}
    DeltaTable.forPath(s, zpath).optimize().executeZOrderBy("eco", "white_elo")
    out["+ OPTIMIZE ZORDER BY (eco, white_elo)"] = {"query_s": timed(lambda: point_query(s, zpath)), "files": DeltaTable.forPath(s, zpath).detail().first()["numFiles"]}
    s.read.format("delta").load(src).write.format("delta").mode("overwrite").clusterBy("eco", "white_elo").save(lpath)
    s.sql(f"OPTIMIZE delta.`{lpath}`")
    out["liquid clustering (eco, white_elo)"] = {"query_s": timed(lambda: point_query(s, lpath)), "files": DeltaTable.forPath(s, lpath).detail().first()["numFiles"]}
    return out


def main():
    s = session()
    settings(s, True)
    g = s.read.format("delta").load(str(LAKE / "silver_games"))
    out = {"games": g.count(), "months": [r[0] for r in g.select("month").distinct().orderBy("month").collect()], "margin": MARGIN,
           "layouts": json.loads(OUT.read_text())["layouts"] if "--no-layouts" in sys.argv else layouts(s), "openings": openings(s), "trends": trends(s), "transpositions": transpositions(s)}
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(json.dumps(out, default=float))
    print(json.dumps({k: out[k] for k in ("games", "months", "layouts")}, indent=1), "\n", json.dumps(out["transpositions"])[:600])


if __name__ == "__main__":
    main()
