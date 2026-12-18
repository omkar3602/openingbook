"""Silver and gold Delta tables from the bronze Parquet.

silver_games          one row per finished rated game: ratings, result, time class, opening family, first 10 moves
gold_opening_stats    per opening, rating band (200 points) and time class: games and white wins / draws / black wins
gold_opening_trends   per opening family, month and rating band: games and White's score
gold_lines            per first-6-move sequence and rating band: games and White's score (transpositions land together)

    python -m openingbook.transform [tuned|baseline] [month ...]

Months given are replaced in silver and nothing else is touched; with none, every month in bronze is loaded.

"baseline" is the version written first: Python UDFs and no adaptive execution or broadcast join. "tuned" does the same
work with built-in expressions, AQE, a broadcast join and fewer, larger files. Both write identical tables.
"""
import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

from .spark import session, settings

LOCAL = Path(os.getenv("OPENINGBOOK_DATA", Path(__file__).parents[1] / ".local"))
BRONZE, LAKE, OPENINGS = LOCAL / "bronze", LOCAL / "lake", LOCAL / "openings"


# --- the baseline's Python functions -------------------------------------------------------------------------
def _time_class(tc):
    if not tc or tc == "-":
        return "correspondence"
    base, _, inc = tc.partition("+")
    est = int(base) + 40 * int(inc or 0)
    return "ultrabullet" if est < 30 else "bullet" if est < 180 else "blitz" if est < 480 else "rapid" if est < 1500 else "classical"


def _family(name):
    return (name or "?").split(":")[0].split(",")[0].strip()


# --- the same logic as Spark expressions -----------------------------------------------------------------------
def time_class(col):
    parts = F.split(col, r"\+")
    est = parts[0].try_cast("int") + 40 * F.coalesce(parts[1].try_cast("int"), F.lit(0))
    return (F.when(col.isNull() | (col == "-"), "correspondence").when(est < 30, "ultrabullet").when(est < 180, "bullet")
            .when(est < 480, "blitz").when(est < 1500, "rapid").otherwise("classical"))


def family(col):
    return F.trim(F.split(F.split(F.coalesce(col, F.lit("?")), ":")[0], ",")[0])


CONSTRAINTS = {"ratings_in_range": "white_elo BETWEEN 400 AND 3500 AND black_elo BETWEEN 400 AND 3500",
               "score_valid": "white_score IN (0.0, 0.5, 1.0)", "has_day": "day IS NOT NULL"}


def silver(s, tuned, months=()):
    b = s.read.parquet(str(BRONZE))
    if months:
        b = b.where(F.col("month").isin(list(months)))
    tc = time_class(F.col("TimeControl")) if tuned else F.udf(_time_class, T.StringType())("TimeControl")
    fam = family(F.col("Opening")) if tuned else F.udf(_family, T.StringType())("Opening")
    g = (b.where(F.col("Result").isin("1-0", "0-1", "1/2-1/2") & (F.col("Termination") != "Abandoned"))
         .select(F.regexp_extract("Site", r"/(\w+)$", 1).alias("game_id"),
                 F.to_date("UTCDate", "yyyy.MM.dd").alias("day"), "month",
                 F.col("WhiteElo").try_cast("int").alias("white_elo"), F.col("BlackElo").try_cast("int").alias("black_elo"),
                 F.when(F.col("Result") == "1-0", 1.0).when(F.col("Result") == "0-1", 0.0).otherwise(0.5).alias("white_score"),
                 tc.alias("time_class"), F.col("ECO").alias("eco"), F.col("Opening").alias("opening"), fam.alias("family"),
                 F.col("Plies").try_cast("int").alias("moves"), F.col("Termination").alias("termination"),
                 F.col("Moves10").alias("moves10"))
         .where(F.col("white_elo").between(400, 3500) & F.col("black_elo").between(400, 3500))
         .dropDuplicates(["game_id"])
         .withColumn("rating_band", (F.floor((F.col("white_elo") + F.col("black_elo")) / 400) * 200).cast("int")))
    path = str(LAKE / "silver_games")
    if months and (LAKE / "silver_games" / "_delta_log").exists():
        # Only the months given are replaced; the rest of the table, and its history, stay as they are.
        cond = "month IN (" + ", ".join(f"'{m}'" for m in months) + ")"
        g.write.format("delta").mode("overwrite").option("replaceWhere", cond).save(path)
    else:
        g.write.format("delta").mode("overwrite").partitionBy("month").option("overwriteSchema", "true").save(path)
        for name, rule in CONSTRAINTS.items():     # Delta rejects any later write that breaks these
            s.sql(f"ALTER TABLE delta.`{path}` ADD CONSTRAINT {name} CHECK ({rule})")


def quality(s):
    """Checks a constraint can't express: one row per game, and every month present has a sensible number of games."""
    g = s.read.format("delta").load(str(LAKE / "silver_games"))
    rows, ids = g.count(), g.select("game_id").distinct().count()
    per_month = {r["month"]: r["count"] for r in g.groupBy("month").count().collect()}
    problems = ([f"{rows - ids} duplicate game ids"] if rows != ids else []) + [f"{m} has only {n} games" for m, n in per_month.items() if n < 10_000]
    if problems:
        raise ValueError("; ".join(problems))
    return {"rows": rows, "months": dict(sorted(per_month.items()))}


def gold(s, tuned):
    g = s.read.format("delta").load(str(LAKE / "silver_games"))
    stats = (g.groupBy("eco", "opening", "family", "rating_band", "time_class")
             .agg(F.count("*").alias("games"), F.sum((F.col("white_score") == 1).cast("int")).alias("white_wins"),
                  F.sum((F.col("white_score") == 0.5).cast("int")).alias("draws"), F.sum((F.col("white_score") == 0).cast("int")).alias("black_wins"),
                  F.avg("white_score").alias("white_score"), F.avg("moves").alias("avg_moves")))
    names = s.read.option("sep", "\t").option("header", True).csv(str(OPENINGS)).select(F.col("name").alias("opening"), F.col("pgn").alias("line"))
    names = names.dropDuplicates(["opening"])
    stats = stats.join(F.broadcast(names) if tuned else names, "opening", "left")
    (stats.coalesce(4) if tuned else stats).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(LAKE / "gold_opening_stats"))
    score = lambda: [F.count("*").alias("games"), F.avg("white_score").alias("white_score"), F.avg((F.col("white_score") == 0.5).cast("double")).alias("draw_rate")]  # noqa: E731
    trends = g.groupBy("family", "month", "rating_band").agg(*score())
    (trends.coalesce(2) if tuned else trends).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(LAKE / "gold_opening_trends"))
    lines = (g.withColumn("line", F.array_join(F.slice(F.split("moves10", " "), 1, 6), " ")).where(F.size(F.split("moves10", " ")) >= 6)
             .groupBy("line", "rating_band").agg(*score(), F.first("opening").alias("example_name"), F.countDistinct("opening").alias("names")))
    (lines.coalesce(4) if tuned else lines).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(LAKE / "gold_lines"))


def files(s, path):
    """Files in the table's current version (older versions' files stay on disk for time travel)."""
    from delta.tables import DeltaTable
    return DeltaTable.forPath(s, str(path)).detail().select("numFiles").first()[0]


def run(mode="tuned", months=()):
    tuned = mode == "tuned"
    s = session()
    settings(s, tuned)
    times = {}
    t = time.time(); silver(s, tuned, months); times["silver"] = round(time.time() - t, 1)
    checked = quality(s)
    t = time.time(); gold(s, tuned); times["gold"] = round(time.time() - t, 1)
    result = {"mode": mode, **times, "silver_files": files(s, LAKE / "silver_games"), "gold_files": files(s, LAKE / "gold_opening_stats"),
              "games": checked["rows"], "months": checked["months"]}
    print(json.dumps(result))
    with open(LOCAL / "runs.jsonl", "a") as f:
        f.write(json.dumps(result) + "\n")
    return result


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "tuned", sys.argv[2:])
