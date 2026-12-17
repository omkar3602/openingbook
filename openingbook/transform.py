"""Silver and gold Delta tables from the bronze Parquet.

silver.games          one row per finished rated game: ratings, result, time class, opening family and variation
gold.opening_stats    per opening, rating band (200 points) and time class: games and white wins / draws / black wins

    python -m openingbook.transform [tuned|baseline]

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


def silver(s, tuned):
    b = s.read.parquet(str(BRONZE))
    tc = time_class(F.col("TimeControl")) if tuned else F.udf(_time_class, T.StringType())("TimeControl")
    fam = family(F.col("Opening")) if tuned else F.udf(_family, T.StringType())("Opening")
    g = (b.where(F.col("Result").isin("1-0", "0-1", "1/2-1/2") & (F.col("Termination") != "Abandoned"))
         .select(F.regexp_extract("Site", r"/(\w+)$", 1).alias("game_id"),
                 F.to_date("UTCDate", "yyyy.MM.dd").alias("day"), "month",
                 F.col("WhiteElo").try_cast("int").alias("white_elo"), F.col("BlackElo").try_cast("int").alias("black_elo"),
                 F.when(F.col("Result") == "1-0", 1.0).when(F.col("Result") == "0-1", 0.0).otherwise(0.5).alias("white_score"),
                 tc.alias("time_class"), F.col("ECO").alias("eco"), F.col("Opening").alias("opening"), fam.alias("family"),
                 F.col("Plies").try_cast("int").alias("moves"), F.col("Termination").alias("termination"))
         .where(F.col("white_elo").isNotNull() & F.col("black_elo").isNotNull())
         .withColumn("rating_band", (F.floor((F.col("white_elo") + F.col("black_elo")) / 400) * 200).cast("int")))
    g.write.format("delta").mode("overwrite").partitionBy("month").option("overwriteSchema", "true").save(str(LAKE / "silver_games"))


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


def files(s, path):
    """Files in the table's current version (older versions' files stay on disk for time travel)."""
    from delta.tables import DeltaTable
    return DeltaTable.forPath(s, str(path)).detail().select("numFiles").first()[0]


def run(mode="tuned"):
    tuned = mode == "tuned"
    s = session()
    settings(s, tuned)
    times = {}
    for step in (silver, gold):
        t = time.time(); step(s, tuned); times[step.__name__] = round(time.time() - t, 1)
    result = {"mode": mode, **times, "silver_files": files(s, LAKE / "silver_games"), "gold_files": files(s, LAKE / "gold_opening_stats"),
              "games": s.read.format("delta").load(str(LAKE / "silver_games")).count()}
    print(json.dumps(result))
    with open(LOCAL / "runs.jsonl", "a") as f:
        f.write(json.dumps(result) + "\n")
    return result


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "tuned")
