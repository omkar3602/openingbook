# OpeningBook

How every chess opening scores at each rating level, from Lichess's public database of rated games, built as a bronze / silver / gold Delta Lake pipeline in PySpark and tuned with before-and-after run times.

## Pipeline

| Layer | What | How |
|---|---|---|
| Bronze | One month of games, headers only, as Parquet | `openingbook/ingest.py` streams the compressed month from database.lichess.org and parses it on the fly; the file is never saved |
| Silver | `silver_games`: finished games with ratings, result, time class, opening family | Delta, partitioned by month |
| Gold | `gold_opening_stats`: games and white wins / draws / black wins by opening, 200-point rating band and time class, joined to Lichess's 3,865 named openings | Delta |

## What it found (January 2016, 4.75M games)

- Blitz under 1400: White scores 60%+ with the Russian Game and the Queen's Gambit Accepted; draws are about 3%.
- Blitz at 2000+: the best openings score only about 55% for White (King's Indian Attack, English), and draws double to about 6%.
- The Sicilian gets better for Black up to about 1400 (White 46%) and then worse as ratings rise (53% at 2400).

## Tuning (local, 4 cores, median of 3 runs)

| Step | Baseline | Tuned | Change |
|---|---|---|---|
| Silver (parse, clean, classify) | 18.9 s | 15.6 s | Python UDFs → built-in Spark expressions |
| Gold (aggregate, join names) | 8.1 s | 2.6 s | adaptive query execution, broadcast join |
| Gold files written | 200 | 4 | AQE coalesces the 200 shuffle partitions |
| Whole job | 27.0 s | 18.2 s | about 33% faster |

Tried and dropped: repartitioning by month before writing, and Delta's optimized writes; both put one month into a single task here and made silver slower (24–27 s). `OPTIMIZE ... ZORDER BY (eco, white_elo)` changed a lookup from 0.27 s to 0.26 s: one month is only 98 MB, too small for file skipping to matter. That measurement is for Databricks, on a full recent month.

## How it runs

```
python -m openingbook.ingest 2016-01            # bronze; about 12 minutes a month
python -m openingbook.transform tuned           # silver and gold (or: baseline)
python -m openingbook.report                    # findings and the OPTIMIZE timing -> openingbook/results.json
pytest -q
```

Opening names come from [lichess-org/chess-openings](https://github.com/lichess-org/chess-openings) (put the five TSVs in `.local/openings/`).
On Databricks, set `OPENINGBOOK_DATA` to a Unity Catalog volume path; `openingbook/spark.py` uses the cluster's session there.

Stack: PySpark 4, Delta Lake 4, Python. Game data: [database.lichess.org](https://database.lichess.org) (CC0).
