# OpeningBook

How every chess opening scores at each rating level, from Lichess's public database of rated games, built as a bronze / silver / gold Delta Lake pipeline in PySpark and tuned with before-and-after run times.

![OpeningBook dashboard: best openings for White and Black at 1600–1799 blitz](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
  LI["database.lichess.org<br>monthly .pgn.zst"] -->|streamed, parallel months| B["Bronze<br>Parquet: headers + first 10 moves"]
  B --> S["Silver: silver_games<br>Delta, partitioned by month<br>replaceWhere per month<br>CHECK constraints"]
  OP["lichess chess-openings<br>3,865 names"] -->|broadcast join| G
  S --> G["Gold (Delta)<br>opening_stats, opening_trends, lines"]
  G --> R["report<br>95% margins, layout timings"] --> D["results.json + dashboard"]
  S -.-> LAY["layout test<br>Z-ORDER vs liquid clustering"]
```

## Pipeline

| Layer | What | How |
|---|---|---|
| Bronze | Game headers and the first 10 moves, as Parquet | `openingbook/ingest.py` streams each compressed month from database.lichess.org and parses it on the fly (up to 4 months at once); the file is never saved |
| Silver | `silver_games`: finished rated games with ratings, result, time class, opening family, first moves | Delta, partitioned by month. A month given on the command line is replaced with `replaceWhere` and nothing else is touched. CHECK constraints (ratings 400–3500, valid result) and a duplicate check on game id |
| Gold | `gold_opening_stats` (opening × 200-point rating band × time class), `gold_opening_trends` (family × month), `gold_lines` (first 6 moves, so transpositions land together) | Delta, joined to Lichess's 3,865 named openings |

`openingbook/site/index.html` is a small dashboard over the results.

## What it found (4 months, 2014–2016, 13.2M games)

Win rates carry a 95% margin of error, and an opening is shown only when that margin is within ±2 points: 854 opening × rating × time-class rows qualify (at least 2,401 games each, since a few games that all went one way have no spread).

- Across all ratings from 1000 to 2400, White scores 51–53%. The earlier one-month result ("60%+ under 1400") didn't survive the larger sample and the margin rule.
- The Sicilian in blitz is a real rating effect: White scores 45.1% at 1200 (±0.5) and 52.6% at 2400 (±1.6).
- The Sicilian's share of games grew from 9.7% (Jan 2014) to 11.6% (Jul 2016); the French fell from 7.1% to 6.5%.
- Of the 200 most played six-move sequences, 161 are filed under more than one opening name: `e4 c5 Nf3 d6 d4 cxd4` alone has 117. Grouping by moves (`gold_lines`) avoids splitting them.

## Tuning (local, 4 cores)

On 4 months (13.2M games):

| Step | Baseline | Tuned |
|---|---|---|
| Silver | 97.6–100.4 s | 76.8–85.0 s |
| Gold | 37.8–38.7 s | 26.6–31.5 s |
| Whole job | about 137 s | about 110 s (about 20% faster) |
| Files written (silver / gold) | 800 / 200 | 100 / 4 |
| Reloading one month | | 37.6 s, game count unchanged |

The changes: Python UDFs → built-in Spark expressions, adaptive query execution, a broadcast join for opening names, and fewer, larger files. On one month (4.75M games) the job went from 27.0 s to 18.2 s.

Lookup of one opening in a rating range (median of 5):

| Layout | Query | Files |
|---|---|---|
| Partitioned by month | 0.69 s | 10 |
| + `OPTIMIZE ZORDER BY (eco, white_elo)` | 0.33 s | 4 |
| Liquid clustering on (eco, white_elo) | 0.39 s | 1 |

On one month, Z-ORDER made no difference (0.27 s → 0.26 s); at 13M games it halves the lookup. The layout copies are deleted after the test, since Delta keeps every overwritten version.

Tried and dropped: repartitioning by month before writing, and Delta's optimized writes; both made silver slower.

## How it runs

```
python -m openingbook.ingest 2016-01 2016-07    # bronze; months load in parallel
python -m openingbook.transform tuned [month]   # silver and gold (or: baseline); a month replaces only that month
python -m openingbook.report                    # findings and layout timings -> openingbook/site/results.json
pytest -q
```

Opening names come from [lichess-org/chess-openings](https://github.com/lichess-org/chess-openings) (put the five TSVs in `.local/openings/`).
On Databricks, set `OPENINGBOOK_DATA` to a Unity Catalog volume path; `openingbook/spark.py` uses the cluster's session there.

Stack: PySpark 4, Delta Lake 4, Python. Game data: [database.lichess.org](https://database.lichess.org) (CC0).
