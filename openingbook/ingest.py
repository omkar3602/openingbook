"""Bronze: streams one month of Lichess rated games and keeps only each game's headers, as Parquet.

The compressed month is never saved: it is read from the web, decompressed and parsed on the fly.

    python -m openingbook.ingest 2016-01 [2016-02 ...]
"""
import io
import os
import sys
import re
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard

BRONZE = Path(os.getenv("OPENINGBOOK_DATA", Path(__file__).parents[1] / ".local")) / "bronze"
URL = "https://database.lichess.org/standard/lichess_db_standard_rated_{}.pgn.zst"
KEEP = ["Site", "Event", "UTCDate", "UTCTime", "White", "Black", "WhiteElo", "BlackElo", "Result", "ECO", "Opening", "TimeControl", "Termination"]
BATCH = 500_000


def games(lines):
    """Yields one dict of headers per game. A game is its header lines, then a blank line, then its moves."""
    game = {}
    for line in lines:
        if line.startswith("["):
            key, _, rest = line[1:].partition(" ")
            if key in KEEP:
                game[key] = rest.rstrip().rstrip("]").strip('"')
        elif line.strip() and game:          # the moves line ends the game
            game["Plies"] = line.count(".")    # move numbers, roughly the number of full moves
            game["Moves10"] = first_moves(line)
            yield game
            game = {}


NOISE = re.compile(r"\{[^}]*\}|\d+\.(\.\.)?|[?!]+|1-0|0-1|1/2-1/2|\*")


def first_moves(line, n=10):
    """The first n half-moves in plain SAN, without numbers, clock comments or annotations: 'e4 c5 Nf3 d6 ...'."""
    return " ".join(NOISE.sub(" ", line).split()[:n])


def write(rows, folder, n):
    table = pa.table({k: [r.get(k) for r in rows] for k in [*KEEP, "Plies", "Moves10"]})
    pq.write_table(table, folder / f"part-{n:04d}.parquet", compression="zstd")


def month(m: str):
    folder = BRONZE / f"month={m}"
    if (folder / "_SUCCESS").exists():
        print(m, "already loaded"); return
    folder.mkdir(parents=True, exist_ok=True)
    for old in folder.glob("*.parquet"):
        old.unlink()
    start, rows, n, total = time.time(), [], 0, 0
    with httpx.stream("GET", URL.format(m), timeout=120, follow_redirects=True) as r:
        r.raise_for_status()
        reader = zstandard.ZstdDecompressor().stream_reader(_Raw(r.iter_bytes(1 << 20)))
        for g in games(io.TextIOWrapper(reader, encoding="utf-8", errors="replace")):
            rows.append(g)
            if len(rows) == BATCH:
                write(rows, folder, n); n += 1; total += len(rows); rows = []
                print(m, f"{total:,} games, {time.time() - start:.0f}s", flush=True)
    if rows:
        write(rows, folder, n); total += len(rows)
    (folder / "_SUCCESS").write_text(str(total))
    print(m, f"done: {total:,} games in {time.time() - start:.0f}s")


class _Raw(io.RawIOBase):
    """Lets the zstd reader pull from an iterator of byte chunks."""
    def __init__(self, chunks):
        self.chunks, self.left = chunks, b""

    def readable(self):
        return True

    def readinto(self, b):
        while not self.left:
            self.left = next(self.chunks, b"")
            if not self.left:
                return 0
        n = min(len(b), len(self.left))
        b[:n], self.left = self.left[:n], self.left[n:]
        return n


if __name__ == "__main__":
    # Months are independent, so several load at once, one process each (parsing, not the download, is the slow part).
    months = sys.argv[1:]
    with ProcessPoolExecutor(min(len(months), 4)) as pool:
        list(pool.map(month, months))
