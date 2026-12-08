"""Runnable demo: write, query, aggregate, prune, and inspect compression.

Run from the repository root:

    PYTHONPATH=src python3 examples/demo.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from time_series_db import TimeSeriesDB  # noqa: E402


def main() -> None:
    db = TimeSeriesDB(retention=3600)

    # Two hosts reporting CPU every 10s; one write arrives out of order.
    for i in range(12):
        db.write({"metric": "cpu", "host": "web-1"}, 1000 + i * 10, 0.40 + i * 0.01)
        db.write({"metric": "cpu", "host": "web-2"}, 1000 + i * 10, 0.60 + i * 0.01)
    db.write({"metric": "cpu", "host": "web-1"}, 1005, 0.99)  # late arrival
    for i in range(6):
        db.write({"metric": "mem", "host": "web-1"}, 1000 + i * 20, 70.0 + i)

    print("== tag-filtered query: cpu on web-1 ==")
    for result in db.query({"metric": "cpu", "host": "web-1"}, 1000, 1050):
        print(result.tags)
        for ts, value in result.points:
            print(f"  {ts}  {value:.2f}")

    print("\n== aggregates over all cpu series, t=1000..1110 ==")
    for agg in ("avg", "min", "max", "sum", "count"):
        print(f"  {agg}: {db.aggregate({'metric': 'cpu'}, 1000, 1110, agg)}")

    print("\n== 60s windowed average cpu ==")
    for bucket, value in db.aggregate({"metric": "cpu"}, 1000, 1110, "avg", window=60):
        print(f"  bucket {bucket}: {value:.4f}")

    print("\n== storage stats ==")
    for key, value in db.stats().items():
        print(f"  {key}: {value}")

    print("\n== retention: drop points older than t=4700-3600=1100 ==")
    removed = db.apply_retention(now=4700)
    print(f"  removed {removed} points; {db.point_count()} remain")


if __name__ == "__main__":
    main()
