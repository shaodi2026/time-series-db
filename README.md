# time-series-db

A dependency-free time-series database kernel in pure Python (3.11+):
tag-indexed series, Gorilla-style chunk compression, windowed aggregation,
and retention pruning — the core ideas behind systems like InfluxDB and
Prometheus, small enough to read in one sitting.

## Features

- **Inverted tag index** — each series is identified by its full tag set
  (`dict[str, str]`); queries filter by any tag subset and resolve through
  `(label_key, label_value) -> series ids` set intersection, not a scan.
- **Chunk compression** — points live in chunks of up to 128. Timestamps
  use delta-of-delta encoding; float values use Gorilla XOR encoding on
  raw IEEE-754 bit patterns. Both are lossless: single points, duplicate
  timestamps, negatives, subnormals, infinities, and even NaN bit patterns
  round-trip exactly (NaN *writes* are rejected at the DB layer because
  they poison aggregates).
- **Out-of-order writes** — late points are inserted at their sorted
  position, including into already-sealed chunks (decompress, insert,
  recompress, split if oversized). Writing an existing timestamp in the
  same series replaces the value (last write wins).
- **Range aggregation** — `avg`, `min`, `max`, `sum`, `count` over a time
  range, optionally bucketed into time windows aligned to
  `floor(ts / window) * window`. Empty buckets are omitted; an empty
  unwindowed aggregate returns `None` (`0.0` for `count`).
- **Retention** — `prune_before(cutoff)` drops old points directly, or
  configure a retention window and call `apply_retention(now)`.
- **Stats** — series/point/chunk counts plus the achieved compression
  ratio versus 16 raw bytes per point.

Timestamps are integers in any consistent unit (seconds, ms, ns). Values
are floats. The database is in-memory; persistence is intentionally out of
scope for this kernel.

## Quick start

No installation needed to try it — run the demo from the repository root:

```bash
PYTHONPATH=src python3 examples/demo.py
```

Or install it:

```bash
pip install .
```

```python
from time_series_db import TimeSeriesDB

db = TimeSeriesDB(retention=3600)
db.write({"metric": "cpu", "host": "web-1"}, 1000, 0.40)
db.write({"metric": "cpu", "host": "web-1"}, 1010, 0.41)
db.write({"metric": "cpu", "host": "web-2"}, 1000, 0.60)

db.query({"host": "web-1"}, 1000, 1010)
# [SeriesResult(tags={'metric': 'cpu', 'host': 'web-1'},
#               points=[(1000, 0.4), (1010, 0.41)])]

db.aggregate({"metric": "cpu"}, 1000, 1010, "avg")            # 0.47
db.aggregate({"metric": "cpu"}, 1000, 1010, "avg", window=60) # [(960, 0.47)]
```

## Example output

Real output of `PYTHONPATH=src python3 examples/demo.py`:

```text
== tag-filtered query: cpu on web-1 ==
{'metric': 'cpu', 'host': 'web-1'}
  1000  0.40
  1005  0.99
  1010  0.41
  1020  0.42
  1030  0.43
  1040  0.44
  1050  0.45

== aggregates over all cpu series, t=1000..1110 ==
  avg: 0.5724
  min: 0.4
  max: 0.99
  sum: 14.31
  count: 25.0

== 60s windowed average cpu ==
  bucket 960: 0.6020
  bucket 1020: 0.5450
  bucket 1080: 0.5950

== storage stats ==
  series: 3
  points: 31
  chunks: 3
  compressed_bytes: 217
  raw_bytes: 496
  compression_ratio: 2.2857142857142856

== retention: drop points older than t=4700-3600=1100 ==
  removed 26 points; 5 remain
```

Note the `1005 0.99` point: it was written after the `1110` point and
landed in sorted position — out-of-order ingestion is a first-class path,
not an error.

## API

| Method | Description |
|---|---|
| `write(tags, timestamp, value)` | Insert one point (sorted; duplicate ts replaces). |
| `write_many(tags, points)` | Insert a list of `(timestamp, value)` pairs. |
| `query(tag_filter, start, end)` | Matching series with points in `[start, end]`. |
| `aggregate(tag_filter, start, end, agg, window=None)` | `avg`/`min`/`max`/`sum`/`count`, optionally window-bucketed. |
| `prune_before(cutoff)` | Drop points with `ts < cutoff`; returns drop count. |
| `apply_retention(now)` | Drop points older than `now - retention`. |
| `set_retention(retention)` | Configure the retention window (or `None`). |
| `series_count(tag_filter=None)` / `point_count(...)` | Counts, optionally filtered. |
| `stats()` | Series, points, chunks, compressed/raw bytes, ratio. |

The compression codecs are also public:
`compress_chunk`/`decompress_chunk`,
`compress_timestamps`/`decompress_timestamps`, and
`compress_values`/`decompress_values`.

## Design notes

- **Why chunks of 128?** Compression is applied per chunk, so an
  out-of-order insert only decompresses and recompresses one chunk.
  Larger chunks compress better but make late writes more expensive;
  128 is a readable middle ground. Chunks split when they exceed the cap.
- **Why reject NaN writes?** A single NaN silently corrupts `avg`/`min`/
  `max`. The codec layer still round-trips NaN bit patterns; the DB layer
  refuses them loudly instead.
- **Window alignment** is absolute (`floor(ts / window) * window`), the
  same convention as Prometheus/InfluxDB bucketing, so buckets from
  different queries line up.

## Tests

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

48 tests cover compression round-trips (including boundary floats,
duplicate timestamps, and randomized inputs), aggregation correctness,
tag filtering, retention, out-of-order writes, and empty queries.

## Project layout

```text
src/time_series_db/
    __init__.py      public exports
    core.py          TimeSeriesDB, inverted index, chunks, aggregation
    compression.py   delta-of-delta + Gorilla XOR codecs
tests/
    test_compression.py
    test_db.py
examples/
    demo.py
```

## License

MIT — see [LICENSE](LICENSE).
