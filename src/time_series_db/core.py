"""In-memory time-series database kernel.

Design
------
* A *series* is identified by its full tag set (``dict[str, str]``).
* An inverted index maps ``(label_key, label_value)`` to the set of series
  ids carrying that pair, so subset tag filters resolve by set intersection
  instead of scanning every series.
* Each series stores its points in compressed chunks of up to
  ``CHUNK_SIZE`` points (delta-of-delta timestamps + Gorilla XOR values,
  see :mod:`time_series_db.compression`). Chunks are the primary storage:
  inserts decompress one chunk, insert, and recompress it; oversized
  chunks split in two.
* Writes may arrive out of order: points are inserted at their sorted
  position. Writing an existing timestamp in the same series replaces the
  previous value (last write wins).
* Retention is explicit: ``prune_before(cutoff)`` drops older points, and
  ``apply_retention(now)`` uses the configured retention window.
"""

from __future__ import annotations

import bisect
import math
from dataclasses import dataclass, field

from .compression import compress_chunk, decompress_chunk

__all__ = ["TimeSeriesDB", "SeriesResult", "CHUNK_SIZE"]

CHUNK_SIZE = 128

_AGGREGATIONS = ("avg", "min", "max", "sum", "count")


@dataclass(frozen=True)
class SeriesResult:
    """One series returned by a range query."""

    tags: dict[str, str]
    points: list[tuple[int, float]]


class _Chunk:
    """A compressed block of sorted points; compressed bytes are primary."""

    __slots__ = ("_data", "count", "min_ts", "max_ts")

    def __init__(self, points: list[tuple[int, float]] | None = None) -> None:
        pts = points or []
        self._data = compress_chunk(pts)
        self.count = len(pts)
        self.min_ts = pts[0][0] if pts else None
        self.max_ts = pts[-1][0] if pts else None

    @property
    def compressed_size(self) -> int:
        return len(self._data)

    def points(self) -> list[tuple[int, float]]:
        return decompress_chunk(self._data)

    def insert(self, ts: int, value: float) -> None:
        pts = self.points()
        timestamps = [p[0] for p in pts]
        idx = bisect.bisect_left(timestamps, ts)
        if idx < len(pts) and pts[idx][0] == ts:
            pts[idx] = (ts, value)  # last write wins
        else:
            pts.insert(idx, (ts, value))
        self._data = compress_chunk(pts)
        self.count = len(pts)
        self.min_ts, self.max_ts = pts[0][0], pts[-1][0]

    def split(self) -> tuple["_Chunk", "_Chunk"]:
        pts = self.points()
        mid = len(pts) // 2
        return _Chunk(pts[:mid]), _Chunk(pts[mid:])

    def prune_before(self, cutoff: int) -> int:
        """Drop points with ``ts < cutoff``; return how many were removed."""
        if self.count == 0 or (self.max_ts is not None and self.max_ts < cutoff):
            removed = self.count
            self._data = compress_chunk([])
            self.count = 0
            self.min_ts = self.max_ts = None
            return removed
        if self.min_ts is not None and self.min_ts >= cutoff:
            return 0
        pts = [p for p in self.points() if p[0] >= cutoff]
        removed = self.count - len(pts)
        self._data = compress_chunk(pts)
        self.count = len(pts)
        self.min_ts = pts[0][0] if pts else None
        self.max_ts = pts[-1][0] if pts else None
        return removed


@dataclass
class _Series:
    tags: dict[str, str]
    chunks: list[_Chunk] = field(default_factory=list)

    @property
    def point_count(self) -> int:
        return sum(c.count for c in self.chunks)

    def insert(self, ts: int, value: float) -> None:
        if not self.chunks:
            self.chunks.append(_Chunk([(ts, value)]))
            return
        target = self.chunks[-1]
        target_idx = len(self.chunks) - 1
        for i, chunk in enumerate(self.chunks):
            if chunk.max_ts is not None and ts <= chunk.max_ts:
                target, target_idx = chunk, i
                break
        target.insert(ts, value)
        if target.count > CHUNK_SIZE:
            left, right = target.split()
            self.chunks[target_idx : target_idx + 1] = [left, right]

    def range_points(self, start: int, end: int) -> list[tuple[int, float]]:
        out: list[tuple[int, float]] = []
        for chunk in self.chunks:
            if chunk.count == 0:
                continue
            if chunk.max_ts is not None and chunk.max_ts < start:
                continue
            if chunk.min_ts is not None and chunk.min_ts > end:
                continue
            out.extend(p for p in chunk.points() if start <= p[0] <= end)
        return out

    def prune_before(self, cutoff: int) -> int:
        removed = sum(c.prune_before(cutoff) for c in self.chunks)
        self.chunks = [c for c in self.chunks if c.count > 0]
        return removed

    @property
    def compressed_size(self) -> int:
        return sum(c.compressed_size for c in self.chunks)


class TimeSeriesDB:
    """A small, dependency-free time-series database.

    Timestamps are integers in any consistent unit (seconds, milliseconds,
    nanoseconds). Values are floats.

    >>> db = TimeSeriesDB()
    >>> db.write({"metric": "cpu", "host": "a"}, 1000, 0.5)
    >>> db.query({"host": "a"}, 0, 2000)[0].points
    [(1000, 0.5)]
    """

    def __init__(self, retention: int | None = None) -> None:
        if retention is not None and retention < 0:
            raise ValueError("retention must be >= 0 or None")
        self._retention = retention
        self._series: dict[int, _Series] = {}
        self._series_by_key: dict[frozenset, int] = {}
        # Inverted index: (label_key, label_value) -> {series_id, ...}
        self._index: dict[tuple[str, str], set[int]] = {}
        self._next_id = 0

    # -- writes -----------------------------------------------------------

    def write(self, tags: dict[str, str], timestamp: int, value: float) -> None:
        """Append one point; out-of-order timestamps are inserted sorted.

        A second write at an existing timestamp in the same series
        replaces the stored value.
        """
        if not isinstance(timestamp, int) or isinstance(timestamp, bool):
            raise TypeError("timestamp must be an integer")
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise TypeError("value must be a number")
        if math.isnan(float(value)):
            raise ValueError("NaN values are not accepted; they break aggregation")
        series = self._get_or_create_series(tags)
        series.insert(timestamp, float(value))

    def write_many(self, tags: dict[str, str], points: list[tuple[int, float]]) -> None:
        for ts, value in points:
            self.write(tags, ts, value)

    def _get_or_create_series(self, tags: dict[str, str]) -> _Series:
        clean: dict[str, str] = {}
        for key, val in tags.items():
            if not isinstance(key, str) or not isinstance(val, str):
                raise TypeError("tag keys and values must be strings")
            if not key:
                raise ValueError("tag keys must not be empty")
            clean[key] = val
        key = frozenset(clean.items())
        series_id = self._series_by_key.get(key)
        if series_id is None:
            series_id = self._next_id
            self._next_id += 1
            self._series_by_key[key] = series_id
            self._series[series_id] = _Series(tags=dict(clean))
            for label in clean.items():
                self._index.setdefault(label, set()).add(series_id)
        return self._series[series_id]

    # -- tag filtering ------------------------------------------------------

    def _matching_series_ids(self, tag_filter: dict[str, str] | None) -> list[int]:
        if not tag_filter:
            return sorted(self._series)
        candidate_sets = []
        for label in tag_filter.items():
            ids = self._index.get(label)
            if not ids:
                return []
            candidate_sets.append(ids)
        matched = set.intersection(*candidate_sets) if candidate_sets else set(self._series)
        return sorted(matched)

    def series_count(self, tag_filter: dict[str, str] | None = None) -> int:
        return len(self._matching_series_ids(tag_filter))

    def point_count(self, tag_filter: dict[str, str] | None = None) -> int:
        return sum(self._series[i].point_count for i in self._matching_series_ids(tag_filter))

    # -- queries ------------------------------------------------------------

    def query(
        self,
        tag_filter: dict[str, str] | None,
        start: int,
        end: int,
    ) -> list[SeriesResult]:
        """Return matching series with points in ``[start, end]`` (inclusive).

        Series with no points in range are omitted. Results are ordered by
        series creation order, points by timestamp.
        """
        if start > end:
            raise ValueError("start must be <= end")
        results: list[SeriesResult] = []
        for series_id in self._matching_series_ids(tag_filter):
            series = self._series[series_id]
            pts = series.range_points(start, end)
            if pts:
                results.append(SeriesResult(tags=dict(series.tags), points=pts))
        return results

    def aggregate(
        self,
        tag_filter: dict[str, str] | None,
        start: int,
        end: int,
        agg: str = "avg",
        window: int | None = None,
    ) -> float | list[tuple[int, float]] | None:
        """Aggregate all matching points in ``[start, end]``.

        ``agg`` is one of ``avg``, ``min``, ``max``, ``sum``, ``count``.
        Without ``window`` a single value is returned (``None`` when no
        points match, except ``count`` which returns ``0.0``).
        With ``window`` (same unit as timestamps) the range is split into
        buckets aligned to ``floor(ts / window) * window`` and a sorted
        list of ``(bucket_start, value)`` is returned for non-empty
        buckets only.
        """
        if agg not in _AGGREGATIONS:
            raise ValueError(f"agg must be one of {_AGGREGATIONS}, got {agg!r}")
        if start > end:
            raise ValueError("start must be <= end")
        if window is not None and window <= 0:
            raise ValueError("window must be a positive integer")

        points: list[tuple[int, float]] = []
        for result in self.query(tag_filter, start, end):
            points.extend(result.points)

        if window is None:
            return _reduce([v for _, v in points], agg)

        buckets: dict[int, list[float]] = {}
        for ts, value in points:
            bucket_start = (ts // window) * window
            buckets.setdefault(bucket_start, []).append(value)
        return [
            (bucket_start, _reduce(values, agg))  # type: ignore[arg-type]
            for bucket_start, values in sorted(buckets.items())
        ]

    # -- retention ------------------------------------------------------------

    def prune_before(self, cutoff: int) -> int:
        """Drop every point with ``timestamp < cutoff``; return drop count."""
        return sum(s.prune_before(cutoff) for s in self._series.values())

    def apply_retention(self, now: int) -> int:
        """Drop points older than ``now - retention``; return drop count."""
        if self._retention is None:
            raise ValueError("no retention window configured")
        return self.prune_before(now - self._retention)

    def set_retention(self, retention: int | None) -> None:
        if retention is not None and retention < 0:
            raise ValueError("retention must be >= 0 or None")
        self._retention = retention

    # -- stats ------------------------------------------------------------------

    def stats(self) -> dict[str, float | int]:
        """Storage statistics, including the achieved compression ratio."""
        points = self.point_count()
        compressed = sum(s.compressed_size for s in self._series.values())
        raw = points * 16  # 8-byte timestamp + 8-byte float per point
        return {
            "series": len(self._series),
            "points": points,
            "chunks": sum(len(s.chunks) for s in self._series.values()),
            "compressed_bytes": compressed,
            "raw_bytes": raw,
            "compression_ratio": (raw / compressed) if compressed else 0.0,
        }


def _reduce(values: list[float], agg: str) -> float | None:
    if agg == "count":
        return float(len(values))
    if not values:
        return None
    if agg == "avg":
        return sum(values) / len(values)
    if agg == "min":
        return min(values)
    if agg == "max":
        return max(values)
    return sum(values)  # "sum"
