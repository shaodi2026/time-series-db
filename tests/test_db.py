import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from time_series_db import TimeSeriesDB  # noqa: E402


def seeded_db() -> TimeSeriesDB:
    db = TimeSeriesDB()
    for i in range(10):
        db.write({"metric": "cpu", "host": "a"}, 1000 + i * 10, float(i))
        db.write({"metric": "cpu", "host": "b"}, 1000 + i * 10, float(i) + 100.0)
        db.write({"metric": "mem", "host": "a"}, 1000 + i * 10, float(i) + 200.0)
    return db


class TestWriteAndQuery(unittest.TestCase):
    def test_query_returns_points_in_range_inclusive(self):
        db = seeded_db()
        results = db.query({"metric": "cpu", "host": "a"}, 1010, 1030)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].points, [(1010, 1.0), (1020, 2.0), (1030, 3.0)])

    def test_tag_subset_filter_matches_multiple_series(self):
        db = seeded_db()
        results = db.query({"host": "a"}, 1000, 1090)
        self.assertEqual(len(results), 2)
        metrics = {r.tags["metric"] for r in results}
        self.assertEqual(metrics, {"cpu", "mem"})

    def test_tag_filter_no_match(self):
        db = seeded_db()
        self.assertEqual(db.query({"host": "missing"}, 0, 10**9), [])

    def test_empty_filter_matches_all_series(self):
        db = seeded_db()
        self.assertEqual(len(db.query(None, 1000, 1090)), 3)

    def test_empty_query_range(self):
        db = seeded_db()
        self.assertEqual(db.query({"metric": "cpu"}, 5000, 6000), [])

    def test_query_on_empty_db(self):
        db = TimeSeriesDB()
        self.assertEqual(db.query(None, 0, 100), [])
        self.assertEqual(db.series_count(), 0)
        self.assertEqual(db.point_count(), 0)

    def test_invalid_range_raises(self):
        db = seeded_db()
        with self.assertRaises(ValueError):
            db.query(None, 100, 50)

    def test_out_of_order_writes_are_sorted(self):
        db = TimeSeriesDB()
        tags = {"metric": "cpu"}
        for ts, value in [(30, 3.0), (10, 1.0), (20, 2.0), (0, 0.0)]:
            db.write(tags, ts, value)
        points = db.query(tags, 0, 30)[0].points
        self.assertEqual(points, [(0, 0.0), (10, 1.0), (20, 2.0), (30, 3.0)])

    def test_duplicate_timestamp_last_write_wins(self):
        db = TimeSeriesDB()
        tags = {"metric": "cpu"}
        db.write(tags, 10, 1.0)
        db.write(tags, 10, 2.0)
        self.assertEqual(db.query(tags, 0, 20)[0].points, [(10, 2.0)])
        self.assertEqual(db.point_count(), 1)

    def test_series_identity_is_full_tag_set(self):
        db = TimeSeriesDB()
        db.write({"metric": "cpu", "host": "a"}, 0, 1.0)
        db.write({"host": "a", "metric": "cpu"}, 10, 2.0)  # same set, other order
        self.assertEqual(db.series_count(), 1)
        self.assertEqual(db.point_count(), 2)

    def test_many_points_span_multiple_chunks(self):
        db = TimeSeriesDB()
        tags = {"metric": "cpu"}
        db.write_many(tags, [(i * 10, float(i)) for i in range(1000)])
        # An out-of-order write into an early (sealed) chunk still lands sorted.
        db.write(tags, 5, -1.0)
        points = db.query(tags, 0, 100)[0].points
        self.assertEqual(points[1], (5, -1.0))
        self.assertEqual(db.point_count(), 1001)
        self.assertGreater(db.stats()["chunks"], 1)

    def test_invalid_writes_raise(self):
        db = TimeSeriesDB()
        with self.assertRaises(TypeError):
            db.write({"metric": "cpu"}, 1.5, 1.0)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            db.write({"metric": "cpu"}, 1, float("nan"))
        with self.assertRaises(TypeError):
            db.write({1: "cpu"}, 1, 1.0)  # type: ignore[dict-item]


class TestAggregation(unittest.TestCase):
    def test_avg_min_max_sum_count(self):
        db = seeded_db()
        flt = {"metric": "cpu", "host": "a"}  # values 0..9
        self.assertEqual(db.aggregate(flt, 1000, 1090, "avg"), 4.5)
        self.assertEqual(db.aggregate(flt, 1000, 1090, "min"), 0.0)
        self.assertEqual(db.aggregate(flt, 1000, 1090, "max"), 9.0)
        self.assertEqual(db.aggregate(flt, 1000, 1090, "sum"), 45.0)
        self.assertEqual(db.aggregate(flt, 1000, 1090, "count"), 10.0)

    def test_aggregation_across_series(self):
        db = seeded_db()
        # cpu on both hosts: 0..9 and 100..109 -> avg 54.5
        self.assertEqual(db.aggregate({"metric": "cpu"}, 1000, 1090, "avg"), 54.5)

    def test_aggregation_partial_range(self):
        db = seeded_db()
        flt = {"metric": "cpu", "host": "a"}
        self.assertEqual(db.aggregate(flt, 1020, 1040, "sum"), 9.0)  # 2+3+4

    def test_aggregation_empty_result(self):
        db = seeded_db()
        self.assertIsNone(db.aggregate({"host": "missing"}, 0, 100, "avg"))
        self.assertEqual(db.aggregate({"host": "missing"}, 0, 100, "count"), 0.0)

    def test_windowed_aggregation(self):
        db = TimeSeriesDB()
        tags = {"metric": "cpu"}
        db.write_many(tags, [(0, 1.0), (10, 3.0), (60, 10.0), (70, 20.0), (130, 5.0)])
        result = db.aggregate(tags, 0, 200, "avg", window=60)
        self.assertEqual(result, [(0, 2.0), (60, 15.0), (120, 5.0)])

    def test_windowed_count_skips_empty_buckets(self):
        db = TimeSeriesDB()
        tags = {"metric": "cpu"}
        db.write(tags, 0, 1.0)
        db.write(tags, 1000, 1.0)
        result = db.aggregate(tags, 0, 2000, "count", window=60)
        self.assertEqual(result, [(0, 1.0), (960, 1.0)])

    def test_invalid_aggregation_raises(self):
        db = seeded_db()
        with self.assertRaises(ValueError):
            db.aggregate(None, 0, 100, "median")
        with self.assertRaises(ValueError):
            db.aggregate(None, 0, 100, "avg", window=0)


class TestRetention(unittest.TestCase):
    def test_prune_before_drops_old_points(self):
        db = seeded_db()
        removed = db.prune_before(1050)
        self.assertEqual(removed, 15)  # 5 timestamps x 3 series
        self.assertEqual(db.point_count(), 15)
        results = db.query({"metric": "cpu", "host": "a"}, 0, 10**9)
        self.assertEqual(results[0].points[0], (1050, 5.0))

    def test_prune_everything(self):
        db = seeded_db()
        self.assertEqual(db.prune_before(10**9), 30)
        self.assertEqual(db.query(None, 0, 10**9), [])

    def test_prune_nothing(self):
        db = seeded_db()
        self.assertEqual(db.prune_before(0), 0)
        self.assertEqual(db.point_count(), 30)

    def test_apply_retention_window(self):
        db = TimeSeriesDB(retention=100)
        tags = {"metric": "cpu"}
        db.write_many(tags, [(0, 1.0), (50, 2.0), (150, 3.0), (200, 4.0)])
        removed = db.apply_retention(now=200)  # cutoff = 100
        self.assertEqual(removed, 2)
        self.assertEqual(db.query(tags, 0, 200)[0].points, [(150, 3.0), (200, 4.0)])

    def test_apply_retention_without_config_raises(self):
        db = TimeSeriesDB()
        with self.assertRaises(ValueError):
            db.apply_retention(now=100)

    def test_writes_continue_after_prune(self):
        db = seeded_db()
        db.prune_before(1050)
        db.write({"metric": "cpu", "host": "a"}, 2000, 42.0)
        points = db.query({"metric": "cpu", "host": "a"}, 0, 3000)[0].points
        self.assertEqual(points[-1], (2000, 42.0))


class TestStats(unittest.TestCase):
    def test_stats_report_compression(self):
        db = TimeSeriesDB()
        db.write_many({"metric": "cpu"}, [(i * 10, 20.0 + i * 0.01) for i in range(1000)])
        stats = db.stats()
        self.assertEqual(stats["series"], 1)
        self.assertEqual(stats["points"], 1000)
        self.assertEqual(stats["raw_bytes"], 16000)
        self.assertLess(stats["compressed_bytes"], stats["raw_bytes"])
        self.assertGreater(stats["compression_ratio"], 1.0)


if __name__ == "__main__":
    unittest.main()
