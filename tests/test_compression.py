import math
import random
import struct
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from time_series_db.compression import (  # noqa: E402
    compress_chunk,
    compress_timestamps,
    compress_values,
    decompress_chunk,
    decompress_timestamps,
    decompress_values,
)


def bits(value: float) -> int:
    return struct.unpack(">Q", struct.pack(">d", value))[0]


class TestTimestampCompression(unittest.TestCase):
    def roundtrip(self, timestamps):
        self.assertEqual(decompress_timestamps(compress_timestamps(timestamps)), timestamps)

    def test_empty(self):
        self.roundtrip([])

    def test_single_point(self):
        self.roundtrip([1_700_000_000])

    def test_two_points(self):
        self.roundtrip([1000, 1010])

    def test_regular_interval_compresses_well(self):
        timestamps = [1_700_000_000 + i * 15 for i in range(1000)]
        blob = compress_timestamps(timestamps)
        self.roundtrip(timestamps)
        self.assertLess(len(blob), 200)  # vs 8000 raw bytes

    def test_same_timestamps(self):
        self.roundtrip([500, 500, 500, 500])

    def test_irregular_and_large_jumps(self):
        self.roundtrip([0, 1, 3, 100, 101, 5000, 5001, 10**12, 10**12 + 7])

    def test_negative_timestamps(self):
        self.roundtrip([-1000, -500, 0, 500])

    def test_random_sorted_roundtrip(self):
        rng = random.Random(42)
        ts = 0
        timestamps = []
        for _ in range(500):
            ts += rng.randint(0, 10_000)
            timestamps.append(ts)
        self.roundtrip(timestamps)

    def test_rejects_non_integer(self):
        with self.assertRaises(TypeError):
            compress_timestamps([1.5])  # type: ignore[list-item]


class TestValueCompression(unittest.TestCase):
    def roundtrip(self, values):
        decoded = decompress_values(compress_values(values))
        self.assertEqual(len(decoded), len(values))
        for original, got in zip(values, decoded):
            self.assertEqual(bits(original), bits(got))  # bit-exact, NaN-safe

    def test_empty(self):
        self.roundtrip([])

    def test_single_point(self):
        self.roundtrip([3.25])

    def test_repeated_values(self):
        self.roundtrip([1.5] * 100)

    def test_negative_values(self):
        self.roundtrip([-1.5, -2.75, -0.001, 0.0, -0.0])

    def test_extreme_floats(self):
        self.roundtrip(
            [
                1.7976931348623157e308,   # max float
                5e-324,                   # min subnormal
                -1.7976931348623157e308,
                2.2250738585072014e-308,  # min normal
                math.inf,
                -math.inf,
                0.1,
                1e100,
                1e-100,
            ]
        )

    def test_nan_bit_pattern_preserved(self):
        self.roundtrip([float("nan"), 1.0, float("nan")])

    def test_random_roundtrip(self):
        rng = random.Random(7)
        self.roundtrip([rng.uniform(-1e6, 1e6) for _ in range(500)])

    def test_smooth_series_compresses(self):
        # Binary-exact steps keep trailing zeros in the XOR, as with
        # quantized sensor readings; Gorilla exploits exactly that.
        values = [20.0 + 0.25 * (i % 40) for i in range(1000)]
        blob = compress_values(values)
        self.roundtrip(values)
        self.assertLess(len(blob), 1000 * 8 // 2)


class TestChunkCompression(unittest.TestCase):
    def test_empty_chunk(self):
        self.assertEqual(decompress_chunk(compress_chunk([])), [])

    def test_single_point_chunk(self):
        self.assertEqual(decompress_chunk(compress_chunk([(42, -1.5)])), [(42, -1.5)])

    def test_same_timestamp_chunk(self):
        points = [(100, 1.0), (100, 2.0), (100, 3.0)]
        self.assertEqual(decompress_chunk(compress_chunk(points)), points)

    def test_full_roundtrip(self):
        points = [(1000 + i * 10, float(i) - 50.0) for i in range(200)]
        self.assertEqual(decompress_chunk(compress_chunk(points)), points)

    def test_corrupt_chunk_raises(self):
        with self.assertRaises(ValueError):
            decompress_chunk(b"\xff\xff\xff")


if __name__ == "__main__":
    unittest.main()
