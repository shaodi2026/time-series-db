"""time-series-db: a dependency-free time-series database kernel.

Tag-indexed series, Gorilla-style chunk compression, range aggregation
with time-window bucketing, and retention pruning. Python 3.11+.
"""

from .compression import (
    compress_chunk,
    compress_timestamps,
    compress_values,
    decompress_chunk,
    decompress_timestamps,
    decompress_values,
)
from .core import CHUNK_SIZE, SeriesResult, TimeSeriesDB

__version__ = "0.1.0"

__all__ = [
    "TimeSeriesDB",
    "SeriesResult",
    "CHUNK_SIZE",
    "compress_chunk",
    "decompress_chunk",
    "compress_timestamps",
    "decompress_timestamps",
    "compress_values",
    "decompress_values",
    "__version__",
]
