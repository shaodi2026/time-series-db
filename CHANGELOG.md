# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-08

### Added

- `TimeSeriesDB` with tag-set series identity and an inverted index over
  `(label_key, label_value)` pairs for subset tag filtering.
- Chunk storage (128 points per chunk) using delta-of-delta timestamp
  compression and Gorilla-style XOR float compression; both codecs are
  lossless, including for single points, duplicate timestamps, negative
  values, subnormals, and infinities.
- Out-of-order writes inserted at their sorted position; a repeated
  timestamp in the same series replaces the previous value.
- Range queries and aggregation (`avg`, `min`, `max`, `sum`, `count`)
  with optional time-window bucketing aligned to `floor(ts / window)`.
- Retention pruning via `prune_before(cutoff)` and `apply_retention(now)`.
- Storage statistics including achieved compression ratio.
- Runnable example in `examples/demo.py` and a 48-test `unittest` suite.
