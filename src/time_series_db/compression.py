"""Chunk compression: delta-of-delta timestamps + Gorilla-style XOR floats.

Both codecs are lossless for every input they accept, including single
points, duplicate timestamps, negative values, and extreme floats
(subnormals, +/-inf, NaN bit patterns are preserved via raw 64-bit XOR).
Timestamps are signed 64-bit integers (any unit: seconds, ms, ns).
"""

from __future__ import annotations

import struct

__all__ = [
    "compress_timestamps",
    "decompress_timestamps",
    "compress_values",
    "decompress_values",
    "compress_chunk",
    "decompress_chunk",
]


# ---------------------------------------------------------------------------
# Bit-level I/O
# ---------------------------------------------------------------------------

class _BitWriter:
    __slots__ = ("_buf", "_acc", "_nbits")

    def __init__(self) -> None:
        self._buf = bytearray()
        self._acc = 0
        self._nbits = 0

    def write(self, value: int, nbits: int) -> None:
        if nbits == 0:
            return
        if value < 0 or value >= (1 << nbits):
            raise ValueError(f"value {value} does not fit in {nbits} bits")
        self._acc = (self._acc << nbits) | value
        self._nbits += nbits
        while self._nbits >= 8:
            self._nbits -= 8
            self._buf.append((self._acc >> self._nbits) & 0xFF)
        self._acc &= (1 << self._nbits) - 1 if self._nbits else 0

    def to_bytes(self) -> bytes:
        if self._nbits:
            return bytes(self._buf) + bytes([(self._acc << (8 - self._nbits)) & 0xFF])
        return bytes(self._buf)


class _BitReader:
    __slots__ = ("_data", "_pos")

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0  # bit position

    def read(self, nbits: int) -> int:
        value = 0
        for _ in range(nbits):
            byte_idx = self._pos >> 3
            if byte_idx >= len(self._data):
                raise ValueError("truncated bitstream")
            bit = (self._data[byte_idx] >> (7 - (self._pos & 7))) & 1
            value = (value << 1) | bit
            self._pos += 1
        return value


# ---------------------------------------------------------------------------
# Varints (unsigned LEB128 + zigzag for signed)
# ---------------------------------------------------------------------------

def _write_uvarint(out: bytearray, value: int) -> None:
    if value < 0:
        raise ValueError("uvarint cannot encode negative values")
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return


def _read_uvarint(data: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if pos >= len(data):
            raise ValueError("truncated varint")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, pos
        shift += 7
        if shift > 70:
            raise ValueError("varint too long")


def _zigzag_encode(value: int) -> int:
    return (value << 1) ^ (value >> 63) if value >= 0 else ((-value << 1) - 1)


def _zigzag_decode(value: int) -> int:
    return (value >> 1) ^ -(value & 1)


# ---------------------------------------------------------------------------
# Timestamps: delta-of-delta (Gorilla)
# ---------------------------------------------------------------------------

def compress_timestamps(timestamps: list[int]) -> bytes:
    """Compress a non-decreasing list of integer timestamps losslessly."""
    out = bytearray()
    _write_uvarint(out, len(timestamps))
    if not timestamps:
        return bytes(out)
    for ts in timestamps:
        if not isinstance(ts, int) or isinstance(ts, bool):
            raise TypeError("timestamps must be integers")
    _write_uvarint(out, _zigzag_encode(timestamps[0]))
    if len(timestamps) == 1:
        return bytes(out)

    first_delta = timestamps[1] - timestamps[0]
    _write_uvarint(out, _zigzag_encode(first_delta))

    writer = _BitWriter()
    prev_delta = first_delta
    for i in range(2, len(timestamps)):
        delta = timestamps[i] - timestamps[i - 1]
        dod = delta - prev_delta
        prev_delta = delta
        if dod == 0:
            writer.write(0, 1)
        elif -63 <= dod <= 64:
            writer.write(0b10, 2)
            writer.write(dod + 63, 7)
        elif -255 <= dod <= 256:
            writer.write(0b110, 3)
            writer.write(dod + 255, 9)
        elif -2047 <= dod <= 2048:
            writer.write(0b1110, 4)
            writer.write(dod + 2047, 12)
        else:
            writer.write(0b1111, 4)
            writer.write(dod & 0xFFFFFFFFFFFFFFFF, 64)
    out += writer.to_bytes()
    return bytes(out)


def decompress_timestamps(data: bytes) -> list[int]:
    count, pos = _read_uvarint(data, 0)
    if count == 0:
        return []
    first, pos = _read_uvarint(data, pos)
    timestamps = [_zigzag_decode(first)]
    if count == 1:
        return timestamps
    first_delta_enc, pos = _read_uvarint(data, pos)
    prev_delta = _zigzag_decode(first_delta_enc)
    timestamps.append(timestamps[0] + prev_delta)
    if count == 2:
        return timestamps

    reader = _BitReader(data[pos:])
    for _ in range(2, count):
        if reader.read(1) == 0:
            dod = 0
        elif reader.read(1) == 0:  # '10'
            dod = reader.read(7) - 63
        elif reader.read(1) == 0:  # '110'
            dod = reader.read(9) - 255
        elif reader.read(1) == 0:  # '1110'
            dod = reader.read(12) - 2047
        else:  # '1111'
            raw = reader.read(64)
            dod = raw - (1 << 64) if raw >= (1 << 63) else raw
        delta = prev_delta + dod
        prev_delta = delta
        timestamps.append(timestamps[-1] + delta)
    return timestamps


# ---------------------------------------------------------------------------
# Values: Gorilla XOR compression on raw IEEE-754 bit patterns
# ---------------------------------------------------------------------------

def _float_to_bits(value: float) -> int:
    return struct.unpack(">Q", struct.pack(">d", float(value)))[0]


def _bits_to_float(bits: int) -> float:
    return struct.unpack(">d", struct.pack(">Q", bits & 0xFFFFFFFFFFFFFFFF))[0]


def compress_values(values: list[float]) -> bytes:
    """Compress floats losslessly with Gorilla XOR encoding."""
    out = bytearray()
    _write_uvarint(out, len(values))
    if not values:
        return bytes(out)

    writer = _BitWriter()
    prev_bits = _float_to_bits(values[0])
    writer.write(prev_bits, 64)
    prev_leading: int | None = None
    prev_trailing: int | None = None

    for value in values[1:]:
        bits = _float_to_bits(value)
        xor = bits ^ prev_bits
        prev_bits = bits
        if xor == 0:
            writer.write(0, 1)
            continue
        writer.write(1, 1)
        leading = 64 - xor.bit_length()
        trailing = (xor & -xor).bit_length() - 1
        if (
            prev_leading is not None
            and prev_trailing is not None
            and leading >= prev_leading
            and trailing >= prev_trailing
        ):
            writer.write(0, 1)
            meaningful = 64 - prev_leading - prev_trailing
            writer.write(xor >> prev_trailing, meaningful)
        else:
            writer.write(1, 1)
            meaningful = 64 - leading - trailing
            writer.write(leading, 6)
            writer.write(meaningful - 1, 6)
            writer.write(xor >> trailing, meaningful)
            prev_leading, prev_trailing = leading, trailing
    out += writer.to_bytes()
    return bytes(out)


def decompress_values(data: bytes) -> list[float]:
    count, pos = _read_uvarint(data, 0)
    if count == 0:
        return []
    reader = _BitReader(data[pos:])
    prev_bits = reader.read(64)
    values = [_bits_to_float(prev_bits)]
    prev_leading: int | None = None
    prev_trailing: int | None = None

    for _ in range(1, count):
        if reader.read(1) == 0:
            values.append(_bits_to_float(prev_bits))
            continue
        if prev_leading is not None and reader.read(1) == 0:
            meaningful = 64 - prev_leading - prev_trailing  # type: ignore[operator]
            xor = reader.read(meaningful) << prev_trailing  # type: ignore[operator]
        else:
            # When prev_leading is None the control bit was not yet read.
            if prev_leading is None:
                if reader.read(1) != 1:
                    raise ValueError("corrupt value stream")
            leading = reader.read(6)
            meaningful = reader.read(6) + 1
            trailing = 64 - leading - meaningful
            if trailing < 0:
                raise ValueError("corrupt value stream")
            xor = reader.read(meaningful) << trailing
            prev_leading, prev_trailing = leading, trailing
        prev_bits = prev_bits ^ xor
        values.append(_bits_to_float(prev_bits))
    return values


# ---------------------------------------------------------------------------
# Whole chunk: timestamps section + values section
# ---------------------------------------------------------------------------

def compress_chunk(points: list[tuple[int, float]]) -> bytes:
    """Compress sorted ``(timestamp, value)`` points into one chunk."""
    timestamps = [p[0] for p in points]
    values = [p[1] for p in points]
    ts_blob = compress_timestamps(timestamps)
    val_blob = compress_values(values)
    out = bytearray()
    _write_uvarint(out, len(ts_blob))
    out += ts_blob
    out += val_blob
    return bytes(out)


def decompress_chunk(data: bytes) -> list[tuple[int, float]]:
    if not data:
        return []
    ts_len, pos = _read_uvarint(data, 0)
    timestamps = decompress_timestamps(data[pos : pos + ts_len])
    values = decompress_values(data[pos + ts_len :])
    if len(timestamps) != len(values):
        raise ValueError("corrupt chunk: timestamp/value count mismatch")
    return list(zip(timestamps, values))
