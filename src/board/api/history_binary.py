"""Opt-in columnar transport for independently reduced series.

TBH1, uint32 little-endian metadata length, UTF-8 JSON, zero padding to
eight bytes, then one pair of little-endian float64 columns per series.
Metadata contains IDs, line breaks and anomaly summaries in request order.
"""

import json
import struct
import sys
from array import array

from board.api.history import ReducedHistory

MEDIA_TYPE = "application/vnd.torch-board.history.v1+binary"


def _little_endian(column: array[float]) -> memoryview:
    if column.itemsize != 8 or column.typecode != "d":
        raise ValueError("Expected 64-bit doubles")
    if sys.byteorder != "little":
        column = column[:]
        column.byteswap()
    return memoryview(column).cast("B")


def encode_history(history: ReducedHistory) -> bytes:
    metadata = history.model_dump(
        mode="json", exclude={"series": {"__all__": {"steps", "values"}}}
    )
    header = json.dumps(metadata, separators=(",", ":"), allow_nan=False).encode()
    parts: list[bytes | memoryview] = [
        struct.pack("<4sI", b"TBH1", len(header)),
        header,
        bytes(-len(header) % 8),
    ]
    for series in history.series:
        parts.extend((_little_endian(series.steps), _little_endian(series.values)))
    return b"".join(parts)
