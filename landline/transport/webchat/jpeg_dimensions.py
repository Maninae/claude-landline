"""Bounded JPEG header walk: (width, height) from the first SOF marker, or None.

Used only by the Telegram mirror before it copies a photo into the web media
store, so the store never holds a "photo" whose size cannot be read.

- Input is at most ``JPEG_SCAN_MAX_BYTES`` already read into memory; the walk
  is by index over that buffer and meets at most ``MAX_SEGMENTS`` markers, so
  no byte pattern makes it cost more than that many steps.
- Must start ``FF D8 FF`` (SOI, then a marker). Runs of ``0xFF`` fill bytes are
  skipped with one regex match; stray bytes between segments skip to the next
  ``0xFF`` (as libjpeg tolerates). Standalone markers (TEM, RST0-7) carry no
  length. A SOF (``C0``-``CF`` except DHT ``C4``, JPG ``C8``, DAC ``CC``) gives
  height then width (big-endian) after the precision byte; zero is refused.
- The answer stands only once SOS or EOI follows the SOF inside the window.

Python 3.9, stdlib only.
"""

import re
import struct
from typing import Optional, Tuple

JPEG_SCAN_MAX_BYTES = 4 * 1024 * 1024
MAX_SEGMENTS = 1024
JPEG_MAGIC = b"\xff\xd8\xff"
SOF_MARKERS = frozenset(range(0xC0, 0xD0)) - {0xC4, 0xC8, 0xCC}
MARKER_SOS = 0xDA
MARKER_EOI = 0xD9
FILL_BYTES = re.compile(b"\xff+")


def is_standalone_marker(code: int) -> bool:
    """TEM and RST0-7 have no length field."""
    return code == 0x01 or 0xD0 <= code <= 0xD7


def jpeg_dimensions(data: bytes) -> Optional[Tuple[int, int]]:
    """(width, height) of a well-formed JPEG header in ``data``, else None (rules above)."""
    data = data[:JPEG_SCAN_MAX_BYTES]
    if not data.startswith(JPEG_MAGIC):
        return None
    position, segments, dimensions = 2, 0, None
    while position < len(data):
        segments += 1
        if segments > MAX_SEGMENTS:
            return None
        if data[position] != 0xFF:
            position = data.find(b"\xff", position)
            if position < 0:
                return None
        position = FILL_BYTES.match(data, position).end()
        if position >= len(data):
            return None
        code = data[position]
        position += 1
        if code in (MARKER_SOS, MARKER_EOI):
            return dimensions
        if is_standalone_marker(code):
            continue
        if code == 0x00 or position + 2 > len(data):
            return None
        length = struct.unpack(">H", data[position:position + 2])[0]
        if length < 2:
            return None
        if code in SOF_MARKERS and dimensions is None:
            body = data[position + 2:position + 7]
            if len(body) < 5:
                return None
            height, width = struct.unpack(">HH", body[1:5])
            if not width or not height:
                return None
            dimensions = (width, height)
        position += length
    return None
