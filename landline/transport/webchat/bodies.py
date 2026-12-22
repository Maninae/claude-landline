"""Event body shaping for the web chat sink: encodable text, bounded size.

- ``encodable`` replaces lone surrogates (model output can carry half an
  emoji) so ``append_event`` never fails on UTF-8 encoding.
- ``status_line_to_meta`` turns one status line into JSON-safe meta, its
  visible text capped (a pasted script can be huge).
- ``split_body`` cuts a long reply into chunks of at most
  ``MAX_BUBBLE_BODY_CHARS`` characters whose JSON form stays under
  ``MAX_BUBBLE_BODY_JSON_BYTES``, preferring a newline near the cut, so no
  chunk can hit the event log's line cap.

Python 3.9, stdlib only.
"""

import json
from typing import Any, Dict, List

from landline.transport.base import StatusLine

MAX_BUBBLE_BODY_CHARS = 200000
# Well under event_log.MAX_EVENT_LINE_BYTES (512 KiB), leaving room for the envelope.
MAX_BUBBLE_BODY_JSON_BYTES = 400000
# How far back from a cut to look for a newline to split on.
NEWLINE_SEARCH_CHARS = 2000


def encodable(text: str) -> str:
    """``text`` unchanged when it encodes as UTF-8, else with bad code points replaced."""
    try:
        text.encode("utf-8")
        return text
    except UnicodeEncodeError:
        return text.encode("utf-8", "replace").decode("utf-8")


def json_size(text: str) -> int:
    return len(json.dumps(text, ensure_ascii=False).encode("utf-8"))


def split_body(body: str) -> List[str]:
    """Chunks that each fit one event; the joined chunks equal ``body``."""
    if len(body) <= MAX_BUBBLE_BODY_CHARS and json_size(body) <= MAX_BUBBLE_BODY_JSON_BYTES:
        return [body]
    chunks: List[str] = []
    start = 0
    while start < len(body):
        end = min(start + MAX_BUBBLE_BODY_CHARS, len(body))
        while end - start > 1 and json_size(body[start:end]) > MAX_BUBBLE_BODY_JSON_BYTES:
            end = start + (end - start) // 2
        if end < len(body):
            newline_at = body.rfind("\n", max(start + 1, end - NEWLINE_SEARCH_CHARS), end)
            if newline_at > start:
                end = newline_at + 1
        chunks.append(body[start:end])
        start = end
    return chunks


# Caps for one status line's visible text (a pasted script can be huge).
MAX_STATUS_LABEL_CHARS = 2000
MAX_STATUS_CODE_CHARS = 20000


def status_line_to_meta(line: StatusLine) -> Dict[str, Any]:
    """JSON-safe dict for one status line (enum members become their string values)."""
    return {
        "kind": line.kind.value,
        "label": encodable(line.label[:MAX_STATUS_LABEL_CHARS]),
        "code": None if line.code is None else encodable(line.code[:MAX_STATUS_CODE_CHARS]),
        "repeat_count": line.repeat_count,
        "level": line.level.value,
    }
