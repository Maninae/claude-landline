"""Helpers shared by the media handlers (photo, voice, document, video).

- ``clear_acks`` is the bail-out half of the receipt invariant: every 👀 the
  core set on an item must reach 👌 (via ``_inject_and_dispatch``) or CLEAR.
- ``neutralize_for_frame`` scrubs untrusted text that lands inside an XML
  frame; each handler passes its own frame-tag set (matching is
  ``runtime.prompt_guard``'s: any case, blanks inside).

Python 3.9, stdlib only.
"""

from datetime import datetime
from typing import Iterable, Sequence, TYPE_CHECKING

from landline.config import TIMEZONE
from landline.runtime.prompt_guard import (
    CAPTION_FRAME_TAG_NAMES,
    LINE_SPLIT_PATTERN,
    frame_tag_pattern,
    neutralize_frame_tags,
)
from landline.transport.base import AckState, InboundItem

if TYPE_CHECKING:  # pragma: no cover - typing-only
    from landline.orchestrator.daemon import LandlineDaemon

FILE_TIMESTAMP_FORMAT = "%Y%m%d_%H%M%S"


def clear_acks(daemon: "LandlineDaemon", items: Iterable[InboundItem]) -> None:
    """Clear the 👀 receipt on every item that bails before dispatch."""
    daemon._ack(list(items), AckState.CLEARED)


def file_timestamp() -> str:
    """Local-time ``YYYYMMDD_HHMMSS`` prefix for downloaded media filenames."""
    return datetime.now(tz=TIMEZONE).strftime(FILE_TIMESTAMP_FORMAT)


def format_size(num_bytes: int) -> str:
    """Human-readable size string; inline-safe for the prompt."""
    if num_bytes >= 1024 * 1024:
        return "%.1f MB" % (num_bytes / (1024.0 * 1024.0))
    if num_bytes >= 1024:
        return "%.1f KB" % (num_bytes / 1024.0)
    return "%d B" % num_bytes


def neutralize_for_frame(text: str, frame_tags: Sequence[str]) -> str:
    """Scrub untrusted text (a file name or path) before it lands inside one of ``frame_tags``.

    - Every line-break character (LF, CR, NEL, U+2028, ...) becomes a space, so a
      line-delimited frame stays one line and the text cannot start a header line.
    - The ``<`` of every open/close tag named in ``frame_tags`` or in
      ``prompt_guard.CAPTION_FRAME_TAG_NAMES`` becomes ``&lt;`` (any case, blanks inside),
      so a hostile name can never close or open a frame.
    - Lossy for a real name containing a frame tag, by design: only the string
      handed to the model changes; the on-disk path is untouched.
    - A second pass is a no-op (``&lt;...`` is not a frame tag).
    """
    scrubbed = LINE_SPLIT_PATTERN.sub(" ", text)
    tag_names = {tag.strip("</>").strip() for tag in frame_tags} | set(CAPTION_FRAME_TAG_NAMES)
    return neutralize_frame_tags(scrubbed, frame_tag_pattern(sorted(tag_names)))
