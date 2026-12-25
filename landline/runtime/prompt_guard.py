"""Keep owner text from passing for prompt structure that Landline writes itself.

Owner text (a typed message, a caption, a voice transcript, a file name) lands in a
prompt next to lines Landline builds: the source tag (``[via web]``), the ``[message N]``
header of a coalesced turn, handler headers (``[Image saved at: ...]``, ``[document: ...]``,
``[video: ...]``, ``[archive: ...]``, ``[voice note, ...]``) and XML frames around
untrusted text (``<voice_note>``, ``<document_path>``, ...).

- ``neutralize_owner_text``: a line that starts (after blanks) with one of those
  headers gets its ``[`` turned into ``&#91;``; every frame tag gets its ``<`` turned
  into ``&lt;``. Line breaks are kept.
- ``neutralize_frame_tags``: only the frame-tag half, for a caller's own tag set.
- Frame tags match in any case, with blanks inside (``</VOICE_NOTE>``, ``< /voice_note >``)
  and with attributes (``<document_path x>``).
- Honest text without such a line or tag is returned unchanged; a second pass is a no-op.
- Lossy only for text that really contains one of these shapes; only the prompt changes,
  never the transcript log or any reply.

Python 3.9, stdlib only.
"""

import re
from typing import Iterable

# Every XML frame a media handler builds around untrusted text.
FRAME_TAG_NAMES = (
    "voice_note",
    "document_path",
    "document_filename",
    "archive_contents",
    "archive_filename",
    "video_path",
    "video_filename",
)

# Characters a reader may take as a line break, and blanks (incl. zero-width) before a header.
LINE_BREAK_CHARS = "\n\r\x0b\x0c\x1c\x1d\x1e\x85\u2028\u2029"
LEADING_BLANK_CLASS = r"[ \t\u00a0\u200b-\u200f\u2060\ufeff]*"
HEADER_START_PATTERN = re.compile(
    r"(?:^|(?<=[%s]))(%s)\[(?=\s*(?:via\b|message\s+\d+\s*\]|images?\s+saved\s+at\b|document:|video:"
    r"|archive:|voice\s+note\b))" % (LINE_BREAK_CHARS, LEADING_BLANK_CLASS),
    re.IGNORECASE,
)
ESCAPED_OPEN_BRACKET = "&#91;"
ESCAPED_LESS_THAN = "&lt;"


def frame_tag_pattern(tag_names: Iterable[str]) -> "re.Pattern[str]":
    """Regex matching the ``<`` of any open/close tag named in ``tag_names`` (any case, blanks, attributes)."""
    alternatives = "|".join(re.escape(name) for name in tag_names)
    return re.compile(r"<(?=\s*/?\s*(?:%s)(?![\w-])[^<>]*>)" % alternatives, re.IGNORECASE)


ALL_FRAME_TAGS_PATTERN = frame_tag_pattern(FRAME_TAG_NAMES)


def neutralize_frame_tags(text: str, tag_pattern: "re.Pattern[str]" = ALL_FRAME_TAGS_PATTERN) -> str:
    """``text`` with the ``<`` of every frame tag matched by ``tag_pattern`` escaped."""
    return tag_pattern.sub(ESCAPED_LESS_THAN, text)


def neutralize_owner_text(text: str) -> str:
    """``text`` with forged header lines and every frame tag neutralized (see the module docstring)."""
    if not text:
        return text
    without_headers = HEADER_START_PATTERN.sub(lambda match: match.group(1) + ESCAPED_OPEN_BRACKET, text)
    return neutralize_frame_tags(without_headers)
