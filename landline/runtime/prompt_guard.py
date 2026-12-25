"""Keep owner text from passing for prompt structure that Landline writes itself.

Owner text (a typed message, a caption, a voice transcript, a file name) lands in a
prompt next to lines Landline builds: the source tag line (``[via web]``, or
``[message N] [via web]`` in a coalesced turn), ``[queued message N]``, the
``[Reports delivered to ...]`` header, handler headers (``[Image saved at: ...]``,
``[document: ...]``, ...) and XML frames (``<voice_note>``, ``<injected-report>``, ...).

Two strengths, because honest text must never change in ways a person would notice:

- ``neutralize_plain_text`` (a typed Telegram or web message): only a line that would
  read as a header Landline writes at line start: the source tag line, ``[queued message N]``,
  ``[Reports delivered to``, ``[Image(s) saved at``. The text's FIRST line is left alone: it
  sits directly under Landline's real header line, so it cannot pass for a new message.
  Markdown links, code blocks and frame tags are never touched.
- ``neutralize_caption_text`` (captions, voice transcripts: text that sits right before or
  inside Landline's own frames): those headers on every line, plus handler headers
  (``[via ...``, ``[message N]``, ``[document:``, ``[video:``, ``[archive:``, ``[voice note``),
  plus every frame tag in ``CAPTION_FRAME_TAG_NAMES``, open or close.
- Header matching runs on a per-line skeleton: leading blanks of any kind are skipped
  (Unicode ``Zs``/``Cf``/``Mn``, U+2800, Hangul fillers), the bracket and keyword are
  NFKC-folded (fullwidth ``［`` counts) and casefolded, and ``Cf``/``Mn`` characters
  inside the bracket are dropped (``[\\u200bvia telegram]``, ``[mes\\u00adsage 2]``).
  Cyrillic and Greek letters that render like Latin ones count as those (``[vіa telegram]``
  with a Cyrillic ``і``); this only matters on a line that would spell a header keyword.
  Line breaks are LF, CR, VT, FF, FS/GS/RS, NEL, U+2028, U+2029.
- A matched header gets a backslash inserted before its bracket (``\\[via telegram]``):
  one visible character, no zero-width tricks. A frame tag's ``<`` becomes ``&lt;``.
- Both passes are linear in the text length; a second pass is a no-op.
- Not covered: look-alikes outside ``LOOKALIKE_TO_LATIN``, and fullwidth letters inside a frame-tag name.
- Only the prompt changes, never the transcript log or any reply.

Python 3.9, stdlib only.
"""

import re
import unicodedata
from typing import Iterable, List, Optional, Tuple

from landline.runtime.source_tag import SOURCE_LABEL_BY_TRANSPORT_NAME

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
# Frames a caption must not open or close: the handlers' own, plus the inject and restart frames.
CAPTION_FRAME_TAG_NAMES = FRAME_TAG_NAMES + ("injected-report", "system")

LINE_SPLIT_PATTERN = re.compile("([\n\r\x0b\x0c\x1c\x1d\x1e\x85\u2028\u2029])")
# Blank-looking characters outside Zs/Cf/Mn: braille blank, Hangul fillers.
EXTRA_BLANK_CHARS = frozenset("\u2800\u115f\u1160\u3164\uffa0")
DROPPED_CATEGORIES = frozenset({"Cf", "Mn", "Me", "Cc"})
BLANK_CATEGORIES = DROPPED_CATEGORIES | {"Zs"}
# The skeleton only needs the bracket plus a keyword's worth of characters.
SKELETON_MAX_CHARS = 48
HEADER_ESCAPE_PREFIX = "\\"
# Lowercase Cyrillic / Greek letters that render like the Latin letter after them (applied after casefold).
LOOKALIKE_TO_LATIN = str.maketrans({
    "\u0430": "a", "\u0435": "e", "\u0456": "i", "\u0458": "j", "\u043e": "o", "\u0440": "p",
    "\u0441": "c", "\u0443": "y", "\u0445": "x", "\u0455": "s", "\u0501": "d", "\u051b": "q",
    "\u051d": "w", "\u04bb": "h", "\u04cf": "l", "\u03bf": "o", "\u03b1": "a", "\u03bd": "v",
    "\u03b9": "i", "\u03ba": "k", "\u03c1": "p", "\u0261": "g",
})
ESCAPED_LESS_THAN = "&lt;"

_SOURCE_LABELS = sorted(set(SOURCE_LABEL_BY_TRANSPORT_NAME.values()) | set(SOURCE_LABEL_BY_TRANSPORT_NAME))
_SOURCE_TAG = r"\[ ?via (?:%s) ?\]" % "|".join(re.escape(label) for label in _SOURCE_LABELS)
PLAIN_HEADER_PATTERN = re.compile(
    r"(?:\[ ?message \d+ ?\] ?)?%s|\[ ?queued message \d+ ?\]|\[ ?reports delivered to\b|\[ ?images? saved at\b"
    % _SOURCE_TAG
)
CAPTION_HEADER_PATTERN = re.compile(
    r"%s|\[ ?via\b|\[ ?message \d+ ?\]|\[ ?document:|\[ ?video:|\[ ?archive:|\[ ?voice note\b"
    % PLAIN_HEADER_PATTERN.pattern
)

# Blanks and zero-width characters allowed inside a frame tag, bounded so the scan stays linear.
_TAG_GAP = r"[\s\u00ad\u180e\u200b-\u200f\u202a-\u202e\u2060-\u2064\ufeff]"


def is_blank_char(char: str) -> bool:
    """True for a character that renders as nothing or as a space."""
    return char.isspace() or char in EXTRA_BLANK_CHARS or unicodedata.category(char) in BLANK_CATEGORIES


def line_skeleton(line: str) -> Optional[Tuple[int, str]]:
    """``(bracket_offset, skeleton)`` when ``line`` starts (after blanks) with a ``[``-like char, else None.

    The skeleton is the bracket and what follows, NFKC-folded and casefolded, with
    ``Cf``/``Mn`` characters dropped and blank runs collapsed to one space.
    """
    offset = 0
    while offset < len(line) and is_blank_char(line[offset]):
        offset += 1
    if offset >= len(line) or unicodedata.normalize("NFKC", line[offset]) != "[":
        return None
    parts: List[str] = ["["]
    length = 1
    last_was_space = False
    for char in line[offset + 1:]:
        if length >= SKELETON_MAX_CHARS:
            break
        category = unicodedata.category(char)
        if char.isspace() or category == "Zs" or char in EXTRA_BLANK_CHARS:
            if not last_was_space:
                parts.append(" ")
                length += 1
            last_was_space = True
            continue
        if category in DROPPED_CATEGORIES:
            continue
        folded = unicodedata.normalize("NFKC", char).casefold().translate(LOOKALIKE_TO_LATIN)
        parts.append(folded)
        length += len(folded)
        last_was_space = False
    return offset, "".join(parts)


def neutralize_header_lines(text: str, header_pattern: "re.Pattern[str]", skip_first_line: bool) -> str:
    """``text`` with a backslash before the bracket of every line matching ``header_pattern``."""
    pieces = LINE_SPLIT_PATTERN.split(text)   # [line, break, line, break, ...]
    changed = False
    for index in range(0, len(pieces), 2):
        if index == 0 and skip_first_line:
            continue
        found = line_skeleton(pieces[index])
        if found is None or not header_pattern.match(found[1]):
            continue
        offset = found[0]
        pieces[index] = pieces[index][:offset] + HEADER_ESCAPE_PREFIX + pieces[index][offset:]
        changed = True
    return "".join(pieces) if changed else text


def frame_tag_pattern(tag_names: Iterable[str]) -> "re.Pattern[str]":
    """Regex matching the opening ``<`` of any open/close tag named in ``tag_names``.

    Any case, blanks and zero-width characters around ``/`` and between letters, a fullwidth
    ``＜``, and no closing ``>`` required. Every repetition is bounded: linear time.
    """
    names = []
    for name in tag_names:
        names.append((_TAG_GAP + "{0,2}").join(re.escape(char) for char in name))
    return re.compile(
        r"[<\uff1c\ufe64](?=%s{0,16}(?:/%s{0,16})?(?:%s)(?![\w-]))" % (_TAG_GAP, _TAG_GAP, "|".join(names)),
        re.IGNORECASE,
    )


ALL_FRAME_TAGS_PATTERN = frame_tag_pattern(FRAME_TAG_NAMES)
CAPTION_FRAME_TAGS_PATTERN = frame_tag_pattern(CAPTION_FRAME_TAG_NAMES)


def neutralize_frame_tags(text: str, tag_pattern: "re.Pattern[str]" = CAPTION_FRAME_TAGS_PATTERN) -> str:
    """``text`` with the ``<`` of every frame tag matched by ``tag_pattern`` escaped."""
    return tag_pattern.sub(ESCAPED_LESS_THAN, text)


def neutralize_plain_text(text: str) -> str:
    """A typed message: forged Landline header lines only (see the module docstring)."""
    if not text:
        return text
    return neutralize_header_lines(text, PLAIN_HEADER_PATTERN, skip_first_line=True)


def neutralize_caption_text(text: str) -> str:
    """A caption or transcript: header lines (first line included) and every caption frame tag."""
    if not text:
        return text
    without_headers = neutralize_header_lines(text, CAPTION_HEADER_PATTERN, skip_first_line=False)
    return neutralize_frame_tags(without_headers, CAPTION_FRAME_TAGS_PATTERN)
