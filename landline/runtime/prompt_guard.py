"""Keep owner text from passing for prompt structure that Landline writes itself.

Owner text (a typed message, a caption, a voice transcript, a file name) lands in a
prompt next to lines Landline builds: the source tag line (``[via web]``, or
``[message N] [via web]`` in a coalesced turn), ``[queued message N]``, the
``[Reports delivered to ...]`` header, handler headers (``[Image saved at: ...]``,
``[document: ...]``, ...) and XML frames (``<voice_note>``, ``<injected-report>``, ...).

Two strengths, because honest text must never change in ways a person would notice:

- ``neutralize_plain_text`` (a typed Telegram or web message): only a line that would
  read as a header Landline writes at line start: the source tag line, ``[queued message N]``,
  ``[Reports delivered to``, ``[Image(s) saved at``. The FIRST line is left alone only when it
  is exactly a bare source tag (``[via web]``, ``[via telegram]``): it sits directly under the
  real tag, so it adds nothing, and a pasted daemon prompt stays byte-identical. Any other
  header there (``[Image saved at``, ``[message 3] [via ...]``, ``[Reports delivered to``) is
  neutralized like on every other line. Markdown links, code blocks and frame tags are never touched.
- ``neutralize_caption_text`` (captions, voice transcripts: text that sits right before or
  inside Landline's own frames): those headers on every line, plus handler headers
  (``[via ...``, ``[message N]``, ``[document:``, ``[video:``, ``[archive:``, ``[voice note``),
  plus every frame tag in ``CAPTION_FRAME_TAG_NAMES``, open or close.
- Header matching runs on a per-line skeleton: leading blanks of any kind are skipped
  (Unicode ``Zs``/``Cf``/``Mn``, U+2800, Hangul fillers), the bracket and keyword are
  NFKC-folded (fullwidth ``［`` counts) and casefolded, and ``Cf``/``Mn`` characters
  inside the bracket are dropped (``[\\u200bvia telegram]``, ``[mes\\u00adsage 2]``), and so is
  every other default-ignorable code point (``IGNORABLE_EXTRA_RANGES``). A run of digits counts
  as one character, so ``[message 000...0002]`` fits the fixed-size skeleton.
  Cyrillic and Greek letters that render like Latin ones count as those (``[vіa telegram]``
  with a Cyrillic ``і``); this only matters on a line that would spell a header keyword.
  Line breaks are LF, CR, VT, FF, FS/GS/RS, NEL, U+2028, U+2029.
- Frame tags are matched on a whole-text skeleton with every ignorable character dropped
  (``Cf``/``Mn``/``Me``, non-blank ``Cc``, the ranges above), then mapped back by index: any
  number of zero-width, variation-selector, bidi or tag characters inside a tag name are seen
  through. Visible blanks stay bounded (2 between letters, 16 around ``/``).
- A matched header gets a backslash inserted before its bracket (``\\[via telegram]``):
  one visible character, no zero-width tricks. A frame tag's ``<`` becomes ``&lt;``.
- Both passes are linear in the text length; a second pass is a no-op.
- Not covered: look-alikes outside ``LOOKALIKE_TO_LATIN``, and fullwidth letters inside a frame-tag name.
- Only the prompt changes, never the transcript log or any reply.

Python 3.9, stdlib only.
"""

import bisect
import re
import unicodedata
from typing import Iterable, List, Optional, Tuple

from landline.runtime.source_tag import SOURCE_LABEL_BY_TRANSPORT_NAME, source_tag_for_transport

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
# Default_Ignorable_Code_Point entries outside Cf/Mn/Me: Hangul fillers and unassigned reserves.
IGNORABLE_EXTRA_RANGES = (
    (0x115F, 0x1160), (0x2065, 0x2065), (0x3164, 0x3164), (0xFFA0, 0xFFA0),
    (0xFFF0, 0xFFF8), (0xE0000, 0xE0FFF),
)
# The skeleton only needs the bracket plus a keyword's worth of characters (a digit run counts once).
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
LESS_THAN_CHARS = "<\uff1c\ufe64"
# Plain printable ASCII is never ignorable: only other characters need a category lookup.
NOT_PRINTABLE_ASCII_PATTERN = re.compile(r"[^\x20-\x7e]")
# The only first lines plain mode leaves alone: exactly the tag Landline writes above them.
BARE_SOURCE_TAGS = frozenset(source_tag_for_transport(name) for name in SOURCE_LABEL_BY_TRANSPORT_NAME)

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


def is_ignorable_char(char: str) -> bool:
    """True for a character that renders as nothing (format, mark, control, default-ignorable); never a blank."""
    if char.isspace():
        return False
    if unicodedata.category(char) in DROPPED_CATEGORIES:
        return True
    code_point = ord(char)
    return any(low <= code_point <= high for low, high in IGNORABLE_EXTRA_RANGES)


def is_blank_char(char: str) -> bool:
    """True for a character that renders as nothing or as a space."""
    return (char.isspace() or char in EXTRA_BLANK_CHARS or unicodedata.category(char) in BLANK_CATEGORIES
            or is_ignorable_char(char))


def line_skeleton(line: str) -> Optional[Tuple[int, str]]:
    """``(bracket_offset, skeleton)`` when ``line`` starts (after blanks) with a ``[``-like char, else None.

    The skeleton is the bracket and what follows, NFKC-folded and casefolded, with
    ignorable characters dropped, blank runs collapsed to one space and digit runs
    collapsed to one digit (``\\d+`` matches either way). Linear in the line length.
    """
    offset = 0
    while offset < len(line) and is_blank_char(line[offset]):
        offset += 1
    if offset >= len(line) or unicodedata.normalize("NFKC", line[offset]) != "[":
        return None
    parts: List[str] = ["["]
    length = 1
    last_was_space = False
    last_was_digit = False
    for char in line[offset + 1:]:
        if length >= SKELETON_MAX_CHARS:
            break
        category = unicodedata.category(char)
        if char.isspace() or category == "Zs" or char in EXTRA_BLANK_CHARS:
            if not last_was_space:
                parts.append(" ")
                length += 1
            last_was_space = True
            last_was_digit = False
            continue
        if is_ignorable_char(char):
            continue
        folded = unicodedata.normalize("NFKC", char).casefold().translate(LOOKALIKE_TO_LATIN)
        is_digit_run = folded.isdecimal()
        if is_digit_run and last_was_digit:
            continue
        parts.append(folded)
        length += len(folded)
        last_was_space = False
        last_was_digit = is_digit_run
    return offset, "".join(parts)


def neutralize_header_lines(text: str, header_pattern: "re.Pattern[str]",
                            exempt_first_lines: Iterable[str] = ()) -> str:
    """``text`` with a backslash before the bracket of every line matching ``header_pattern``.

    A first line exactly equal to one of ``exempt_first_lines`` is left alone.
    """
    pieces = LINE_SPLIT_PATTERN.split(text)   # [line, break, line, break, ...]
    changed = False
    exempt = frozenset(exempt_first_lines)
    for index in range(0, len(pieces), 2):
        if index == 0 and pieces[0] in exempt:
            continue
        found = line_skeleton(pieces[index])
        if found is None or not header_pattern.match(found[1]):
            continue
        offset = found[0]
        pieces[index] = pieces[index][:offset] + HEADER_ESCAPE_PREFIX + pieces[index][offset:]
        changed = True
    return "".join(pieces) if changed else text


def frame_tag_pattern(tag_names: Iterable[str]) -> "re.Pattern[str]":
    """Regex (run on ``frame_skeleton`` output) matching the ``<`` of any open/close tag in ``tag_names``.

    Any case, blanks around ``/`` and between letters, a fullwidth ``＜``, and no closing
    ``>`` required. Every repetition is bounded: linear time.
    """
    names = [r"\s{0,2}".join(re.escape(char) for char in name) for name in tag_names]
    return re.compile(
        r"[%s](?=\s{0,16}(?:/\s{0,16})?(?:%s)(?![\w-]))" % (LESS_THAN_CHARS, "|".join(names)),
        re.IGNORECASE,
    )


def frame_skeleton(text: str) -> Tuple[str, List[int], List[int]]:
    """``text`` with every ignorable character dropped, plus the map back to ``text``.

    Returns ``(skeleton, skeleton_run_starts, original_run_starts)``: kept run ``r`` starts
    at ``skeleton_run_starts[r]`` in the skeleton and ``original_run_starts[r]`` in ``text``.
    """
    pieces: List[str] = []
    skeleton_starts: List[int] = []
    original_starts: List[int] = []
    kept_from = 0
    skeleton_length = 0
    for found in NOT_PRINTABLE_ASCII_PATTERN.finditer(text):
        if not is_ignorable_char(found.group()):
            continue
        position = found.start()
        if position > kept_from:
            skeleton_starts.append(skeleton_length)
            original_starts.append(kept_from)
            pieces.append(text[kept_from:position])
            skeleton_length += position - kept_from
        kept_from = position + 1
    if kept_from < len(text):
        skeleton_starts.append(skeleton_length)
        original_starts.append(kept_from)
        pieces.append(text[kept_from:])
    return "".join(pieces), skeleton_starts, original_starts


ALL_FRAME_TAGS_PATTERN = frame_tag_pattern(FRAME_TAG_NAMES)
CAPTION_FRAME_TAGS_PATTERN = frame_tag_pattern(CAPTION_FRAME_TAG_NAMES)


def neutralize_frame_tags(text: str, tag_pattern: "re.Pattern[str]" = CAPTION_FRAME_TAGS_PATTERN) -> str:
    """``text`` with the ``<`` of every frame tag matched by ``tag_pattern`` (on the skeleton) escaped."""
    if not any(char in text for char in LESS_THAN_CHARS):
        return text
    skeleton, skeleton_starts, original_starts = frame_skeleton(text)
    positions = []
    for found in tag_pattern.finditer(skeleton):
        run = bisect.bisect_right(skeleton_starts, found.start()) - 1
        positions.append(original_starts[run] + found.start() - skeleton_starts[run])
    if not positions:
        return text
    pieces: List[str] = []
    kept_from = 0
    for position in positions:
        pieces.append(text[kept_from:position])
        pieces.append(ESCAPED_LESS_THAN)
        kept_from = position + 1
    pieces.append(text[kept_from:])
    return "".join(pieces)


def neutralize_plain_text(text: str) -> str:
    """A typed message: forged Landline header lines only (see the module docstring)."""
    if not text:
        return text
    return neutralize_header_lines(text, PLAIN_HEADER_PATTERN, exempt_first_lines=BARE_SOURCE_TAGS)


def neutralize_caption_text(text: str) -> str:
    """A caption or transcript: header lines (first line included) and every caption frame tag."""
    if not text:
        return text
    without_headers = neutralize_header_lines(text, CAPTION_HEADER_PATTERN)
    return neutralize_frame_tags(without_headers, CAPTION_FRAME_TAGS_PATTERN)
