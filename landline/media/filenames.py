"""Sanitizer for sender-supplied (UNTRUSTED) attachment filenames.

Shared by every media handler and the core document gate, whatever the
transport. Pure and stdlib-only (Python 3.9).
"""

import os
import unicodedata
from typing import FrozenSet, Optional


MAX_BASENAME_LEN = 255


def safe_basename(raw: str, allowed_exts: FrozenSet[str]) -> Optional[str]:
    """Sanitize an attacker-supplied filename → ``<safe_stem><ext>`` or None.

    Args:
        raw: attacker-supplied filename.
        allowed_exts: lowercased extensions to accept (with dot).

    Returns:
        Sanitized basename, or None on any rule failure.

    - Reject empty, ``.``, ``..``, NUL, or ``/`` in the name.
    - Reject names longer than 255 chars.
    - Require ``ext.lower() in allowed_exts``.
    - Strip anything Python considers non-printable OR in Unicode category
      ``C*`` (controls, format, surrogates, private-use, unassigned) —
      catches BOM, ZWSP, RTL-override U+202E, U+2028/2029, DEL, C1 controls
      that an ``ord >= 0x20`` gate would let through.
    - Empty stem after strip → substitute ``'file'``.
    """
    if raw is None:
        return None
    base = os.path.basename(raw)
    if base in ("", ".", ".."):
        return None
    if "\x00" in base or "/" in base:
        return None
    if len(base) > MAX_BASENAME_LEN:
        return None
    stem, ext = os.path.splitext(base)
    ext_lower = ext.lower()
    if ext_lower not in allowed_exts:
        return None

    def is_stem_char_safe(ch: str) -> bool:
        # ``isprintable`` catches controls/DEL/separators; the C-category
        # guard closes the gap for format-class chars (BOM, ZWSP, U+202E)
        # that some Python builds treat as printable.
        if not ch.isprintable():
            return False
        cat0 = unicodedata.category(ch)[:1]
        return cat0 != "C"

    safe_stem = "".join(ch for ch in stem if is_stem_char_safe(ch))
    if not safe_stem:
        safe_stem = "file"
    return safe_stem + ext_lower
