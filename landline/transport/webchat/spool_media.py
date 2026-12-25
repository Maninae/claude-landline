"""Validation of a ``media`` spool file's ``attachments`` list (pure, no I/O).

A ``media`` spool file is one owner message with 1..10 uploaded attachments:
``{"v":1, "kind":"media", "client_msg_id", "text": caption (may be ""),
"received_at", "user_msg_seq", "attachments": [{"media_id", "kind", "mime",
"ext", "size", "duration_s"}]}``.

Rejected (``SpoolRejected`` with a fixed label, never content):
- not a list, empty, or more than ``MAX_ATTACHMENTS_PER_MESSAGE`` entries;
- an entry that is not an object, a bad or repeated ``media_id``;
- an unknown kind, mixed kinds, or more than one non-photo attachment;
- a ``(mime, ext)`` pair that is not the fixed pair for its kind;
- a size that is not a non-negative int or is over the kind's cap;
- a ``duration_s`` that is not null or a finite number >= 0; a voice note
  without one, at 0, or with ``int(duration_s)`` over the core's
  ``VOICE_MAX_DURATION_SECONDS`` (the same rule the core voice handler applies).

Python 3.9, stdlib only.
"""

import math
from dataclasses import dataclass
from typing import List, Optional, Tuple

from landline.config import VOICE_MAX_DURATION_SECONDS
from landline.transport.webchat import media_layout
from landline.transport.webchat.spool_errors import SpoolRejected


@dataclass(frozen=True)
class SpoolAttachment:
    """One validated attachment of a ``media`` spool file (all fields checked)."""

    media_id: str
    kind: str
    mime: str
    ext: str
    size: int
    duration_s: Optional[float]


def validate_attachments(raw_attachments: object) -> Tuple[SpoolAttachment, ...]:
    """Check the ``attachments`` value of a ``media`` spool file; see the module docstring."""
    if not isinstance(raw_attachments, list) or not raw_attachments:
        raise SpoolRejected("bad_attachments")
    if len(raw_attachments) > media_layout.MAX_ATTACHMENTS_PER_MESSAGE:
        raise SpoolRejected("too_many_attachments")
    attachments: List[SpoolAttachment] = [validate_attachment(raw) for raw in raw_attachments]
    kinds = {attachment.kind for attachment in attachments}
    if len(kinds) != 1:
        raise SpoolRejected("mixed_attachment_kinds")
    if len(attachments) > 1 and attachments[0].kind != media_layout.KIND_PHOTO:
        raise SpoolRejected("too_many_attachments")
    if len({attachment.media_id for attachment in attachments}) != len(attachments):
        raise SpoolRejected("duplicate_media_id")
    return tuple(attachments)


def validate_attachment(raw: object) -> SpoolAttachment:
    if not isinstance(raw, dict):
        raise SpoolRejected("bad_attachment")
    media_id = raw.get("media_id")
    if not media_layout.is_media_id(media_id):
        raise SpoolRejected("bad_media_id")
    kind = raw.get("kind")
    if kind not in media_layout.MEDIA_KINDS:
        raise SpoolRejected("bad_attachment_kind")
    mime, ext = raw.get("mime"), raw.get("ext")
    if not isinstance(mime, str) or not isinstance(ext, str) or (mime, ext) not in media_layout.ALLOWED_PAIRS[kind]:
        raise SpoolRejected("bad_attachment_type")
    size = raw.get("size")
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        raise SpoolRejected("bad_attachment_size")
    if size > media_layout.MEDIA_SIZE_CAPS[kind]:
        raise SpoolRejected("attachment_oversize")
    duration_s = validate_duration(raw.get("duration_s"))
    if kind == media_layout.KIND_VOICE and (
        duration_s is None or duration_s <= 0 or int(duration_s) > VOICE_MAX_DURATION_SECONDS
    ):
        raise SpoolRejected("bad_voice_duration")
    return SpoolAttachment(
        media_id=media_id, kind=kind, mime=mime, ext=ext, size=size, duration_s=duration_s,
    )


def validate_duration(value: object) -> Optional[float]:
    """None, or a finite non-negative float; anything else is a rejection."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SpoolRejected("bad_duration")
    try:
        duration = float(value)
    except OverflowError:
        raise SpoolRejected("bad_duration") from None
    if not math.isfinite(duration) or duration < 0:
        raise SpoolRejected("bad_duration")
    return duration
