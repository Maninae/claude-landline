"""Leaf: the web app's media store layout and the fixed per-kind rules Landline relies on.

The web app (engine ``lib/chat_media_store.py``) owns ``<chat_dir>/media/``;
Landline only READS it, so these constants mirror that contract:

- ``media/<media_id><ext>`` is the content, ``media/<media_id>.meta.json`` the
  sidecar (written last, so a sidecar means the content is complete). A JSON
  document's content is ``<media_id>.json``, so the two never collide, and
  ``.meta.json`` is not an allowed content extension (it can never be fetched).
- ``media_id`` is 24 lowercase hex characters.
- Each kind has fixed ``(mime, ext)`` pairs and a size cap (the stored file).

Python 3.9, stdlib only.
"""

import re
from typing import Dict, FrozenSet, Tuple

MEDIA_DIRNAME = "media"
SIDECAR_SUFFIX = ".meta.json"
MEDIA_ID_PATTERN = re.compile(r"[0-9a-f]{24}")

KIND_PHOTO = "photo"
KIND_VOICE = "voice"
KIND_VIDEO = "video"
KIND_DOCUMENT = "document"
MEDIA_KINDS = frozenset({KIND_PHOTO, KIND_VOICE, KIND_VIDEO, KIND_DOCUMENT})

MIB = 1024 * 1024
# Stored-file caps: the photo cap is the core photo handler's 20 MiB limit.
MEDIA_SIZE_CAPS: Dict[str, int] = {
    KIND_PHOTO: 20 * MIB,
    KIND_VOICE: 10 * MIB,
    KIND_VIDEO: 100 * MIB,
    KIND_DOCUMENT: 20 * MIB,
}

MAX_VOICE_DURATION_SECONDS = 185.0
MAX_ATTACHMENTS_PER_MESSAGE = 10

DOCUMENT_MIME_BY_EXT: Dict[str, str] = {
    ".pdf": "application/pdf",
    ".txt": "text/plain",
    ".md": "text/plain",
    ".csv": "text/plain",
    ".json": "application/json",
    ".log": "text/plain",
    ".tsv": "text/plain",
    ".yaml": "application/x-yaml",
    ".yml": "application/x-yaml",
}

# Every allowed (mime, ext) pair per kind, inbound uploads only.
ALLOWED_PAIRS: Dict[str, FrozenSet[Tuple[str, str]]] = {
    KIND_PHOTO: frozenset({("image/jpeg", ".jpg")}),
    KIND_VOICE: frozenset({("audio/mp4", ".m4a")}),
    KIND_VIDEO: frozenset({("video/mp4", ".mp4"), ("video/quicktime", ".mov")}),
    KIND_DOCUMENT: frozenset((mime, ext) for ext, mime in DOCUMENT_MIME_BY_EXT.items()),
}

# MediaRef.source_field per kind (voice uses "audio", like a Telegram audio file).
SOURCE_FIELD_BY_KIND: Dict[str, str] = {
    KIND_PHOTO: "photo",
    KIND_VOICE: "audio",
    KIND_VIDEO: "video",
    KIND_DOCUMENT: "document",
}
KIND_BY_SOURCE_FIELD: Dict[str, str] = {field: kind for kind, field in SOURCE_FIELD_BY_KIND.items()}

# A sanitized document name, as the web app stores it: the contract charset, <= 120 chars.
DOCUMENT_NAME_PATTERN = re.compile(r"[A-Za-z0-9 ._()-]{1,120}")


def is_media_id(value: object) -> bool:
    """True for a 24-lowercase-hex media id (fullmatch, str only)."""
    return isinstance(value, str) and MEDIA_ID_PATTERN.fullmatch(value) is not None
