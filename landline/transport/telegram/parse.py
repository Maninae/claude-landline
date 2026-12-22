"""Pure Telegram update parsing: one raw update in, one ``ParseResult`` out.

No I/O, no logging, no guard calls. ``TelegramTransport`` runs the guard and
the side effects (log line, cursor commit, reject reply) for skips.

- Routing precedence is load-bearing: photo, then voice/audio/video_note
  (when in ``VOICE_ACCEPT_TYPES``), then video (bare ``video`` or a
  ``video/*`` document, so a video-mimed document never trips the document
  extension gate), then document, then text.
- ``video_note`` stays VOICE: the voice pipeline transcribes round videos.
- Document acceptance (extension, size, mime) and the text length cap are
  the core's job; the parser only labels kinds.
- ``MediaRef`` fields carry the sender-advertised values as received (not
  coerced), so the core's gates and their log lines see exactly what
  Telegram sent.
- The poller requests ``allowed_updates=["message"]``; anything else arrives
  without ``message`` and is a NO_MESSAGE skip.

Python 3.9, stdlib only.
"""

from dataclasses import dataclass
from enum import Enum
import re
from typing import Any, Dict, Optional, Tuple

from landline.config import VOICE_ACCEPT_TYPES
from landline.transport.base import InboundItem, InboundKind, MediaRef
from landline.transport.telegram.capabilities import TRANSPORT_NAME

VOICE_SOURCE_FIELDS = ("voice", "audio", "video_note")
# Keys whose presence on an otherwise-unsupported message selects the
# "other media received, skipping" notice wording.
UNSUPPORTED_MEDIA_KEYS = ("audio", "voice", "document", "sticker", "animation", "video_note")


class ParseSkip(str, Enum):
    """Why an update produced no item. Each is consumed inside the transport."""

    NO_MESSAGE = "no_message"            # no ``message`` or an edit: commit silently
    MISSING_CHAT_ID = "missing_chat_id"  # log, commit
    MISSING_FROM_ID = "missing_from_id"  # anonymous sender: log, commit


@dataclass(frozen=True)
class ParseResult:
    """Classification of one raw update.

    Attributes:
        update_id: Telegram update id (0 when absent), the commit key.
        item: the parsed item, or None when ``skip`` is set.
        skip: why no item was produced, or None.
        chat_id: ``str(chat.id)``, "" when missing.
        user_id: int ``from.id`` (the guard identity), None when missing/invalid.
        message_keys: the message's field names (for the missing-chat log line).
    """

    update_id: int
    item: Optional[InboundItem] = None
    skip: Optional[ParseSkip] = None
    chat_id: str = ""
    user_id: Optional[int] = None
    message_keys: Tuple[str, ...] = ()


def is_pause_text(text: str) -> bool:
    """True if already stripped+lowercased ``text`` is ``/pause`` or ``/pause <arg>``."""
    return text == "/pause" or text.startswith("/pause ")


def extract_user_id(message: Dict) -> Optional[int]:
    """Return ``from.id`` when it is a real (non-bool) int, else None.

    This is the identity the guard authorizes; the adapter separately
    requires ``chat.id`` to be the owner chat. Floats, bools and strings are
    refused (``int(123.9)`` would silently truncate to another id).
    """
    from_field = message.get("from")
    if not isinstance(from_field, dict):
        return None
    user_id = from_field.get("id")
    if isinstance(user_id, bool) or not isinstance(user_id, int):
        return None
    return user_id


def _media_ref(source_field: str, field: Dict) -> MediaRef:
    """Build a MediaRef from one Telegram file envelope, values as advertised."""
    return MediaRef(
        ref=field.get("file_id", ""),
        source_field=source_field,
        size_bytes=field.get("file_size"),
        mime_type=field.get("mime_type"),
        duration_seconds=field.get("duration"),
        original_filename=field.get("file_name"),
    )


def _classify_message(message: Dict) -> Tuple[InboundKind, Tuple[MediaRef, ...], Optional[str], bool]:
    """Return (kind, media, text, has_unsupported_media) for an accepted message."""
    caption = message.get("caption")

    if "photo" in message:
        photos = message.get("photo") or []
        largest = photos[-1] if isinstance(photos, list) and photos else None
        media = (_media_ref("photo", largest),) if isinstance(largest, dict) else ()
        return InboundKind.PHOTO, media, caption, False

    voice_key = next((k for k in VOICE_SOURCE_FIELDS if k in message), None)
    if voice_key is not None and voice_key in VOICE_ACCEPT_TYPES:
        field = message.get(voice_key)
        media = (_media_ref(voice_key, field),) if isinstance(field, dict) else ()
        return InboundKind.VOICE, media, caption, False

    video_field = message.get("video")
    if isinstance(video_field, dict):
        return InboundKind.VIDEO, (_media_ref("video", video_field),), caption, False
    document_field = message.get("document")
    if isinstance(document_field, dict):
        mime = document_field.get("mime_type")
        if isinstance(mime, str) and mime.lower().startswith("video/"):
            return InboundKind.VIDEO, (_media_ref("document", document_field),), caption, False

    if "document" in message:
        # A non-dict document carries no media; the core's gate rejects it.
        media = (_media_ref("document", document_field),) if isinstance(document_field, dict) else ()
        return InboundKind.DOCUMENT, media, caption, False

    text = message.get("text")
    if not text:
        has_media = any(key in message for key in UNSUPPORTED_MEDIA_KEYS)
        return InboundKind.UNSUPPORTED, (), None, has_media

    stripped = text.strip()
    if is_pause_text(stripped.lower()):
        return InboundKind.PAUSE, (), text, False
    if stripped.startswith("/"):
        return InboundKind.COMMAND, (), text, False
    return InboundKind.TEXT, (), text, False


def parse_update(update: Dict[str, Any]) -> ParseResult:
    """Classify one raw Telegram update.

    Args:
        update: the dict from ``getUpdates``.
    Returns:
        A ParseResult with either ``item`` or ``skip`` set.

    - Skip order matches the transport's handling: no message / edit, then
      missing chat.id, then missing from.id. The guard runs after, in the adapter.
    """
    update_id = update.get("update_id", 0)
    message = update.get("message")
    if not message or "edit_date" in message:
        return ParseResult(update_id=update_id, skip=ParseSkip.NO_MESSAGE)

    message_keys = tuple(message.keys())
    chat_id = str(message.get("chat", {}).get("id", ""))
    if not chat_id:
        return ParseResult(
            update_id=update_id, skip=ParseSkip.MISSING_CHAT_ID, message_keys=message_keys,
        )

    user_id = extract_user_id(message)
    if user_id is None:
        return ParseResult(
            update_id=update_id, skip=ParseSkip.MISSING_FROM_ID, chat_id=chat_id,
            message_keys=message_keys,
        )

    kind, media, text, has_unsupported_media = _classify_message(message)
    message_id = message.get("message_id")
    item = InboundItem(
        transport_name=TRANSPORT_NAME,
        item_id=str(update_id),
        conversation_id=chat_id,
        sender_identity=str(user_id),
        kind=kind,
        received_at_epoch=message.get("date") or None,
        text=text,
        media=media,
        media_group_id=message.get("media_group_id"),
        ack_ref=str(message_id) if isinstance(message_id, int) else None,
        has_unsupported_media=has_unsupported_media,
        native=message,
    )
    return ParseResult(
        update_id=update_id, item=item, chat_id=chat_id, user_id=user_id,
        message_keys=message_keys,
    )


def parse_chat_id(value: Any) -> Optional[int]:
    """A chat id as an int (Keychain value or parsed ``chat.id`` string), None if malformed."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"-?[0-9]+", value.strip()):
        return int(value.strip())
    return None
