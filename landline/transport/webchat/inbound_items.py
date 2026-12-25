"""Spool message -> ``InboundItem`` mapping for the web chat (pure apart from an injected name lookup).

- ``text``: the /pause rule (same as Telegram) -> PAUSE, ``/...`` -> COMMAND,
  blank -> UNSUPPORTED, else TEXT. ``unlock`` -> UNLOCK_ATTEMPT (passphrase,
  never logged). ``pause`` -> PAUSE with text ``/pause``.
- ``media`` -> one item per attachment, ``item_id`` = ``<stem>#<index>``,
  ``ack_ref`` = client_msg_id on every item:
  photos -> PHOTO items sharing ``media_group_id`` = client_msg_id, the
  caption on the FIRST item only; one voice -> VOICE; one video -> VIDEO;
  one document -> DOCUMENT. An empty caption is None.
- ``MediaRef``: ``ref`` = media_id, ``source_field`` per kind (voice is
  ``"audio"``), the spool's size and mime, ``duration_seconds`` floored (at
  least 1 when the duration is positive). ``original_filename`` is
  synthesized (``photo.jpg``, ``voice.m4a``, ``video.mp4`` / ``video.mov``);
  a document's comes from its sidecar via ``document_name_lookup``, falling
  back to ``document<ext>``.
"""

import math
from typing import Callable, List, Optional, Tuple

from landline.transport.base import InboundItem, InboundKind, MediaRef
from landline.transport.webchat import media_layout, spool
from landline.transport.webchat.capabilities import (
    OWNER_CONVERSATION_ID,
    SENDER_IDENTITY,
    TRANSPORT_NAME,
)
from landline.transport.webchat.spool_media import SpoolAttachment

MEDIA_ITEM_ID_SEPARATOR = "#"

DocumentNameLookup = Callable[[str, str], Optional[str]]   # (media_id, ext) -> sanitized name

INBOUND_KIND_BY_MEDIA_KIND = {
    media_layout.KIND_PHOTO: InboundKind.PHOTO,
    media_layout.KIND_VOICE: InboundKind.VOICE,
    media_layout.KIND_VIDEO: InboundKind.VIDEO,
    media_layout.KIND_DOCUMENT: InboundKind.DOCUMENT,
}


def item_from_message(message: spool.SpoolMessage) -> InboundItem:
    """Map one validated non-media spool message to the core's ``InboundItem``."""
    text = message.text
    if message.kind == spool.KIND_UNLOCK:
        kind = InboundKind.UNLOCK_ATTEMPT
    elif message.kind == spool.KIND_PAUSE:
        kind, text = InboundKind.PAUSE, spool.PAUSE_COMMAND
    else:
        stripped = (text or "").strip()
        if not stripped:
            kind, text = InboundKind.UNSUPPORTED, None
        elif spool.is_pause_text(stripped.lower()):
            kind = InboundKind.PAUSE
        elif stripped.startswith("/"):
            kind = InboundKind.COMMAND
        else:
            kind = InboundKind.TEXT
    return InboundItem(
        transport_name=TRANSPORT_NAME,
        item_id=message.stem,
        conversation_id=OWNER_CONVERSATION_ID,
        sender_identity=SENDER_IDENTITY,
        kind=kind,
        received_at_epoch=message.received_at,
        text=text,
        ack_ref=message.client_msg_id,
    )


def media_item_id(stem: str, index: int) -> str:
    return "%s%s%d" % (stem, MEDIA_ITEM_ID_SEPARATOR, index)


def split_media_item_id(item_id: str) -> Optional[Tuple[str, int]]:
    """``(stem, index)`` for a media item id, None for a plain (one-item) id."""
    stem, separator, index_text = item_id.rpartition(MEDIA_ITEM_ID_SEPARATOR)
    if not separator or not index_text.isdigit() or not index_text.isascii():
        return None
    return stem, int(index_text)


def items_from_message(
    message: spool.SpoolMessage, document_name_lookup: Optional[DocumentNameLookup] = None,
) -> List[InboundItem]:
    """Every ``InboundItem`` one spool file makes (one, unless it is a ``media`` file)."""
    if message.kind != spool.KIND_MEDIA:
        return [item_from_message(message)]
    caption = message.text or None
    first_kind = message.attachments[0].kind
    group_id = message.client_msg_id if first_kind == media_layout.KIND_PHOTO else None
    items = []
    for index, attachment in enumerate(message.attachments):
        items.append(InboundItem(
            transport_name=TRANSPORT_NAME,
            item_id=media_item_id(message.stem, index),
            conversation_id=OWNER_CONVERSATION_ID,
            sender_identity=SENDER_IDENTITY,
            kind=INBOUND_KIND_BY_MEDIA_KIND[attachment.kind],
            received_at_epoch=message.received_at,
            text=caption if index == 0 else None,
            media=(media_ref_for(attachment, document_name_lookup),),
            media_group_id=group_id,
            ack_ref=message.client_msg_id,
        ))
    return items


def whole_seconds(duration_s: Optional[float]) -> Optional[int]:
    """Floor to whole seconds, at least 1 for a positive duration; None stays None."""
    if duration_s is None:
        return None
    if duration_s <= 0:
        return 0
    return max(1, int(math.floor(duration_s)))


def media_ref_for(attachment: SpoolAttachment, document_name_lookup: Optional[DocumentNameLookup]) -> MediaRef:
    kind = attachment.kind
    if kind == media_layout.KIND_DOCUMENT:
        name = document_name_lookup(attachment.media_id, attachment.ext) if document_name_lookup else None
        filename = name or ("document" + attachment.ext)
    elif kind == media_layout.KIND_VOICE:
        filename = "voice" + attachment.ext
    elif kind == media_layout.KIND_VIDEO:
        filename = "video" + attachment.ext
    else:
        filename = "photo" + attachment.ext
    has_duration = kind in (media_layout.KIND_VOICE, media_layout.KIND_VIDEO)
    return MediaRef(
        ref=attachment.media_id,
        source_field=media_layout.SOURCE_FIELD_BY_KIND[kind],
        size_bytes=attachment.size,
        mime_type=attachment.mime,
        duration_seconds=whole_seconds(attachment.duration_s) if has_duration else None,
        original_filename=filename,
    )
