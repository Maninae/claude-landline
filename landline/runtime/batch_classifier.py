"""Batch classification: split one batch of ``InboundItem``s into routing buckets.

- ``classify_items(daemon, items)`` walks the batch once, in order, and runs
  the trivial side effects inline: the unsupported notice (then commit), the
  document allowlist gate, the text length cap, and the RECEIVED ack on every
  accepted content item (recorded on the daemon's per-batch ack tracker so the
  dispatcher can mark it DONE).
- Transport-local skips (edits, anonymous or non-owner senders) never reach
  here: the transport consumed them during ``drain()``.
- Every notice is sent BEFORE the item is committed; a failed send raises
  into item isolation (retry, then dead-letter).
- ``video_note`` arrives as VOICE (the voice pipeline transcribes it), and a
  video-mimed document arrives as VIDEO: the transport's parser decides kinds.
- The core never reads ``InboundItem.native``; everything here works from the
  item's typed fields and its ``MediaRef``.
"""

from dataclasses import dataclass, field
from typing import List, Optional

from landline.config import (
    DOCUMENT_ALLOWED_EXTENSIONS,
    DOCUMENT_ALLOWED_MIME_PREFIXES,
    DOCUMENT_MAX_SIZE_BYTES,
    MAX_MESSAGE_LENGTH,
)
from landline.media.filenames import safe_basename
from landline.runtime.logging import log
from landline.runtime.owner_mirror import mirror_file_item
from landline.transport.base import AckState, InboundItem, InboundKind, MediaRef

UNSUPPORTED_WITH_MEDIA_NOTICE = (
    "(I can only process text, photos, voice notes, videos, "
    "and documents (pdf/txt/md/csv/json/log/yaml) for now — "
    "other media received, skipping.)"
)
UNSUPPORTED_NOTICE = (
    "(I can only process text, photos, voice notes, videos, "
    "and documents (pdf/txt/md/csv/json/log/yaml) for now.)"
)


@dataclass
class ClassifiedItems:
    """One batch's items by routing bucket, each in arrival order."""

    commands: List[InboundItem] = field(default_factory=list)
    texts: List[InboundItem] = field(default_factory=list)
    photos: List[InboundItem] = field(default_factory=list)
    pauses: List[InboundItem] = field(default_factory=list)
    documents: List[InboundItem] = field(default_factory=list)
    voices: List[InboundItem] = field(default_factory=list)
    videos: List[InboundItem] = field(default_factory=list)
    unlock_attempts: List[InboundItem] = field(default_factory=list)


def is_acceptable_document(media: Optional[MediaRef]) -> bool:
    """True iff a document attachment passes the ingestion gates.

    Rejects on missing media or filename, unsafe basename, disallowed
    extension, over-cap size, or mismatched mime (when present). Extension is
    the primary gate; mime is belt-and-suspenders and an absent mime does not block.
    """
    if media is None:
        return False
    file_name = media.original_filename
    if not isinstance(file_name, str) or not file_name:
        return False
    if safe_basename(file_name, DOCUMENT_ALLOWED_EXTENSIONS) is None:
        return False
    file_size = media.size_bytes
    try:
        if file_size and int(file_size) > DOCUMENT_MAX_SIZE_BYTES:
            return False
    except (TypeError, ValueError):
        return False
    mime_type = media.mime_type
    if isinstance(mime_type, str) and mime_type:
        lowered_mime = mime_type.lower()
        if not any(lowered_mime.startswith(p) for p in DOCUMENT_ALLOWED_MIME_PREFIXES):
            return False
    return True


def send_unsupported_notice(daemon, item: InboundItem, has_media: bool) -> None:
    """Tell the sender we cannot process ``item``, then commit it.

    - A raised send propagates (logged by class) into item isolation, which
      retries the item and dead-letters it after repeated failures: it is
      never left neither committed nor released.
    """
    notice = UNSUPPORTED_WITH_MEDIA_NOTICE if has_media else UNSUPPORTED_NOTICE
    try:
        daemon._sink_for_item(item).send_text(notice)
    except Exception as notify_error:
        log(f"Failed to send the unsupported notice for item {item.item_id}: "
            f"{type(notify_error).__name__}")
        raise
    daemon._commit_item(item)


def ack_received(daemon, item: InboundItem) -> None:
    """Mark an accepted content item RECEIVED and record it for the DONE handoff.

    - Never called for /pause, slash commands, or unlock attempts (control,
      not content).
    """
    if item.ack_ref is None:
        return
    daemon._sink_for_item(item).ack([item.ack_ref], AckState.RECEIVED)
    tracker = getattr(daemon, "_batch_acked_items", None)
    if isinstance(tracker, list):
        tracker.append(item)


def classify_items(daemon, items: List[InboundItem]) -> ClassifiedItems:
    """Bucket ``items`` for the dispatch passes; trivial side effects run inline.

    - Stops at the first item after ``daemon.running`` goes False; the rest
      stay uncommitted.
    - /pause has its own kind, so it can never reach the command router.
    """
    buckets = ClassifiedItems()
    for item in items:
        if not daemon.running:
            break
        kind = item.kind

        if kind is InboundKind.PHOTO:
            ack_received(daemon, item)
            buckets.photos.append(item)
        elif kind is InboundKind.VOICE:
            ack_received(daemon, item)
            buckets.voices.append(item)
        elif kind is InboundKind.VIDEO:
            ack_received(daemon, item)
            buckets.videos.append(item)
        elif kind is InboundKind.DOCUMENT:
            media = item.media[0] if item.media else None
            if is_acceptable_document(media):
                ack_received(daemon, item)
                buckets.documents.append(item)
                continue
            # PRIVACY: never log the sender-controlled filename. Metadata only.
            log(
                "Rejecting document from chat %s: size=%r mime=%r" % (
                    item.conversation_id,
                    media.size_bytes if media else None,
                    media.mime_type if media else None,
                )
            )
            # A refused document is still the owner's message; the classifier runs before any
            # lock gate, so mirror it only while unlocked (the mirror re-checks too).
            daemon._lock_manager.check_expiry()
            if not daemon._lock_manager.is_locked:
                mirror_file_item(daemon, item, "document")
            send_unsupported_notice(daemon, item, has_media=True)
        elif kind is InboundKind.UNSUPPORTED:
            send_unsupported_notice(daemon, item, has_media=item.has_unsupported_media)
        elif kind is InboundKind.PAUSE:
            buckets.pauses.append(item)
        elif kind is InboundKind.COMMAND:
            buckets.commands.append(item)
        elif kind is InboundKind.UNLOCK_ATTEMPT:
            # Never logged and never written to the conversation log.
            buckets.unlock_attempts.append(item)
        else:
            text = item.text or ""
            if len(text) > MAX_MESSAGE_LENGTH:
                log(f"Message too long: {len(text)} chars (max {MAX_MESSAGE_LENGTH})")
                daemon._sink_for_item(item).send_text(
                    f"(Message too long — {len(text):,} chars, max {MAX_MESSAGE_LENGTH:,}. "
                    f"Please split into smaller messages.)",
                )
                daemon._commit_item(item)
            else:
                ack_received(daemon, item)
                buckets.texts.append(item)
    return buckets
