"""Inbound mirror hooks: hand an owner message to a sink that mirrors it elsewhere.

A mirroring sink (``transport.mirroring.MirroredSink``, today only around
Telegram) has a ``mirror_owner_message`` hook; plain sinks do not, so every
helper here is a no-op for them. The core calls these right after the lock
gate passed (the mirror re-checks the lock itself), with the ORIGINAL owner
text, never the prompt Claude sees. Nothing here ever raises: a mirror
problem must not touch the item's own processing.

Call sites: ``orchestrator.batch`` (texts, commands, ``/pause``),
``runtime.batch_classifier`` (a refused document), and the media handlers
(``photo``, ``voice``, ``document``, ``video``). Never for an unlock attempt,
a passphrase, or an UNSUPPORTED item.

Python 3.9, stdlib only.
"""

import re
from typing import Optional, Sequence

from landline.config import CUSTOM_COMMANDS
from landline.runtime.commands import ROUTED_BUILTIN_COMMANDS
from landline.runtime.logging import log
from landline.transport.base import InboundItem, MirroredAttachment, MirroredOwnerMessage

# A command word containing one of these never has its argument mirrored, even if configured.
SECRET_COMMAND_WORD_FRAGMENTS = ("unlock", "pass")
# What such a command mirrors as (never any part of the typed word).
SECRET_COMMAND_PLACEHOLDER = "/command"
# "/" + name (+ "@bot"); anything after it that is not whitespace is never part of the word.
COMMAND_WORD_PATTERN = re.compile(r"/([A-Za-z0-9_]{0,64})(@[A-Za-z0-9_]{1,64})?")

# mirror_id prefix per source transport (the dedupe key the web chat stores).
MIRROR_ID_PREFIX_BY_TRANSPORT = {
    "telegram": "tg",
}


def mirror_id_for(item: InboundItem) -> str:
    """``"tg-" + item_id`` for a Telegram item (other transports: their own name)."""
    prefix = MIRROR_ID_PREFIX_BY_TRANSPORT.get(item.transport_name, item.transport_name)
    return "%s-%s" % (prefix, item.item_id)


def mirror_hook(daemon, item: InboundItem):
    """The item's sink's ``mirror_owner_message``, or None (never raises)."""
    try:
        return getattr(daemon._sink_for_item(item), "mirror_owner_message", None)
    except Exception as lookup_error:
        log("Owner mirror lookup failed (ignored): %s" % type(lookup_error).__name__)
        return None


def hand_to_mirror(daemon, item: InboundItem, build_message) -> None:
    """Build the message only when the item's sink mirrors, then hand it over (never raises)."""
    hook = mirror_hook(daemon, item)
    if hook is None:
        return
    try:
        hook(build_message())
    except Exception as mirror_error:
        log("Owner mirror failed (ignored): %s" % type(mirror_error).__name__)


def mirror_text_item(daemon, item: InboundItem) -> None:
    """A typed text, as typed (commands go through ``mirror_command_item``)."""
    hand_to_mirror(daemon, item, lambda: MirroredOwnerMessage(mirror_id=mirror_id_for(item), text=item.text))


def mirrored_command_text(text: Optional[str]) -> str:
    """The command line as mirrored: in full only for a known command whose word looks safe.

    - The word is only the leading ``/[A-Za-z0-9_]+`` (plus an ``@name``), so
      ``/unlock:pw``, ``/unlockpw`` or a zero-width joiner never carry text along.
    - A word containing ``unlock`` or ``pass`` ANYWHERE mirrors as the fixed
      ``SECRET_COMMAND_PLACEHOLDER`` (``/command``) and nothing else, so no
      text glued to or between the fragments can survive.
    - The argument is mirrored only for a router built-in (``/new`` ``/status``
      ``/context`` ``/doctor``) or a configured custom command, written
      without ``@name`` and followed by whitespace. Anything else (a typo, the
      retired ``/unlock <passphrase>`` habit, ``/pause``) is the word alone.
    """
    stripped = (text or "").strip()
    if not stripped:
        return ""
    match = COMMAND_WORD_PATTERN.match(stripped)
    if match is None:
        return "/"
    name, bot_suffix = match.group(1), match.group(2) or ""
    lowered = name.lower()
    if any(fragment in lowered for fragment in SECRET_COMMAND_WORD_FRAGMENTS):
        return SECRET_COMMAND_PLACEHOLDER
    word = "/" + name + bot_suffix
    rest = stripped[match.end():]
    known = ("/" + lowered) in ROUTED_BUILTIN_COMMANDS or ("/" + lowered) in CUSTOM_COMMANDS
    if known and not bot_suffix and rest[:1].isspace():
        return stripped
    return word


def mirror_command_item(daemon, item: InboundItem) -> None:
    """A slash command (``/pause`` included), its argument only when ``mirrored_command_text`` allows."""
    hand_to_mirror(daemon, item, lambda: MirroredOwnerMessage(
        mirror_id=mirror_id_for(item), text=mirrored_command_text(item.text), is_command=True))


def mirror_photo_group(daemon, items: Sequence[InboundItem], local_paths: Sequence[Optional[str]],
                       caption: Optional[str]) -> None:
    """One message per album: one photo per item (``local_paths`` aligned, None = not fetched)."""
    if not items:
        return

    def build() -> MirroredOwnerMessage:
        attachments = tuple(
            MirroredAttachment(kind="photo", local_path=local_path,
                               size_bytes=item.media[0].size_bytes if item.media else None)
            for item, local_path in zip(items, local_paths))
        return MirroredOwnerMessage(mirror_id=mirror_id_for(items[0]), text=caption, attachments=attachments)

    hand_to_mirror(daemon, items[0], build)


def mirror_voice_item(daemon, item: InboundItem, transcript: Optional[str]) -> None:
    """One voice message, its transcript inline (None = transcription failed)."""
    def build() -> MirroredOwnerMessage:
        media = item.media[0] if item.media else None
        attachment = MirroredAttachment(
            kind="voice",
            size_bytes=media.size_bytes if media else None,
            duration_seconds=media.duration_seconds if media else None)
        return MirroredOwnerMessage(
            mirror_id=mirror_id_for(item), text=item.text, attachments=(attachment,),
            transcript=transcript, transcript_failed=transcript is None)

    hand_to_mirror(daemon, item, build)


def mirror_file_item(daemon, item: InboundItem, kind: str) -> None:
    """One document or video message (``kind``), never copied: the web shows a chip."""
    def build() -> MirroredOwnerMessage:
        media = item.media[0] if item.media else None
        attachment = MirroredAttachment(
            kind=kind,
            size_bytes=media.size_bytes if media else None,
            duration_seconds=media.duration_seconds if media and kind == "video" else None,
            name=media.original_filename if media and kind == "document" else None)
        return MirroredOwnerMessage(mirror_id=mirror_id_for(item), text=item.text, attachments=(attachment,))

    hand_to_mirror(daemon, item, build)
