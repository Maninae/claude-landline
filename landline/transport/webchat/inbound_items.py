"""Spool message -> ``InboundItem`` mapping for the web chat (pure, no I/O).

- ``text``: the /pause rule (same as Telegram) -> PAUSE, ``/...`` -> COMMAND,
  blank -> UNSUPPORTED, else TEXT. ``unlock`` -> UNLOCK_ATTEMPT (passphrase,
  never logged). ``pause`` -> PAUSE with text ``/pause``.
"""

from landline.transport.base import InboundItem, InboundKind
from landline.transport.webchat import spool
from landline.transport.webchat.capabilities import (
    OWNER_CONVERSATION_ID,
    SENDER_IDENTITY,
    TRANSPORT_NAME,
)


def item_from_message(message: spool.SpoolMessage) -> InboundItem:
    """Map one validated spool message to the core's ``InboundItem``."""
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
