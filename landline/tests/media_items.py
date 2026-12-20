"""Test helpers for the media handlers: InboundItem builders and a host-API stub.

- ``item_from_message`` runs the real Telegram parser, so items match exactly
  what ``landline.transport.telegram.parse`` produces in production.
- ``make_media_host`` is a MagicMock daemon exposing only the core host API
  the handlers consume; ``daemon.sink`` is the one sink every item maps to.
"""

from dataclasses import replace
from typing import Dict, List, Optional
from unittest.mock import MagicMock

from landline.transport.base import AckState, InboundItem
from landline.transport.telegram.parse import parse_update

DEFAULT_CHAT_ID = "12345"


def item_from_message(message: Dict, update_id: int, chat_id: str = DEFAULT_CHAT_ID) -> InboundItem:
    """Parse one fixture message into the InboundItem the transport would emit."""
    msg = dict(message)
    msg.setdefault("chat", {"id": int(chat_id)})
    msg.setdefault("from", {"id": int(chat_id)})
    result = parse_update({"update_id": update_id, "message": msg})
    assert result.item is not None, "fixture message did not parse: %r" % (result.skip,)
    if result.item.conversation_id != str(chat_id):
        return replace(result.item, conversation_id=str(chat_id))
    return result.item


def make_photo_item(
    update_id: int,
    message_id: Optional[int] = None,
    file_id: str = "p-1",
    file_size: Optional[int] = 1024,
    caption: Optional[str] = None,
    media_group_id: Optional[str] = None,
) -> InboundItem:
    """Photo item; the parser keeps only the last (largest) size."""
    size = {"file_id": file_id}
    if file_size is not None:
        size["file_size"] = file_size
    msg: Dict = {"photo": [{"file_id": file_id + "-small", "file_size": 1}, size]}
    if message_id is not None:
        msg["message_id"] = message_id
    if caption is not None:
        msg["caption"] = caption
    if media_group_id is not None:
        msg["media_group_id"] = media_group_id
    return item_from_message(msg, update_id)


def make_media_host() -> MagicMock:
    """A daemon stub with the pinned host API (lock open, every fetch fails)."""
    daemon = MagicMock()
    daemon._check_lock_gate = MagicMock(return_value=False)
    daemon.sink = MagicMock(name="sink")
    daemon._sink_for_item = MagicMock(return_value=daemon.sink)
    daemon._commit_item = MagicMock()
    daemon._fetch_media = MagicMock(return_value=None)
    daemon._ack = MagicMock()
    daemon._inject_and_dispatch = MagicMock()
    daemon._pause_requested = None
    return daemon


def committed_ids(daemon: MagicMock) -> List[int]:
    """Update ids committed via ``_commit_item``, in call order."""
    return [int(c.args[0].item_id) for c in daemon._commit_item.call_args_list]


def cleared_ack_refs(daemon: MagicMock) -> List[int]:
    """Message ids whose 👀 was CLEARED via ``_ack``, in call order."""
    refs: List[int] = []
    for c in daemon._ack.call_args_list:
        items, state = c.args
        if state == AckState.CLEARED:
            refs.extend(int(i.ack_ref) for i in items if i.ack_ref is not None)
    return refs


def sent_texts(daemon: MagicMock) -> List[str]:
    """Texts sent through ``daemon.sink.send_text``, in call order."""
    return [c.args[0] for c in daemon.sink.send_text.call_args_list]


def dispatched_ids(call) -> List[int]:
    """Update ids of the items passed to one ``_inject_and_dispatch`` call."""
    return [int(i.item_id) for i in call.args[1]]
