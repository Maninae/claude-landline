"""``TelegramSink``: renders core output for one Telegram chat.

The core hands structured ``StatusLine``s and plain notice text; this module
owns every piece of Telegram HTML the daemon builds for them.

- Text goes through ``send_response_fn`` (markdown -> Telegram HTML + chunking).
- Status batches and notices are pre-built HTML, so they go through
  ``send_html_fn``; never the markdown path, which would escape the tags.
- A TOOL line without ``code`` is inserted verbatim (unescaped), exactly as
  the tool-status formatter always produced it.
- ``ack`` never raises (reactions must never delay or fail processing);
  ``reactions`` is looked up at call time so tests can patch it.

Python 3.9, stdlib only.
"""

from typing import Callable, Optional, Sequence

from landline import config
from landline.runtime.logging import log
from landline.transport.base import (
    AckState,
    NoticeLevel,
    StatusKind,
    StatusLine,
)
from landline.transport.telegram import reactions
from landline.transport.telegram.capabilities import TELEGRAM_CAPABILITIES, TRANSPORT_NAME
from landline.transport.telegram.fmt import italic, pre

ACK_STATE_TO_EMOJI = {
    AckState.RECEIVED: config.REACTION_ACK_EMOJI,
    AckState.DONE: config.REACTION_DONE_EMOJI,
    AckState.CLEARED: None,
}


def render_status_line(line: StatusLine) -> str:
    """Telegram HTML for one status-bucket entry, with the "(N times)" suffix."""
    if line.kind == StatusKind.NOTICE:
        rendered = italic(line.label)
    elif line.code is not None:
        rendered = pre(line.code, line.label)
    else:
        rendered = line.label
    if line.repeat_count > 1:
        rendered = "%s\n<i>(%d times)</i>" % (rendered, line.repeat_count)
    return rendered


class TelegramSink:
    """Outbound surface for one Telegram chat (see ``landline.transport.base.Sink``).

    Args:
        token: bot token passed to every wire call.
        chat_id: the chat this sink writes to.
        send_response_fn: ``(token, chat_id, markdown)`` text sender.
        send_html_fn: ``(token, chat_id, html)`` pre-built HTML sender.
        send_typing_fn: ``(token, chat_id)`` typing pulse.
    """

    transport_name = TRANSPORT_NAME
    capabilities = TELEGRAM_CAPABILITIES

    def __init__(
        self,
        token: str,
        chat_id: str,
        send_response_fn: Callable[[str, str, str], None],
        send_html_fn: Callable[[str, str, str], None],
        send_typing_fn: Callable[[str, str], None],
    ) -> None:
        self.token = token
        self.conversation_id = chat_id
        self._send_response = send_response_fn
        self._send_html = send_html_fn
        self._send_typing = send_typing_fn

    @property
    def conversation_key(self) -> str:
        return "%s:%s" % (TRANSPORT_NAME, self.conversation_id)

    def send_text(self, markdown: str) -> None:
        self._send_response(self.token, self.conversation_id, markdown)

    def send_text_delta(self, markdown_so_far: str, bubble_id: str) -> None:
        """No-op: Telegram gets whole bubbles, never live edits."""

    def send_status(self, lines: Sequence[StatusLine]) -> None:
        html = "\n".join(render_status_line(line) for line in lines)
        self._send_html(self.token, self.conversation_id, html)

    def send_notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        self._send_html(self.token, self.conversation_id, italic(text))

    def send_media(self, path: str, caption: Optional[str] = None) -> None:
        raise NotImplementedError("TelegramSink cannot send media")

    def send_typing(self) -> None:
        self._send_typing(self.token, self.conversation_id)

    def ack(self, ack_refs: Sequence[str], state: AckState) -> None:
        try:
            reactions.set_reactions_batch_async(
                self.token,
                self.conversation_id,
                [int(ref) for ref in ack_refs],
                ACK_STATE_TO_EMOJI[state],
            )
        except Exception as ack_error:
            log("TelegramSink.ack failed (ignored): %s" % ack_error)

    def send_transcript(self, ack_ref: Optional[str], text: Optional[str]) -> None:
        """No-op: Telegram shows nothing under a voice note."""

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        """No-op: Telegram has no turn grouping."""
