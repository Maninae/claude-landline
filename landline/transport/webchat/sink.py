"""``WebChatSink``: renders core output for the web chat as chat event log entries.

Every outbound call becomes one ``append_event`` on the shared log; the web app
streams the log to the browser. Mapping (the web client depends on it):

| Sink call                    | Event         | Fields                                              |
|------------------------------|---------------|-----------------------------------------------------|
| ``turn_boundary(id, True)``  | ``turn_start``| ``turn_id``                                         |
| ``send_text``                | ``bubble_final`` | ``body`` markdown, current ``turn_id``, ``bubble_id`` (12 hex); ``meta.lock="unlocked"`` for the unlock reply |
| ``send_text(LOCKED_HELP)``   | ``notice``    | ``meta.level="info"``, ``meta.lock="locked"``       |
| ``send_status``              | ``status``    | ``turn_id``; ``meta.lines`` (enum values as strings)|
| ``send_notice``              | ``notice``    | ``meta.level``; ``meta.lock="locked"`` for LOCKED_HELP |
| ``send_typing``              | ``typing``    | ``turn_id``; at most one per ``TYPING_MIN_INTERVAL_SECONDS`` |
| ``ack``                      | ``ack``       | ``meta.client_msg_ids``, ``meta.state``             |
| ``turn_boundary(id, False)`` | ``turn_end``  | ``turn_id`` (the sender queues it after the turn's last bubble) |

- ``send_text`` / ``send_status`` / ``send_notice`` may raise on disk errors
  (the core handles it); ``ack`` / ``send_typing`` / ``turn_boundary`` never raise.
- Logs carry exception class names only: bodies are conversation text.

Python 3.9, stdlib only.
"""

import secrets
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Sequence

from landline.config import LOCKED_HELP, UNLOCKED_REPLY
from landline.runtime.logging import log
from landline.transport.base import AckState, NoticeLevel, StatusLine
from landline.transport.webchat import event_log
from landline.transport.webchat.capabilities import (
    EVENT_ORIGIN,
    TRANSPORT_NAME,
    WEBCHAT_CAPABILITIES,
)

TYPING_MIN_INTERVAL_SECONDS = 15.0
LOCK_STATE_LOCKED = "locked"
LOCK_STATE_UNLOCKED = "unlocked"


def status_line_to_meta(line: StatusLine) -> Dict[str, Any]:
    """JSON-safe dict for one status line (enum members become their string values)."""
    return {
        "kind": line.kind.value,
        "label": line.label,
        "code": line.code,
        "repeat_count": line.repeat_count,
        "level": line.level.value,
    }


class WebChatSink:
    """Outbound surface for the web chat conversation (see ``landline.transport.base.Sink``).

    Args:
        chat_dir: the private chat dir holding ``events.jsonl``.
        conversation_id: always the owner conversation in practice.
        clock: monotonic time source (tests inject one for the typing limit).

    - Called from the sender worker, the main loop, and the typing thread, so
      the current turn id and the typing timestamp sit behind one lock.
    """

    transport_name = TRANSPORT_NAME
    capabilities = WEBCHAT_CAPABILITIES

    def __init__(
        self,
        chat_dir: Path,
        conversation_id: str,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.chat_dir = Path(chat_dir)
        self.conversation_id = conversation_id
        self._clock = clock
        self._state_lock = threading.Lock()
        self._current_turn_id: Optional[str] = None
        self._last_typing_at: Optional[float] = None

    @property
    def conversation_key(self) -> str:
        return "%s:%s" % (TRANSPORT_NAME, self.conversation_id)

    @property
    def current_turn_id(self) -> Optional[str]:
        with self._state_lock:
            return self._current_turn_id

    def _append(self, event_type: str, **fields: Any) -> Dict[str, Any]:
        return event_log.append_event(self.chat_dir, event_type, EVENT_ORIGIN, **fields)

    # Content (may raise; the core decides what a failure means)

    def send_text(self, markdown: str) -> None:
        if markdown == LOCKED_HELP:
            self._append_notice(markdown, NoticeLevel.INFO)
            return
        meta = {"lock": LOCK_STATE_UNLOCKED} if markdown == UNLOCKED_REPLY else None
        self._append(
            "bubble_final",
            body=markdown,
            turn_id=self.current_turn_id,
            bubble_id=secrets.token_hex(6),
            meta=meta,
        )

    def send_text_delta(self, markdown_so_far: str, bubble_id: str) -> None:
        """No-op: Phase 2 sends whole bubbles only (``streams_deltas`` is False)."""

    def send_status(self, lines: Sequence[StatusLine]) -> None:
        self._append(
            "status",
            turn_id=self.current_turn_id,
            meta={"lines": [status_line_to_meta(line) for line in lines]},
        )

    def send_notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        self._append_notice(text, level)

    def _append_notice(self, text: str, level: NoticeLevel) -> None:
        meta: Dict[str, Any] = {"level": NoticeLevel(level).value}
        if text == LOCKED_HELP:
            meta["lock"] = LOCK_STATE_LOCKED
        self._append("notice", body=text, meta=meta)

    def send_media(self, path: str, caption: Optional[str] = None) -> None:
        raise NotImplementedError("WebChatSink cannot send media yet")

    # Fire-and-forget (never raise)

    def send_typing(self) -> None:
        try:
            now = self._clock()
            with self._state_lock:
                last = self._last_typing_at
                if last is not None and now - last < TYPING_MIN_INTERVAL_SECONDS:
                    return
                self._last_typing_at = now
                turn_id = self._current_turn_id
            self._append("typing", turn_id=turn_id)
        except Exception as typing_error:
            log("WebChatSink.send_typing failed (ignored): %s" % type(typing_error).__name__)

    def ack(self, ack_refs: Sequence[str], state: AckState) -> None:
        try:
            client_msg_ids = [str(ref) for ref in ack_refs]
            if not client_msg_ids:
                return
            self._append("ack", meta={
                "client_msg_ids": client_msg_ids,
                "state": AckState(state).value,
            })
        except Exception as ack_error:
            log("WebChatSink.ack failed (ignored): %s" % type(ack_error).__name__)

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        try:
            with self._state_lock:
                if started:
                    self._current_turn_id = turn_id
                elif self._current_turn_id == turn_id:
                    self._current_turn_id = None
            self._append("turn_start" if started else "turn_end", turn_id=turn_id)
        except Exception as boundary_error:
            log("WebChatSink.turn_boundary failed (ignored): %s" % type(boundary_error).__name__)
