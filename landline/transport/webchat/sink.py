"""``WebChatSink``: renders core output for the web chat as chat event log entries.

Every outbound call becomes one ``append_event`` on the shared log; the web app
streams the log to the browser. Mapping (the web client depends on it):

| Sink call                    | Event         | Fields                                              |
|------------------------------|---------------|-----------------------------------------------------|
| ``turn_boundary(id, True)``  | ``turn_start``| ``turn_id``                                         |
| ``send_text``                | ``bubble_final`` | ``body`` markdown, current ``turn_id``, ``bubble_id`` (12 hex); ``meta.lock="unlocked"`` for the unlock reply |
| ``send_text(LOCKED_HELP)``   | ``notice``    | ``meta.level="info"``, ``meta.lock="locked"``       |
| ``send_status``              | ``status``    | TOOL lines: ``turn_id``; ``meta.lines`` (enum values as strings) |
| ``send_status`` NOTICE line  | ``notice``    | one per line, in order; ``meta.level``, lock detection |
| ``send_notice``              | ``notice``    | ``meta.level``; ``meta.lock="locked"`` for LOCKED_HELP |
| ``publish_lock_state``       | ``notice``    | only on change: ``meta.lock``; body LOCKED_HELP or null |
| ``send_typing``              | ``typing``    | ``turn_id``; at most one per ``TYPING_MIN_INTERVAL_SECONDS`` |
| ``ack``                      | ``ack``       | ``meta.client_msg_ids``, ``meta.state``             |
| ``turn_boundary(id, False)`` | ``turn_end``  | ``turn_id`` (the sender queues it after the turn's last bubble) |

- ``send_text`` / ``send_status`` / ``send_notice`` may raise on disk errors
  (the core handles it); ``ack`` / ``send_typing`` / ``turn_boundary`` never raise.
- ``turn_id`` is null on every event outside a turn: ``turn_end`` always
  clears the current turn.
- Lock dedup: the last ``meta.lock`` this sink wrote (or found in the log
  at first use) is remembered, so ``publish_lock_state`` never repeats what
  the LOCKED help notice or the unlock reply already said.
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
from landline.transport.base import AckState, NoticeLevel, StatusKind, StatusLine
from landline.transport.webchat import event_log
from landline.transport.webchat.capabilities import (
    EVENT_ORIGIN,
    TRANSPORT_NAME,
    WEBCHAT_CAPABILITIES,
)

TYPING_MIN_INTERVAL_SECONDS = 15.0
LOCK_STATE_LOCKED = "locked"
LOCK_STATE_UNLOCKED = "unlocked"
LOCK_STATES = frozenset({LOCK_STATE_LOCKED, LOCK_STATE_UNLOCKED})
# How far back the first lock check looks for an earlier meta.lock event.
LOCK_SEED_TAIL_EVENTS = 2000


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
        self._last_lock_published: Optional[str] = None
        self._lock_seeded = False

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
        is_unlock_reply = markdown == UNLOCKED_REPLY
        self._append(
            "bubble_final",
            body=markdown,
            turn_id=self.current_turn_id,
            bubble_id=secrets.token_hex(6),
            meta={"lock": LOCK_STATE_UNLOCKED} if is_unlock_reply else None,
        )
        if is_unlock_reply:
            self._remember_lock(LOCK_STATE_UNLOCKED)

    def send_text_delta(self, markdown_so_far: str, bubble_id: str) -> None:
        """No-op: Phase 2 sends whole bubbles only (``streams_deltas`` is False)."""

    def send_status(self, lines: Sequence[StatusLine]) -> None:
        """TOOL runs become ``status`` events; each NOTICE line its own ``notice``, order kept."""
        tool_run = []
        for line in lines:
            if line.kind == StatusKind.TOOL:
                tool_run.append(line)
                continue
            self._append_tool_status(tool_run)
            tool_run = []
            self._append_notice(line.label, line.level, repeat_count=line.repeat_count)
        self._append_tool_status(tool_run)

    def _append_tool_status(self, tool_lines: Sequence[StatusLine]) -> None:
        if not tool_lines:
            return
        self._append(
            "status",
            turn_id=self.current_turn_id,
            meta={"lines": [status_line_to_meta(line) for line in tool_lines]},
        )

    def send_notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        self._append_notice(text, level)

    def _append_notice(self, text: str, level: NoticeLevel, repeat_count: int = 1) -> None:
        meta: Dict[str, Any] = {"level": NoticeLevel(level).value}
        if repeat_count > 1:
            meta["repeat_count"] = repeat_count
        is_locked_help = text == LOCKED_HELP
        if is_locked_help:
            meta["lock"] = LOCK_STATE_LOCKED
        self._append("notice", body=text, meta=meta)
        if is_locked_help:
            self._remember_lock(LOCK_STATE_LOCKED)

    # Lock state (main loop: transport start / check_health)

    def _remember_lock(self, lock_state: str) -> None:
        with self._state_lock:
            self._last_lock_published = lock_state
            self._lock_seeded = True

    def _seed_lock_from_log(self) -> None:
        """First use: adopt the newest ``meta.lock`` already in the log (survives restarts)."""
        with self._state_lock:
            if self._lock_seeded:
                return
        latest: Optional[str] = None
        for event in event_log.read_tail(self.chat_dir, LOCK_SEED_TAIL_EVENTS):
            meta = event.get("meta")
            if isinstance(meta, dict) and meta.get("lock") in LOCK_STATES:
                latest = meta["lock"]
        with self._state_lock:
            if not self._lock_seeded:
                self._last_lock_published = latest
                self._lock_seeded = True

    def publish_lock_state(self, lock_state: str) -> bool:
        """Append a lock ``notice`` when ``lock_state`` differs from the last one published.

        Returns:
            True when an event was appended.
        Raises:
            ValueError for an unknown state; disk errors propagate (caller logs).
        """
        if lock_state not in LOCK_STATES:
            raise ValueError("unknown lock state")
        self._seed_lock_from_log()
        with self._state_lock:
            if self._last_lock_published == lock_state:
                return False
        body = LOCKED_HELP if lock_state == LOCK_STATE_LOCKED else None
        self._append("notice", body=body, meta={
            "level": NoticeLevel.INFO.value, "lock": lock_state,
        })
        self._remember_lock(lock_state)
        return True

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
                self._current_turn_id = turn_id if started else None
            self._append("turn_start" if started else "turn_end", turn_id=turn_id)
        except Exception as boundary_error:
            log("WebChatSink.turn_boundary failed (ignored): %s" % type(boundary_error).__name__)
