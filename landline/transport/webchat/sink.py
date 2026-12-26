"""``WebChatSink``: renders core output for the web chat as chat event log entries.

Every outbound call becomes one ``append_event`` on the shared log; the web app
streams the log to the browser. Mapping (the web client depends on it):

| Sink call                    | Event         | Fields                                              |
|------------------------------|---------------|-----------------------------------------------------|
| ``turn_boundary(id, True)``  | ``turn_start``| ``turn_id``                                         |
| ``send_text``                | ``bubble_final`` | ``body`` markdown, current ``turn_id``, ``bubble_id`` (12 hex); a body over the size cap becomes several bubbles |
| ``send_status``              | ``status``    | TOOL lines: ``turn_id``; ``meta.lines`` (enum values as strings) |
| ``send_status`` NOTICE line  | ``notice``    | one per line, in order; ``meta.level``              |
| ``send_notice``              | ``notice``    | ``meta.level``                                      |
| ``publish_lock_state``       | ``notice``    | only on change: ``meta.lock``; body always null (the core's own reply texts carry the words) |
| ``close_open_turns``         | ``turn_end``  | per turn the log shows open (not the live one); ``meta.reason`` |
| ``send_typing``              | ``typing``    | ``turn_id``; at most one per ``TYPING_MIN_INTERVAL_SECONDS`` |
| ``ack``                      | ``ack``       | ``meta.client_msg_ids`` (deduped, order kept), ``meta.state``; a RECEIVED already open is not repeated |
| ``send_transcript``          | ``notice``    | body null; ``meta.transcript`` = ``{client_msg_id, text}`` (<= 8000 chars) or ``{client_msg_id, text: null, failed: true}`` |
| ``turn_boundary(id, False)`` | ``turn_end``  | ``turn_id`` (the sender queues it after the turn's last bubble) |

- ``meta.lock`` is written ONLY by ``publish_lock_state`` (the core's lock
  state via the transport). No text, however it reads, sets lock state:
  model output can equal the LOCKED help or the unlock reply word for word.
- Every write only QUEUES a job on one ordered background writer
  (``background_writer``) and returns: no sink method waits on
  ``events.lock`` or raises a write error (``send_media`` aside). The writer
  retries a failed append in order until it lands, so web output is
  at-least-once and never reordered; ``flush`` waits (bounded) for it.
- Lock dedup and the typing limit are decided at queue time (the queue is
  the "sent" point); the open-turn scan runs inside the writer, after every
  earlier write has landed.
- Text is made encodable (lone surrogates replaced). An event the log still
  refuses (``ChatEventLogError``) is replaced by a warning notice, never
  dropped silently.
- ``turn_id`` is null on every event outside a turn: ``turn_end`` always
  clears the current turn.
- Logs carry exception class names only: bodies are conversation text.

Python 3.9, stdlib only.
"""

import secrets
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

from landline.runtime.logging import log
from landline.transport.base import AckState, NoticeLevel, StatusKind, StatusLine
from landline.transport.webchat import event_log
from landline.transport.webchat.background_writer import OrderedEventWriter
from landline.transport.webchat.pending_writes import QueuedEvent
from landline.transport.webchat.bodies import encodable, split_body, status_line_to_meta  # noqa: F401
from landline.transport.webchat.capabilities import (
    EVENT_ORIGIN,
    TRANSPORT_NAME,
    WEBCHAT_CAPABILITIES,
)

TYPING_MIN_INTERVAL_SECONDS = 15.0
LOCK_STATE_LOCKED = "locked"
LOCK_STATE_UNLOCKED = "unlocked"
LOCK_STATES = frozenset({LOCK_STATE_LOCKED, LOCK_STATE_UNLOCKED})
# How far back the lock seed and the open-turn scan look in the log.
LOG_TAIL_SCAN_EVENTS = 2000
MAX_TRANSCRIPT_CHARS = 8000
UNSTORABLE_EVENT_NOTICE = "(Part of this reply could not be stored in the chat and is missing.)"


def is_transient_write_error(error: BaseException) -> bool:
    """A write worth retrying forever: a busy log lock or any OS error (a dir not private yet)."""
    return isinstance(error, (OSError, event_log.ChatEventLogLockTimeout))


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
        self._open_receipts: Dict[str, None] = {}   # client ids at RECEIVED, in order
        self._lock_seeded = False
        # Serialises the check-then-queue of a lock publish.
        self._publish_lock = threading.Lock()
        self.writer = OrderedEventWriter("landline-webchat-writer", is_transient_write_error)

    @property
    def conversation_key(self) -> str:
        return "%s:%s" % (TRANSPORT_NAME, self.conversation_id)

    @property
    def current_turn_id(self) -> Optional[str]:
        with self._state_lock:
            return self._current_turn_id

    def flush(self, timeout: float = 5.0) -> bool:
        """Wait until every queued write has landed; True when idle within ``timeout``."""
        return self.writer.flush(timeout)

    def _append(self, event_type: str, origin: str = EVENT_ORIGIN, **fields: Any) -> Dict[str, Any]:
        return event_log.append_event(self.chat_dir, event_type, origin, **fields)

    def _queue(self, event_type: str, **fields: Any) -> None:
        """Queue one append on the ordered writer (never blocks, never raises)."""
        self.queue_event(event_type, fields)

    def queue_event(self, event_type: str, fields: Dict[str, Any], origin: Optional[str] = None) -> None:
        """Queue one event as a saveable ``QueuedEvent`` (also the outbox replay entry point).

        ``origin`` None is this sink's own; the Telegram mirror passes ``"telegram"``
        so its events share this writer's single ordered queue and outbox.
        """
        self.writer.submit(QueuedEvent(self._append_or_warn, event_type, dict(fields), origin=origin))

    def _append_or_warn(self, event_type: str, origin: str = EVENT_ORIGIN, **fields: Any) -> None:
        """Append; if the log refuses the event itself, append a warning notice (same origin) instead."""
        try:
            self._append(event_type, origin=origin, **fields)
        except event_log.ChatEventLogLockTimeout:
            raise   # busy, not refusing this content: the writer retries it
        except event_log.ChatEventLogError as refused:
            log("WebChatSink: %s event refused (%s); sent a notice instead"
                % (event_type, type(refused).__name__))
            self._append("notice", origin=origin, body=UNSTORABLE_EVENT_NOTICE, turn_id=fields.get("turn_id"),
                         meta={"level": NoticeLevel.WARNING.value})

    # Content (queued; never raises)

    def send_text(self, markdown: str) -> None:
        turn_id = self.current_turn_id
        for chunk in split_body(encodable(markdown)):
            self._queue(
                "bubble_final", body=chunk, turn_id=turn_id, bubble_id=secrets.token_hex(6),
            )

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
        self._queue(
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
        self._queue("notice", body=encodable(text), meta=meta)

    # Lock state and restart repair (transport start + its poll thread)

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
        for event in event_log.read_tail(self.chat_dir, LOG_TAIL_SCAN_EVENTS):
            meta = event.get("meta")
            if isinstance(meta, dict) and meta.get("lock") in LOCK_STATES:
                latest = meta["lock"]
        with self._state_lock:
            if not self._lock_seeded:
                self._last_lock_published = latest
                self._lock_seeded = True

    def publish_lock_state(self, lock_state: str, force: bool = False) -> bool:
        """Queue a lock ``notice`` when ``lock_state`` differs from the last one queued.

        ``force`` queues it even when unchanged (after an outbox replay).

        Returns:
            True when an event was queued.
        Raises:
            ValueError for an unknown state; a failed first-use log read
            propagates (caller logs) and nothing is queued.
        """
        if lock_state not in LOCK_STATES:
            raise ValueError("unknown lock state")
        with self._publish_lock:
            self._seed_lock_from_log()
            with self._state_lock:
                if self._last_lock_published == lock_state and not force:
                    return False
            self._queue("notice", body=None, meta={
                "level": NoticeLevel.INFO.value, "lock": lock_state,
            })
            self._remember_lock(lock_state)
            return True

    def close_open_turns(self, reason: str) -> None:
        """Queue the repair: ``turn_end`` (``meta.reason``) for every turn the log shows open.

        Runs at start and on every recovery: a daemon stopped mid-turn (or a
        turn end that could not land) leaves a ``turn_start`` with no end,
        which would keep the client's typing indicator on forever. The scan
        runs in the writer, after every earlier write landed; the sink's live
        turn is left alone.
        """
        live_at_queue_time = self.current_turn_id
        self.writer.submit(lambda: self._close_open_turns_now(reason, live_at_queue_time))

    def _close_open_turns_now(self, reason: str, live_at_queue_time: Optional[str]) -> None:
        open_turn_ids: List[str] = []
        for event in event_log.read_tail(self.chat_dir, LOG_TAIL_SCAN_EVENTS,
                                         types=("turn_start", "turn_end")):
            turn_id = event.get("turn_id")
            if not isinstance(turn_id, str):
                continue
            if event.get("type") == "turn_start":
                if turn_id not in open_turn_ids:
                    open_turn_ids.append(turn_id)
            elif turn_id in open_turn_ids:
                open_turn_ids.remove(turn_id)
        live_turn_ids = {live_at_queue_time, self.current_turn_id}
        closing = [turn_id for turn_id in open_turn_ids if turn_id not in live_turn_ids]
        for turn_id in closing:
            self._append("turn_end", turn_id=turn_id, meta={"reason": reason})
        if closing:
            log("webchat: closed %d turn(s) left open (%s)" % (len(closing), reason))

    def end_at_stop(self, reason: str) -> None:
        """Stop: end the turn in progress (``meta.reason``) and clear receipts left at RECEIVED.

        Shutdown closes the core's senders before a running turn's end and
        its DONE receipt are queued; without this the client would show
        them pending forever.
        """
        with self._state_lock:
            turn_id, self._current_turn_id = self._current_turn_id, None
            open_receipts, self._open_receipts = list(self._open_receipts), {}
        if turn_id is not None:
            self._queue("turn_end", turn_id=turn_id, meta={"reason": reason})
        if open_receipts:
            self._queue("ack", meta={"client_msg_ids": open_receipts, "state": AckState.CLEARED.value})

    def send_media(self, path: str, caption: Optional[str] = None) -> None:
        raise NotImplementedError("WebChatSink cannot send media yet")

    # Receipts and turn markers (queued; never raise)

    def send_typing(self) -> None:
        try:
            now = self._clock()
            with self._state_lock:
                last = self._last_typing_at
                if last is not None and now - last < TYPING_MIN_INTERVAL_SECONDS:
                    return
                self._last_typing_at = now
                turn_id = self._current_turn_id
            self._queue("typing", turn_id=turn_id)
        except Exception as typing_error:
            log("WebChatSink.send_typing failed (ignored): %s" % type(typing_error).__name__)

    def send_transcript(self, ack_ref: Optional[str], text: Optional[str]) -> None:
        """Queue the voice transcript marker for the owner bubble ``ack_ref`` (None text = failed)."""
        try:
            if ack_ref is None:
                return
            if text is None:
                transcript: Dict[str, Any] = {"client_msg_id": str(ack_ref), "text": None, "failed": True}
            else:
                transcript = {"client_msg_id": str(ack_ref), "text": encodable(text[:MAX_TRANSCRIPT_CHARS])}
            self._queue("notice", body=None, meta={"level": NoticeLevel.INFO.value, "transcript": transcript})
        except Exception as transcript_error:
            log("WebChatSink.send_transcript failed (ignored): %s" % type(transcript_error).__name__)

    def ack(self, ack_refs: Sequence[str], state: AckState) -> None:
        try:
            # An album's items share one client id: one entry per id, first-seen order.
            client_msg_ids = list(dict.fromkeys(str(ref) for ref in ack_refs))
            if not client_msg_ids:
                return
            ack_state = AckState(state)
            with self._state_lock:
                if ack_state is AckState.RECEIVED:
                    client_msg_ids = [cid for cid in client_msg_ids if cid not in self._open_receipts]
                for client_msg_id in client_msg_ids:
                    if ack_state is AckState.RECEIVED:
                        self._open_receipts[client_msg_id] = None
                    else:
                        self._open_receipts.pop(client_msg_id, None)
            if not client_msg_ids:
                return
            self._queue("ack", meta={"client_msg_ids": client_msg_ids, "state": ack_state.value})
        except Exception as ack_error:
            log("WebChatSink.ack failed (ignored): %s" % type(ack_error).__name__)

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        try:
            with self._state_lock:
                self._current_turn_id = turn_id if started else None
            self._queue("turn_start" if started else "turn_end", turn_id=turn_id)
        except Exception as boundary_error:
            log("WebChatSink.turn_boundary failed (ignored): %s" % type(boundary_error).__name__)
