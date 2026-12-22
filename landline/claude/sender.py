"""Unified streaming sender for Claude's response pipeline.

- One worker thread per conversation pulls (type, content) entries off a
  single ordered queue and fans them to the sink: text as markdown
  (``sink.send_text``), status-bucket entries as structured ``StatusLine``s
  (``sink.send_status``). The sink owns all rendering.
- Senders are long-lived (one per conversation, daemon's life), created and
  managed by ``landline.claude.registry``. See docs/ARCHITECTURE.md § StreamSender.
"""

import dataclasses
import queue
import threading
import time
from typing import Any, List, Optional, Tuple, Union

from landline.config import AGENT_NAME, STATUS_BUFFER_WINDOW, STREAM_BUFFER_WINDOW
from landline.runtime.logging import log
from landline.transport.base import NoticeLevel, StatusKind, StatusLine


# One ordered (tag, payload) queue preserves text-vs-status ordering as
# observed by the reader thread.
_ENTRY_TEXT = "text"
_ENTRY_STATUS = "status"
_ENTRY_FLUSH = "flush"   # message boundary (new assistant turn)
_ENTRY_STOP = "stop"     # shutdown signal
_ENTRY_BOUNDARY = "boundary"  # turn start/end: flush, then sink.turn_boundary

_StreamEntry = Tuple[str, Optional[Union[str, StatusLine, Tuple[str, bool]]]]

# Worker idle-poll cadence — cap on queue-get timeout when no deadlines pend.
_IDLE_POLL_SECONDS = 0.5

# Shutdown-only drain bound (close() runs only at shutdown; the daemon-thread
# worker dies with the process — leftover queued entries are lost, fine here).
_SHUTDOWN_DRAIN_TIMEOUT = 2.0

# Unbounded queue on purpose (dropping is the bug); log once past this depth.
_QUEUE_HIGH_WATER = 1000


def _status_char_count(line: StatusLine) -> int:
    """Visible size of a status entry, for the dropped-on-closed-sender tally."""
    return len(line.label) + len(line.code or "")


class StreamSender:
    """Unified streaming sender for Claude's response pipeline.

    One worker + one ordered queue per conversation guarantees the backend
    receives messages in the exact order the reader enqueued them, with no
    cross-thread synchronization.

    - TEXT deltas coalesce for up to ``text_window`` seconds, emit as one
      markdown message via ``sink.send_text``.
    - STATUS entries (tool lines and queued notices) batch for up to
      ``status_window`` seconds; identical consecutive entries collapse into
      one with ``repeat_count``; emit via ``sink.send_status``.
    - TYPE TRANSITIONS (TEXT after STATUS, or vice versa) flush the previous
      bucket first, which guarantees ordering on the wire.
    - FLUSH marks an assistant-turn boundary (flush both buckets; restart
      coalescing). STOP drains everything and exits.
    - BOUNDARY (``turn_boundary``) flushes status then text, then calls
      ``sink.turn_boundary(turn_id, started)``, so a turn's end always lands
      after its last bubble. Boundary failures are logged by class name only
      and never count as emit failures.
    """

    # Consecutive emit failures (text+status combined) before a one-time
    # fallback notice via iMessage; ``_fallback_sent`` prevents looping.
    _EMIT_FAILURE_THRESHOLD = 3

    def __init__(self, sink: Any,
                 text_window: float = STREAM_BUFFER_WINDOW,
                 status_window: float = STATUS_BUFFER_WINDOW) -> None:
        self.sink = sink
        self.chat_id = sink.conversation_id
        self._text_window = text_window
        self._status_window = status_window
        self.q: "queue.Queue[_StreamEntry]" = queue.Queue()
        self._closed = False
        # Serialises producer-side ``_closed``-check + ``q.put`` against a
        # concurrent ``close()`` (TOCTOU). Held only for the cheap enqueue.
        self._close_lock = threading.RLock()
        # Combined consecutive-failure counter (text+status). Worker-only
        # writes; the synchronous fallback paths run only post-worker-exit.
        self._consecutive_emit_failures = 0
        self._fallback_sent = False
        # One-shot latch for the queue-depth warning (see _note_queue_depth).
        self._queue_high_water_logged = False
        # Producers that race close() drop: the first drop logs once
        # (latched), close() logs the final tally after its drain.
        self._dropped_text_bytes = 0
        self._dropped_status_bytes = 0
        self._drop_log_emitted = False
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    # Lifecycle introspection — used by the sender registry.

    @property
    def is_closed(self) -> bool:
        """True once close() has run — sender is spent; registry creates a fresh one."""
        return self._closed

    @property
    def worker_alive(self) -> bool:
        """True while the worker thread is running. A long-lived sender whose
        worker died would silently swallow every future bubble, so the
        registry treats a dead worker as a signal to replace the sender."""
        return self._thread.is_alive()

    # Producer interface.

    def text(self, delta: str) -> None:
        """Queue a text delta for coalescing + markdown send."""
        if not delta:
            return
        with self._close_lock:
            if not self._closed:
                self.q.put((_ENTRY_TEXT, delta))
                self._note_queue_depth()
                return
            # Closed sender: drop. A synchronous emit here would race the
            # worker's final shutdown drain, so never emit from a producer.
            self._dropped_text_bytes += len(delta)
            emit_log = not self._drop_log_emitted
            if emit_log:
                self._drop_log_emitted = True
        if emit_log:
            self._log_first_drop()

    def status(self, line: Optional[StatusLine]) -> None:
        """Queue a status-bucket entry for batched send."""
        if line is None:
            return
        with self._close_lock:
            if not self._closed:
                self.q.put((_ENTRY_STATUS, line))
                self._note_queue_depth()
                return
            # Closed sender: drop (see .text()).
            self._dropped_status_bytes += _status_char_count(line)
            emit_log = not self._drop_log_emitted
            if emit_log:
                self._drop_log_emitted = True
        if emit_log:
            self._log_first_drop()

    def notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        """Queue a daemon notice in the status bucket, ordered behind the turn."""
        if not text:
            return
        self.status(StatusLine(StatusKind.NOTICE, label=text, level=level))

    def _log_first_drop(self) -> None:
        """Emit the ONE post-close drop log line. Called outside ``_close_lock``.

        Reads the counters without re-taking the lock: both callers just
        incremented under the lock and then released it, so the values
        observed here include the current drop. Subsequent drops keep
        accumulating on the counters but never re-log (latched).
        """
        log(
            "StreamSender: dropped %d text-char(s) and %d status-char(s) "
            "for chat %s on a closed sender — worker already exited "
            "(shutdown drain)" % (
                self._dropped_text_bytes,
                self._dropped_status_bytes,
                self.chat_id,
            )
        )

    @property
    def dropped_bytes(self) -> Tuple[int, int]:
        """(text_bytes, status_bytes) dropped on a closed sender. Read-only."""
        return (self._dropped_text_bytes, self._dropped_status_bytes)

    def _note_queue_depth(self) -> None:
        """Log once past the high-water mark; latch resets below half (hysteresis).

        Makes a delivery backlog or a runaway emit loop observable
        instead of silently growing toward OOM. qsize is O(1).
        """
        depth = self.q.qsize()
        if depth > _QUEUE_HIGH_WATER:
            if not self._queue_high_water_logged:
                self._queue_high_water_logged = True
                log(
                    "StreamSender queue for chat %s is backing up (%d queued) "
                    "— Telegram delivery is falling behind" % (self.chat_id, depth)
                )
        elif depth < _QUEUE_HIGH_WATER // 2:
            self._queue_high_water_logged = False

    def flush(self) -> None:
        """Mark a message boundary (e.g. new assistant turn) — flushes both buckets."""
        with self._close_lock:
            if self._closed:
                return
            self.q.put((_ENTRY_FLUSH, None))

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        """Queue an ordered turn start/end marker (dropped on a closed sender)."""
        with self._close_lock:
            if self._closed:
                return
            self.q.put((_ENTRY_BOUNDARY, (turn_id, bool(started))))

    def close(self, timeout: float = _SHUTDOWN_DRAIN_TIMEOUT) -> None:
        """Drain remaining entries and stop the worker (shutdown-only).

        Enqueues STOP and joins up to ``timeout``. Timed-out worker is
        acceptable — the daemon thread dies with the process; unsent bubbles
        are lost at exit.
        """
        with self._close_lock:
            if self._closed:
                # Idempotent — re-draining would re-send anything still queued.
                return
            self._closed = True
            self.q.put((_ENTRY_STOP, None))
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            log(
                "StreamSender.close: worker still draining at shutdown after "
                "%.1fs, exiting anyway" % timeout
            )
        else:
            # Clean exit — drain any leftover producer-side entries on this
            # thread so nothing is lost during the in-time shutdown path.
            self._drain_remaining()
        # Final tally after the drain so racing producers are counted;
        # zero-drop closes log nothing.
        if self._dropped_text_bytes or self._dropped_status_bytes:
            log(
                "StreamSender.close: final drop tally for chat %s — "
                "%d text-char(s), %d status-char(s) dropped on closed "
                "sender" % (
                    self.chat_id,
                    self._dropped_text_bytes,
                    self._dropped_status_bytes,
                )
            )

    # Transport helpers (worker-only, except post-close fallbacks).

    def _emit_text(self, buf: List[str]) -> None:
        # Defense-in-depth — producers + _flush_text already reject empty.
        if not buf:
            return
        try:
            self.sink.send_text("".join(buf))
            self._record_emit_success()
        except Exception as e:
            log(f"StreamSender text send error: {e}")
            self._record_emit_failure(e)

    def _emit_status(self, lines: List[StatusLine]) -> None:
        # Defense-in-depth — see _emit_text.
        if not lines:
            return
        try:
            self.sink.send_status(lines)
            self._record_emit_success()
        except Exception as e:
            log(f"StreamSender status send error: {e}")
            self._record_emit_failure(e)

    def _emit_boundary(self, boundary: Tuple[str, bool]) -> None:
        """Hand one turn marker to the sink; never raises, never counts as an emit."""
        turn_id, started = boundary
        try:
            self.sink.turn_boundary(turn_id, started)
        except Exception as boundary_error:
            log("StreamSender turn_boundary error: %s" % type(boundary_error).__name__)

    def _record_emit_success(self) -> None:
        """Reset the consecutive-failure counter on any successful send."""
        if self._consecutive_emit_failures:
            self._consecutive_emit_failures = 0

    def _record_emit_failure(self, exc: BaseException) -> None:
        """Track consecutive emit failures; after threshold send a one-time
        fallback notice via iMessage.

        Guarded by ``_fallback_sent`` so we never loop; if the fallback itself
        fails, log and give up. Route via iMessage (not the sink, which just
        failed n times); see docs/ARCHITECTURE.md.
        """
        self._consecutive_emit_failures += 1
        if (
            self._consecutive_emit_failures < self._EMIT_FAILURE_THRESHOLD
            or self._fallback_sent
        ):
            return
        self._fallback_sent = True
        n = self._consecutive_emit_failures
        log(
            f"StreamSender: {n} consecutive emit failures — sending fallback "
            "notice via independent transport (iMessage)"
        )
        try:
            from landline.runtime import notifications  # local import breaks the cycle
            notifications.send_health_alert(
                subject="telegram-send-failing",
                body=(
                    f"[{AGENT_NAME}] StreamSender for chat {self.chat_id} "
                    f"failed {n} consecutive sends — check logs."
                ),
            )
        except Exception as fallback_err:
            log(
                "StreamSender fallback notice also failed: "
                f"{fallback_err}"
            )

    # Worker loop + helpers.

    def _run(self) -> None:
        state = _StreamSenderState()

        while True:
            timeout = _IDLE_POLL_SECONDS
            if state.text_deadline is not None:
                timeout = min(timeout, max(0.01, state.text_deadline - time.time()))
            if state.status_deadline is not None:
                timeout = min(timeout, max(0.01, state.status_deadline - time.time()))

            try:
                entry_type, content = self.q.get(timeout=timeout)
            except queue.Empty:
                # Deadline-flush bug must not kill a long-lived worker.
                try:
                    self._handle_timeout(state)
                except Exception as e:
                    log(f"StreamSender worker timeout-handler error: {e}")
                continue

            # Catch-log-continue so one malformed entry can't turn a long-lived
            # sender into a permanent black hole. STOP still returns.
            try:
                if entry_type == _ENTRY_TEXT:
                    self._handle_text(state, content or "")
                elif entry_type == _ENTRY_STATUS:
                    self._handle_status(state, content)
                elif entry_type == _ENTRY_FLUSH:
                    self._flush_status(state)
                    self._flush_text(state)
                elif entry_type == _ENTRY_BOUNDARY:
                    self._flush_status(state)
                    self._flush_text(state)
                    self._emit_boundary(content)
                elif entry_type == _ENTRY_STOP:
                    try:
                        self._flush_status(state)
                        self._flush_text(state)
                    except Exception as e:
                        log(f"StreamSender worker stop-flush error: {e}")
                    return
            except Exception as e:
                log(f"StreamSender worker error on '{entry_type}': {e}")

    def _handle_timeout(self, state: "_StreamSenderState") -> None:
        now = time.time()
        if state.text_deadline is not None and now >= state.text_deadline:
            self._flush_text(state)
        if state.status_deadline is not None and now >= state.status_deadline:
            self._flush_status(state)

    def _handle_text(self, state: "_StreamSenderState", delta: str) -> None:
        # Text-after-status → flush status FIRST so status lines reach the
        # wire before the text that references them. Single worker: the
        # order of _emit_* calls is the order the backend observes.
        self._flush_status(state)
        state.text_buf.append(delta)
        if state.text_deadline is None:
            state.text_deadline = time.time() + self._text_window

    def _handle_status(self, state: "_StreamSenderState", line: StatusLine) -> None:
        # Symmetric: status-after-text flushes text first.
        self._flush_text(state)
        _hold_status(state, line)
        if state.status_deadline is None:
            state.status_deadline = time.time() + self._status_window

    def _flush_text(self, state: "_StreamSenderState") -> None:
        if not state.text_buf:
            state.text_deadline = None
            return
        buf = state.text_buf
        state.text_buf = []
        state.text_deadline = None
        self._emit_text(buf)

    def _flush_status(self, state: "_StreamSenderState") -> None:
        _release_held_status(state)
        if not state.status_batch:
            state.status_deadline = None
            return
        batch = state.status_batch
        state.status_batch = []
        state.status_deadline = None
        self._emit_status(batch)

    # Post-close safety net — only runs if the worker didn't drain in time.

    def _drain_remaining(self) -> None:
        """Drain anything still queued after close() raced the worker.

        Honours FLUSH boundaries (split messages stay split) and type
        transitions (STATUS/TEXT don't mix across the post-close boundary).
        """
        state = _StreamSenderState()
        try:
            while True:
                entry_type, content = self.q.get_nowait()
                if entry_type == _ENTRY_TEXT:
                    self._flush_status(state)
                    state.text_buf.append(content or "")
                elif entry_type == _ENTRY_STATUS:
                    self._flush_text(state)
                    _hold_status(state, content)
                elif entry_type == _ENTRY_FLUSH:
                    self._flush_status(state)
                    self._flush_text(state)
                elif entry_type == _ENTRY_BOUNDARY:
                    self._flush_status(state)
                    self._flush_text(state)
                    self._emit_boundary(content)
                elif entry_type == _ENTRY_STOP:
                    # Expected: close() enqueues one STOP before join; the
                    # worker may have exited without consuming it. Producers
                    # can't enqueue more (idempotent close under _close_lock),
                    # so any STOP here is one the worker missed — skip.
                    continue
        except queue.Empty:
            pass
        self._flush_status(state)
        self._flush_text(state)


def _hold_status(state: "_StreamSenderState", line: StatusLine) -> None:
    """Collapse ``line`` into the held entry when identical, else push the held one.

    Collapsing never spans a text boundary: ``_handle_text`` flushes the held
    entry, so identical lines bookending a text reply show twice (the text in
    between makes them distinct events).
    """
    if state.held_status is not None and line.same_content(state.held_status):
        state.held_count += 1
        return
    _release_held_status(state)
    state.held_status = line
    state.held_count = 1


def _release_held_status(state: "_StreamSenderState") -> None:
    """Move the held entry, stamped with its repeat count, into the batch."""
    if state.held_status is None:
        return
    state.status_batch.append(
        dataclasses.replace(state.held_status, repeat_count=state.held_count)
    )
    state.held_status = None
    state.held_count = 0


class _StreamSenderState:
    """Worker-thread-only state for the StreamSender loop.

    Kept off the StreamSender instance so producer-side methods can't
    accidentally mutate worker state.
    """

    __slots__ = (
        "text_buf",
        "text_deadline",
        "status_batch",
        "held_status",
        "held_count",
        "status_deadline",
    )

    def __init__(self) -> None:
        self.text_buf: List[str] = []
        self.text_deadline: Optional[float] = None
        self.status_batch: List[StatusLine] = []
        self.held_status: Optional[StatusLine] = None
        self.held_count: int = 0
        self.status_deadline: Optional[float] = None
