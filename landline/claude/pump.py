"""Persistent stdout pump for the long-lived Claude subprocess.

Invariant: the persistent Claude process's stdout has exactly ONE reader for
the LIFE of the process. It is a single stream shared by dispatched turns
(operator messages) AND unsolicited turns (harness-initiated background-task
completions: subagents, `run_in_background` Bash).

- Turn blocks are delimited by `system/init` ... `result`. Dispatched turns
  register a `TurnHandle` BEFORE their stdin write; the next `system/init` is
  attributed to it. Events route to the per-chat StreamSender AND accumulate
  on the handle; `result` completes the handle.
- Blocks with no registered handle are unsolicited: text routes to the chat
  sender IMMEDIATELY (background results reach the operator when they finish,
  not one message later).
- A registered handle is ALWAYS completed (result / EOF / read error), so
  dispatch can never wait on a turn the pump has abandoned.
- Attribution (which conversation a block belongs to: announcements, owed reports, the
  held sender, folds) lives in ``landline/claude/attribution.py`` (``AttributionMixin``);
  the rules and their evidence: docs/ARCHITECTURE.md § Attribution rules.
- Watchdog is DUAL-CLOCK:
  * ``last_active`` — bumped by ``_touch()`` on EVERY parsed event, any
    block. Wide by design: measures PIPE LIVENESS. Scoping it to the owned
    block would let a >CLAUDE_TIMEOUT background turn kill a healthy process
    while a dispatch waits behind it. Cap ``CLAUDE_TIMEOUT`` (10 min).
  * ``owned_last_active`` — bumped ONLY when a parsed block attributes to
    the currently-pending dispatched handle AND carries the turn's own
    content: assistant text delta, its own tool_use, or its own tool_result.
    Background/heartbeat chatter never bumps it. This is the HANG DETECTOR:
    a stuck foreground tool call goes owned-silent even while the pipe
    stays hot. Cap ``CLAUDE_OWNED_SILENCE_TIMEOUT_SECONDS`` (30 min,
    deliberately generous — a slow-but-progressing turn must never be
    clipped).

Symptom of violating the invariant (one-turn lag): sends A and gets nothing;
sends B and receives A's answer; every reply lags one turn until restart or
/new. Full desync narrative + attribution-race sharper edges:
docs/ARCHITECTURE.md § StreamPump.
"""

import json
import secrets
import threading
import time
import weakref
from typing import Any, Dict, Optional

from landline.runtime.logging import log
from landline.claude.tool_status import _extract_text_blocks, _format_tool_status
from landline.claude.attribution import AttributionMixin
from landline.claude.pump_usage import capture_usage_fields, record_unsolicited_usage
# Re-exported: callers and tests import these from the pump.
from landline.claude.pump_state import (  # noqa: F401
    JOINED_ANSWER_NOTICE,
    LESS_PRIVATE_TRANSPORTS,
    MAX_ANNOUNCED_UUIDS,
    MAX_ANSWERED_UUIDS,
    MAX_RECENT_DISPATCHES,
    MAX_TRACKED_SUBAGENT_TOOL_USES,
    MAX_TRACKED_TASKS,
    OwedReport,
    TurnHandle,
    _Block,
    _HeldSender,
    is_less_private,
    replay_text,
    same_conversation,
)

class StreamPump(AttributionMixin):
    """Single long-lived reader of one Claude subprocess's stdout.

    Created once per process by ``get_or_create_pump`` and never replaced:
    if the pump thread dies while the process lives, the pipe read position
    is unknowable and the caller must kill/respawn (see landline.streaming).
    Producer-side state (``_pending``, ``_idle_route``) is lock-guarded;
    block state is pump-thread-only.
    """

    def __init__(self, proc: Any) -> None:
        self.proc = proc
        self._lock = threading.Lock()
        self._pending: Optional[TurnHandle] = None
        self._pending_sender: Optional[Any] = None
        # Sink for unsolicited blocks; refreshed on every dispatched turn.
        self._idle_route: Optional[Any] = None
        self._init_attribution_state()
        self._no_lifecycle_warned = False
        self._read_error: Optional[str] = None
        self._init_anomaly_logged = False
        self._thread = threading.Thread(
            target=self._run, daemon=True, name="claude-stream-pump",
        )
        self._thread.start()

    # Producer interface (dispatch thread).

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()

    def set_idle_route(self, sink: Any) -> None:
        """Remember the last dispatched conversation so unsolicited blocks
        (background task completions) reach it while no turn is in flight."""
        with self._lock:
            self._idle_route = sink

    def register_turn(self, handle: TurnHandle, sender: Any) -> None:
        """Register the upcoming dispatched turn.

        Call BEFORE the stdin write so the turn's `system/init` can never
        race past an empty slot.
        """
        with self._lock:
            if self._pending is not None:
                # Dispatch is single-threaded; complete the orphan so nothing hangs.
                log("StreamPump: register_turn found a pending handle — "
                    "completing the orphan (dispatch overlap?)")
                self._pending.error = "orphaned by overlapping dispatch"
                self._pending.done.set()
            self._pending = handle
            self._pending_sender = sender
            if isinstance(handle.message_uuid, str) and handle.message_uuid:
                self._recent_dispatches[handle.message_uuid] = sender
                while len(self._recent_dispatches) > MAX_RECENT_DISPATCHES:
                    self._recent_dispatches.popitem(last=False)
            if not is_less_private(sender):
                self._private_dispatch_sender = sender
            now = time.time()
            handle.last_active[0] = now
            handle.owned_last_active[0] = now
        if not self.alive:
            # Pump died between the caller's liveness check and now.
            self._complete_pending("stream pump is not running")

    def cancel_turn(self, handle: TurnHandle) -> None:
        """Unregister a turn whose stdin write failed (no block will arrive)."""
        with self._lock:
            if self._pending is handle:
                self._pending = None
                self._pending_sender = None
        handle.done.set()

    # Pump thread.

    def _run(self) -> None:
        block: Optional[_Block] = None
        try:
            for raw in self.proc.stdout:
                line = raw.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                self._touch()
                try:
                    block = self._handle_event(block, event)
                except Exception as event_error:
                    # One malformed event must not kill the process's only
                    # reader — the sole-reader invariant is load-bearing, so
                    # we log-and-continue here rather than propagate.
                    # - Stamp the error (first wins) on the RAISING block's own
                    #   handle, only if it is the current dispatched turn, so
                    #   the turn fails instead of returning silent success and
                    #   an unsolicited block never leaks onto a new handle.
                    # - Completion still happens only in ``_close_block`` /
                    #   ``_complete_pending``; completing here caused a desync.
                    log("StreamPump event error on %r: %s"
                        % (event.get("type"), event_error))
                    with self._lock:
                        owning_handle = block.handle if block is not None else None
                        if (owning_handle is not None
                                and owning_handle is self._pending
                                and owning_handle.error is None):
                            owning_handle.error = (
                                "pump event error on %r: %s"
                                % (event.get("type"), event_error)
                            )
        except Exception as read_error:
            # Includes ValueError from the watchdog closing stdout mid-read
            # (interrupt / timeout / process-death) — same class of exit the
            # old per-turn reader surfaced as "Stream read error".
            self._read_error = str(read_error)
            log(f"Stream read error: {read_error}")
        finally:
            # EOF/error: flush a dangling unsolicited block's tail, ALWAYS
            # complete a pending handle (so dispatcher never hangs).
            if block is not None and block.handle is None:
                self._release_held(block)
                self._flush_block_sender(block)
                self._end_turn(block)
            self._complete_pending(self._read_error, open_block=block)
            if block is not None:
                # A handle block whose handle is no longer pending (orphaned
                # by an overlapping dispatch) still owes its end marker.
                self._end_turn(block)
            # Break the _pumps[proc] → pump → pump.proc → proc ref cycle
            # (WeakKeyDictionary entry would otherwise never collect →
            # one leaked Popen+pump per respawn for the daemon's life).
            # Pump is spent once _run exits; nothing reads self.proc after.
            self.proc = None

    def _complete_pending(self, error: Optional[str],
                          open_block: Optional[_Block] = None) -> None:
        """Complete the pending handle (EOF / read error / pump not running).

        ``open_block`` is the pump thread's open block, if any: when it belongs
        to the pending handle its turn-end marker is queued after the flush
        and before ``done.set()`` (sole-producer rule).
        """
        with self._lock:
            handle = self._pending
            sender = self._pending_sender
            self._pending = None
            self._pending_sender = None
        if handle is not None and not handle.done.is_set():
            if error is not None and not handle.saw_result:
                handle.error = error
            # Flush partial text BEFORE done.set() — same sole-producer rule
            # as _close_block (see docs/ARCHITECTURE.md § "Pump is sole
            # producer for turn tail + flush").
            if sender is not None:
                try:
                    sender.flush()
                except Exception as flush_error:
                    log(f"StreamPump: flush failed: {flush_error}")
            if open_block is not None and open_block.handle is handle:
                self._end_turn(open_block)
            handle.done.set()

    def _touch(self) -> None:
        with self._lock:
            handle = self._pending
        if handle is not None:
            handle.last_active[0] = time.time()

    def _bump_owned_if_pending(self, handle: Optional[TurnHandle]) -> None:
        """Bump the owned-progress clock on the DISPATCHED turn's own content.

        No-op unless ``handle`` is the currently-registered pending handle —
        that guard keeps a block whose handle survived a re-anchor (see
        ``_open_block``) from resurrecting a stale clock. Called from event
        paths that carry owned content only (assistant text delta / tool_use
        for the dispatched turn, user tool_result attributed to it)."""
        if handle is None:
            return
        with self._lock:
            pending = self._pending
        if pending is handle:
            handle.owned_last_active[0] = time.time()

    # Event handling (pump thread only).

    def _handle_event(self, block: Optional[_Block],
                      event: Dict) -> Optional[_Block]:
        etype = event.get("type")

        if etype == "system" and event.get("subtype") == "init":
            return self._open_block(block, event)

        if etype == "assistant":
            if event.get("parent_tool_use_id"):
                # A subagent's own message (between or inside blocks): never routed, never opens a
                # block, so it can never take an owed report; its tool calls are remembered (B5).
                self._note_subagent_tool_uses(event)
                return block
            if block is None:
                # Assistant with no init (not seen for top-level events): treat as the start of an
                # unsolicited block so text is delivered rather than dropped.
                block = self._attribute_block()
            block.saw_assistant = True
            if isinstance(block.sender, _HeldSender) and block.sender.folded_turn is not None:
                self._bump_owned_if_pending(block.sender.folded_turn[0])   # the folded turn is progressing
            self._route_assistant(block, event)
            return block

        if etype == "command_lifecycle":
            self._note_lifecycle(block, event)
            return block

        if etype == "result":
            return self._close_block(block, event)

        if etype == "user":
            # Tool-result messages come back as ``user`` events with a
            # ``content`` array containing ``{"type": "tool_result", ...}``
            # items. When the pending dispatched turn's own tool_result
            # arrives, treat it as OWNED progress so the owned-silence
            # watchdog resets even if no assistant text has streamed yet.
            if event.get("isReplay") is True:
                self._note_replay(block, event)
                self._adopt_open_block(block, event)
                return block
            self._note_background_tool_results(event)
            if block is not None and block.handle is not None:
                self._maybe_bump_owned_on_tool_result(block, event)
            return block

        if etype == "system":
            self._track_background_task(block, event)

        # rate_limit_event / system/thinking_tokens / task_started|updated|
        # notification — no routable content; _touch() already counted it as
        # any-event activity but it does NOT bump the owned-progress clock.
        return block








    def _maybe_bump_owned_on_tool_result(self, block: _Block,
                                        event: Dict) -> None:
        """Detect a tool_result payload for the dispatched turn and bump owned."""
        msg_obj = event.get("message") or {}
        content = msg_obj.get("content") or []
        if not isinstance(content, list):
            return
        for item in content:
            if isinstance(item, dict) and item.get("type") == "tool_result":
                self._bump_owned_if_pending(block.handle)
                return




    def _open_block(self, block: Optional[_Block],
                    event: Dict) -> _Block:
        if block is not None:
            # init while a block is open — previous turn never emitted result
            # (not seen in the captures). Keep the SAME handle so a dispatched turn is
            # never orphaned; flush an unsolicited tail.
            if not self._init_anomaly_logged:
                self._init_anomaly_logged = True
                log("StreamPump: system/init arrived while a turn block was "
                    "still open — re-anchoring on the new block")
            if block.handle is None:
                self._release_held(block)
                self._flush_block_sender(block)
                self._end_turn(block)
                block = self._attribute_block()
            else:
                # Same dispatched turn continues: carry its turn markers over.
                carried = _Block(block.handle, block.sender)
                carried.turn_id = block.turn_id
                carried.turn_ended = block.turn_ended
                if block.adopted:
                    # Keep the record of text delivered before the handle
                    # took the block, so the final tail is not sent twice.
                    carried.adopted = True
                    carried.text_sent_per_msg = block.text_sent_per_msg
                block = carried
        else:
            block = self._attribute_block()

        if block.handle is not None:
            # Mark saw_init BEFORE recording session_id — ordering matches
            # the pruned-resume-vs-mid-session-error discriminator (mid-error
            # had init on this turn; pruned-resume never did).
            block.handle.saw_init = True
            sid = event.get("session_id")
            if sid:
                block.handle.init_session_id = sid
        return block






    @staticmethod
    def _start_turn(block: _Block) -> None:
        """Queue the turn-start marker for a freshly opened block (pump thread).

        No sender means nothing is routed, so no marker pair is owed.
        """
        if block.sender is None:
            return
        block.turn_id = secrets.token_hex(6)
        try:
            block.sender.turn_boundary(block.turn_id, True)
        except Exception as boundary_error:
            log("StreamPump: turn start marker failed: %s"
                % type(boundary_error).__name__)

    @staticmethod
    def _end_turn(block: _Block) -> None:
        """Queue the block's turn-end marker once, after its final flush."""
        if block.turn_id is None or block.turn_ended or block.sender is None:
            return
        block.turn_ended = True
        try:
            block.sender.turn_boundary(block.turn_id, False)
        except Exception as boundary_error:
            log("StreamPump: turn end marker failed: %s"
                % type(boundary_error).__name__)



    def _idle_sender(self, idle_route: Optional[Any]) -> Optional[Any]:
        if idle_route is None:
            # No dispatched turn has ever run on this process; not reachable
            # in practice (fresh process emits no events pre-first-message).
            log("StreamPump: unsolicited turn before any dispatched turn — "
                "no chat route yet, text will be dropped")
            return None
        # Late import through the facade — the canonical patch surface.
        from landline import claude as _claude_facade
        try:
            return _claude_facade._get_or_create_sender(idle_route)
        except Exception as sender_error:
            log(f"StreamPump: could not create idle sender: {sender_error}")
            return None

    def _route_assistant(self, block: _Block, event: Dict) -> None:
        if event.get("parent_tool_use_id"):
            return
        handle = block.handle
        if handle is not None and handle.interrupt_suppress.is_set():
            return
        sender = block.sender
        if sender is None:
            return
        msg_obj = event.get("message", {}) or {}
        msg_id = msg_obj.get("id") or ""

        # Flush on a new assistant message id so each agent-loop turn becomes
        # a separate Telegram bubble (same rule as the old reader).
        if msg_id and block.text_sent_per_msg and msg_id not in block.text_sent_per_msg:
            sender.flush()

        for content_block in (msg_obj.get("content") or []):
            if isinstance(content_block, dict) and content_block.get("type") == "tool_use":
                tool_id = content_block.get("id", "")
                if tool_id and tool_id not in block.seen_tool_ids:
                    block.seen_tool_ids.add(tool_id)
                    # A fresh tool_use from the dispatched turn is owned
                    # progress even before its result comes back.
                    self._bump_owned_if_pending(handle)
                    status = _format_tool_status(content_block)
                    if status is not None:
                        sender.status(status)

        event_text = _extract_text_blocks(msg_obj.get("content", []))
        if not event_text:
            return
        prev = block.text_sent_per_msg.get(msg_id, "")
        if event_text.startswith(prev):
            delta = event_text[len(prev):]
        else:
            delta = event_text
        block.text_sent_per_msg[msg_id] = event_text
        if delta.strip():
            sender.text(delta)
            block.routed_any_text = True
            if handle is not None:
                handle.streamed_parts.append(delta)
                # Assistant text delta is the canonical owned-progress signal.
                self._bump_owned_if_pending(handle)

    def _close_block(self, block: Optional[_Block],
                     event: Dict) -> Optional[_Block]:
        if block is None:
            # Bare result with no open block: anomalous OR the verified
            # pruned/nonexistent --resume shape (bare result with is_error=true
            # + subtype=error_during_execution, no preceding system/init). If a
            # dispatch is pending, record the is_error signal so
            # looks_like_pruned_resume can observe it, then complete the handle.
            log("StreamPump: result event with no open turn block")
            with self._lock:
                pending = self._pending
            if pending is not None:
                if event.get("is_error") is True:
                    pending.result_is_error = True
                subtype = event.get("subtype")
                if subtype is not None:
                    pending.result_subtype = subtype
            # No saw_result on this path — _complete_pending's error branch
            # is gated on ``not saw_result``.
            self._complete_pending("result event with no open turn block")
            return None

        if block.handle is None and isinstance(block.sender, _HeldSender) and block.sender.folded_turn is not None:
            self._settle_folded_turn(block, event)
        handle = block.handle
        if handle is not None:
            if self._is_notification_result(block, handle, event):
                # No model turn happened; the real answer follows under its
                # own init. Leave the handle pending so that init
                # re-attributes to it (``_attribute_block``). Completing here
                # read as "stale session" and wiped a healthy resume.
                log(
                    "StreamPump: zero-turn empty result on the dispatched turn "
                    "(CC background-task notification) — keeping the handle "
                    "pending (duration_ms=%s)" % event.get("duration_ms")
                )
                # The pseudo-block is over (nothing was routed); the real
                # answer opens a new block with its own start marker.
                self._end_turn(block)
                return None
            handle.final_result = event.get("result", "") or ""
            if not self._lifecycle_seen and not self._no_lifecycle_warned:
                self._no_lifecycle_warned = True
                log("StreamPump: this Claude Code wrote no command_lifecycle by the end of its first turn; "
                    "attribution uses the weaker echo fallback (web and Telegram together want a CLI with it)")
            sid = event.get("session_id")
            if sid:
                handle.result_session_id = sid
            handle.saw_result = True
            # Capture is_error for the pruned-resume discriminator. An
            # unsolicited is_error is discarded (falls through below).
            if event.get("is_error") is True:
                handle.result_is_error = True
            handle.result_subtype = event.get("subtype")
            capture_usage_fields(event, handle)
            # SOLE-PRODUCER rule: final-tail + turn-boundary flush run HERE
            # on the pump thread, BEFORE done.set(). If the dispatch thread
            # appended the tail after done.wait(), a back-to-back unsolicited
            # block already in the pipe would race text between this turn's
            # deltas and the tail — welding background text into this bubble
            # and orphaning the tail into the next (100% reproducible with
            # back-to-back events). See docs/ARCHITECTURE.md § "Pump is sole
            # producer for turn tail + flush".
            try:
                # done.set() below is unconditional — a sender defect must
                # not leave the handle pending (would hang dispatch until
                # the CLAUDE_TIMEOUT watchdog).
                self._append_final_tail(block, handle)
            except Exception as tail_error:
                log(f"StreamPump: final-tail append failed: {tail_error}")
            self._flush_block_sender(block)
            self._end_turn(block)
            with self._lock:
                if self._pending is handle:
                    self._pending = None
                    self._pending_sender = None
            handle.done.set()
            return None

        # Unsolicited block: a held one is released to the owner its result proves (else private).
        if isinstance(block.sender, _HeldSender):
            reported_owner = self._take_reported(event)
            if block.sender.folded_private:
                reported_owner = None   # it folded in a task launched off Telegram: never to Telegram
            self._release_held(block, reported_owner)
        # If model's text only arrived in the result payload, deliver it; then mark the bubble boundary.
        final_text = (event.get("result", "") or "").strip()
        if final_text and not block.routed_any_text and block.sender is not None:
            block.sender.text(final_text)
        self._flush_block_sender(block)
        self._end_turn(block)
        # Attribute background token cost to a separate bucket in the daily
        # aggregate so "my messages" cost is distinguishable from background.
        # Lazy import + fully swallowed — fire-and-forget from the pump.
        record_unsolicited_usage(event)
        return None

    @staticmethod
    def _is_notification_result(block: _Block, handle: TurnHandle,
                                event: Dict) -> bool:
        """True for CC's injected notification turn: ``num_turns == 0``,
        empty result text, and nothing of the dispatched turn routed yet.

        CC emits this immediately on ``--resume`` when the previous process
        left background tasks behind (it enqueues a ``<task-notification>``
        user message and closes that pseudo-turn with an empty result before
        processing stdin). Only an unsolicited block may be closed by it.
        """
        if event.get("num_turns") != 0:
            return False
        if block.adopted:
            # The echo proved the message was consumed in THIS block, so no
            # later init is coming; leaving the handle pending would hang.
            return False
        if event.get("is_error") is True:
            # An error result always completes the handle, so a dead or
            # pruned session is classified and wiped instead of left pending.
            return False
        if (event.get("result") or "").strip():
            return False
        return not block.routed_any_text and not handle.streamed_parts

    @staticmethod
    def _append_final_tail(block: _Block, handle: TurnHandle) -> None:
        """Emit any tail-only portion of the result payload as a final delta.

        If the result payload extends (or replaces) the streamed deltas, send
        the missing tail so Telegram shows the full reply. Runs on the pump
        thread — sole-producer rule (see ``_close_block``). Updates
        ``handle.streamed_parts`` so ``"".join(...)`` equals the old
        ``result.streamed_text`` in every branch.
        """
        final = handle.final_result or ""
        if not final.strip():
            return
        if handle.interrupt_suppress.is_set():
            return
        sender = block.sender
        if sender is None:
            return
        streamed = "".join(handle.streamed_parts)
        if not streamed.strip():
            if block.adopted and any(
                routed.strip() == final.strip()
                for routed in block.text_sent_per_msg.values()
            ):
                # Already delivered before the handle adopted this block.
                handle.streamed_parts = [final]
                return
            sender.text(final)
            handle.streamed_parts = [final]
        elif final.startswith(streamed):
            tail = final[len(streamed):]
            if tail.strip():
                sender.text(tail)
                handle.streamed_parts.append(tail)

    @staticmethod
    def _flush_block_sender(block: _Block) -> None:
        if block.sender is not None:
            try:
                block.sender.flush()
            except Exception as flush_error:
                log(f"StreamPump: flush failed: {flush_error}")


# One pump per subprocess for its whole life. Weak keys so test fakes and
# dead Popen objects don't accumulate. A dead pump is never replaced for a
# live process — stream position is unknowable → caller must respawn (see
# landline.claude.streaming).
_pumps: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()
_pumps_lock = threading.Lock()


def get_or_create_pump(proc: Any) -> StreamPump:
    with _pumps_lock:
        pump = _pumps.get(proc)
        if pump is None:
            pump = StreamPump(proc)
            _pumps[proc] = pump
        return pump
