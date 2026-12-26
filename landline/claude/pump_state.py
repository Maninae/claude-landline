"""Shared types and constants for the stdout pump and its attribution (a leaf: imports only the logger).

- ``TurnHandle``: one dispatched turn, registered before its stdin write, always completed.
- ``_Block``: pump-thread state for one open ``init`` .. ``result`` block.
- ``OwedReport`` / ``_HeldSender``: the owed-report queue entry and the held output of an
  unannounced block (``landline/claude/attribution.py`` uses both).
- ``is_less_private`` / ``same_conversation`` / ``replay_text``: stateless sender and event helpers.
"""

import re
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple

from landline.runtime.logging import log

# Background tasks remembered for routing their report (oldest dropped past this).
MAX_TRACKED_TASKS = 256
# task_notification statuses after which Claude Code reports on the task.
TERMINAL_TASK_STATUSES = frozenset({"completed", "failed", "stopped"})
# Subagent tool call ids remembered for the no-flag fallback (oldest dropped past this).
MAX_TRACKED_SUBAGENT_TOOL_USES = 1024
# A block nobody can attribute fails private: never to these while another conversation ran a turn.
LESS_PRIVATE_TRANSPORTS = frozenset({"telegram"})
# Dispatched messages remembered so a late echo can be matched to its conversation.
MAX_RECENT_DISPATCHES = 16
# What a Telegram turn shows when Claude Code answered its message together with a web
# message (one joined turn, or a fold into a block writing to the web): the answer goes to
# the web chat only.
JOINED_ANSWER_NOTICE = "(Answered in the web chat.)"
# Announced command uuids kept between two blocks (deduped; the CLI names one or two).
MAX_ANNOUNCED_UUIDS = 32
# Our message uuids whose block was already attributed: a later announcement of them is stale.
MAX_ANSWERED_UUIDS = 64
# Claude Code's replay of a finished task folded into the running turn.
# A held block past either bound fails private and streams there (a report block can run minutes).
MAX_HELD_OPS = 5000
MAX_HELD_BYTES = 1024 * 1024
TASK_NOTIFICATION_TAG = "<task-notification>"
TASK_ID_PATTERN = re.compile(r"<task-id>\s*([^<\s]{1,200})\s*</task-id>")


def is_less_private(sender: Any) -> bool:
    """True for a sender whose conversation is on ``LESS_PRIVATE_TRANSPORTS`` (or has no known transport)."""
    transport = getattr(getattr(sender, "sink", None), "transport_name", None)
    return transport is None or transport in LESS_PRIVATE_TRANSPORTS


def same_conversation(first: Any, second: Any) -> bool:
    """Whether two senders serve one conversation: by sink ``conversation_key``, else by identity."""
    if first is second:
        return True
    first_key = getattr(getattr(first, "sink", None), "conversation_key", None)
    return first_key is not None and first_key == getattr(getattr(second, "sink", None), "conversation_key", None)


def replay_text(event: Dict) -> str:
    """The text of a ``user`` replay event (string content or text blocks), "" when absent."""
    message = event.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return " ".join(part.get("text", "") for part in content
                        if isinstance(part, dict) and isinstance(part.get("text"), str))
    return ""


class TurnHandle:
    """Bookkeeping for one dispatched turn.

    Registered with the pump BEFORE the stdin write; the pump completes it
    (``done.set()``) on the attributed block's `result`, or on EOF / read
    error — completion is unconditional so dispatch can't hang on an
    abandoned turn.
    """

    def __init__(self) -> None:
        self.done = threading.Event()
        # The ``uuid`` written on this turn's stdin message; Claude Code's
        # replay echo carries it back. None disables mid-turn adoption.
        self.message_uuid: Optional[str] = None
        # Session ids observed on init/result events; result-event id wins
        # (mirrors the old reader's precedence).
        self.init_session_id: Optional[str] = None
        self.result_session_id: Optional[str] = None
        self.final_result: str = ""
        self.saw_result: bool = False
        # Text deltas routed to the sender for this block — joined into
        # ClaudeStreamResult.streamed_text by the streaming layer.
        self.streamed_parts: List[str] = []
        # Set on read-error/EOF paths so the streaming layer surfaces the
        # same "Stream read error" result.error the old reader produced.
        self.error: Optional[str] = None
        # Interrupt watchdog: pump stops routing/accumulating this turn's
        # assistant events (parity with old ``interrupt_sent`` skip).
        # Unsolicited blocks are unaffected.
        self.interrupt_suppress = threading.Event()
        # Activity clock (single-cell list, same shape as the old reader) —
        # bumped on EVERY event while this handle is pending so the caller's
        # CLAUDE_TIMEOUT pipe-liveness watchdog keeps working unchanged.
        self.last_active: List[float] = [time.time()]
        # Owned-progress clock: bumped ONLY on this handle's own content
        # (assistant text delta / its own tool_use / its own tool_result),
        # never on background/heartbeat events. Streaming's watchdog kills
        # the process when this clock exceeds
        # CLAUDE_OWNED_SILENCE_TIMEOUT_SECONDS. See pump module docstring.
        self.owned_last_active: List[float] = [time.time()]
        # Result-shape fields for the pruned-resume vs mid-session-error
        # discriminator (see landline.claude.predicates.looks_like_pruned_resume).
        # Pump-thread writes read by the streaming layer AFTER handle.done.wait().
        self.result_is_error: bool = False
        self.result_subtype: Optional[str] = None
        self.saw_init: bool = False
        # Optional accounting fields from the terminal `result` event;
        # safe defaults so hand-built TurnHandles in tests still work.
        self.result_usage: Optional[Dict[str, Any]] = None
        self.result_model_usage: Optional[Dict[str, Any]] = None
        self.result_total_cost_usd: Optional[float] = None
        self.result_num_turns: Optional[int] = None
        self.result_duration_ms: Optional[int] = None


class OwedReport(tuple):
    """An owed report: behaves as ``(task_id, sender)``, plus ``run_id`` (None when unknown).

    A task id can have two runs (a subagent started again); the run id tells their reports apart.
    """

    def __new__(cls, task_id: str, sender: Any, run_id: Optional[str] = None) -> "OwedReport":
        report = super().__new__(cls, (task_id, sender))
        report.run_id = run_id
        return report


class _HeldSender:
    """Records an unannounced block's output until its ``result`` proves whose report it is.

    Used only while a report is owed to Telegram (pump thread only). It stands in for the
    private conversation (its ``sink``) until released: to Telegram when the result's
    ``origin.runId`` names a Telegram task's owed report, else to the private conversation.
    """

    def __init__(self, fallback: Any) -> None:
        self.fallback = fallback
        self.sink = getattr(fallback, "sink", None)
        self.ops: List[Tuple[str, Any]] = []
        # A task launched off Telegram folded into this block: it fails private whatever it reports.
        self.folded_private = False
        # A dispatched message whose echo arrived in this block: (handle, its sender). Decided at
        # the result: a result with ``origin`` is a report the message was folded into, one
        # without is the message's own block (a missed announcement).
        self.folded_turn: Optional[Tuple[Any, Any]] = None
        # Every text delta, held or passed through: a folded turn's streamed text when it is attached.
        self.text_parts: List[str] = []
        # Past MAX_HELD_OPS / MAX_HELD_BYTES the held output is replayed to ``fallback`` and the rest
        # passes straight through: the block is private for good (never Telegram).
        self.overflowed = False
        self.held_bytes = 0

    def record(self, operation: str, argument: Any) -> None:
        """Hold one sink call, or pass it to ``fallback`` once the block overflowed its bound."""
        if self.overflowed:
            self.forward(operation, argument)
            return
        self.ops.append((operation, argument))
        self.held_bytes += len(argument.encode("utf-8")) if isinstance(argument, str) else len(str(argument))
        if len(self.ops) > MAX_HELD_OPS or self.held_bytes > MAX_HELD_BYTES:
            self.overflowed = True
            log("StreamPump: a held block passed its bound (%d items, %d bytes); it fails private"
                % (len(self.ops), self.held_bytes))
            held_ops, self.ops = self.ops, []
            for held_operation, held_argument in held_ops:
                self.forward(held_operation, held_argument)

    def forward(self, operation: str, argument: Any) -> None:
        """Pass one sink call to ``fallback`` (dropped when there is none; a failing call is logged)."""
        if self.fallback is None:
            return
        try:
            if operation == "turn_boundary":
                self.fallback.turn_boundary(*argument)
            elif operation == "flush":
                self.fallback.flush()
            else:
                getattr(self.fallback, operation)(argument)
        except Exception as forward_error:
            log("StreamPump: passing an overflowed held block on failed: %s" % type(forward_error).__name__)

    def text(self, delta: str) -> None:
        self.text_parts.append(delta)
        self.record("text", delta)

    def status(self, line: Any) -> None:
        self.record("status", line)

    def flush(self) -> None:
        self.record("flush", None)

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        self.record("turn_boundary", (turn_id, started))


class _Block:
    """Pump-thread-only state for one open turn block (init..result)."""

    __slots__ = ("handle", "sender", "text_sent_per_msg", "seen_tool_ids",
                 "routed_any_text", "turn_id", "turn_ended", "adopted", "claimed_report",
                 "saw_assistant")

    def __init__(self, handle: Optional[TurnHandle],
                 sender: Optional[Any]) -> None:
        self.handle = handle
        self.sender = sender
        self.text_sent_per_msg: Dict[str, str] = {}
        self.seen_tool_ids: Set[str] = set()
        self.routed_any_text = False
        # Set once the turn-start marker is queued; the end marker is queued
        # exactly once (``turn_ended``) on whichever path closes the block.
        self.turn_id: Optional[str] = None
        self.turn_ended = False
        # True once an unsolicited block was handed to a dispatched handle
        # mid-flight; text routed before that is not on the handle.
        self.adopted = False
        # The owed report (task_id, sender) this block took at open; given back to the
        # queue if the block turns out to be a dispatched message's own (its echo).
        self.claimed_report: Optional[Tuple[str, Any]] = None
        # True once a top-level assistant event arrived: an echo after it is a message folded
        # INTO this block (the report was written here), never this block being the message's own.
        self.saw_assistant = False
