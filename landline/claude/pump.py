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
- Mid-turn fold: a message written to stdin while an unsolicited block is
  still running tools is consumed INSIDE that block (no new `system/init`
  follows). Claude Code echoes each stdin message as a `user` event with
  `isReplay` and our `uuid` when it consumes it; an echo for the pending
  handle inside an open unsolicited block hands that block to the handle
  (``_adopt_open_block``). No echo means the next-init rule, unchanged.
- Attribution ("Telegram only on proof"; orderings from 123 real CLI captures,
  ``tests/fixtures/cc_orderings_v5.json``). Claude Code writes ``command_lifecycle``
  ``started`` between blocks naming what the NEXT block runs. Once one has been seen on
  this process (``_attribute_announced``):
  * ``started`` with our message uuid: that message's own block; a pending turn takes a
    block ONLY then (or when its echo is folded into an unsolicited block). Several of
    ours named at once (a joined turn) with any web message among them: the answer goes to
    the web only, and each Telegram message among them gets ``JOINED_ANSWER_NOTICE``.
    Announcements are deduped and capped; one naming an unknown uuid, or a message whose
    block already came, fails private and takes no owed report.
  * ``started`` with ``wakeup_source`` (a cron / wakeup prompt): fails private, takes no
    owed report.
  * announced by nothing: a task report, a monitor line, or a monitor's expiry notice
    (these can come AFTER the monitor's notification). While a report is owed to Telegram
    the block's output is HELD (``_HeldSender``); at its ``result`` it goes to Telegram only
    when ``origin.runId`` names a Telegram task's owed report (that entry is used up);
    anything else fails private, and a held block that folded in a task launched off
    Telegram fails private whatever it reports. A result with no ``origin`` at all uses up
    the oldest Telegram entry. With no Telegram report owed the block takes the oldest owed
    report and streams. Nothing owed: fail private.
  * a Telegram message folded into a block that is writing off Telegram is answered there:
    the Telegram turn completes on ``JOINED_ANSWER_NOTICE`` and the block stays where it is.
  Fail private = the newest conversation off ``LESS_PRIVATE_TRANSPORTS`` that dispatched
  on this process (the web chat), else the last dispatched one.
- Owed reports (both modes): ``system/task_started`` inside a block records that block's
  conversation (``is_backgrounded``, else its tool call returning while it runs, marks a
  background task); a task id started again with no tool call of the open block behind it
  keeps its first conversation. A ``completed`` / ``failed`` notification owes ONE report
  when it arrives between blocks, inside another conversation's block, or for a background
  task; a ``stopped`` task, a folded ``<task-notification>`` (never the owner's own echoed
  text) and a subagent's own command owe nothing. Subagent events (``parent_tool_use_id``)
  never open a block. Owed reports name a conversation; its current sender is looked up
  when the block opens. Past the 256 caps the oldest entry is dropped with a log line.
- Fallback for a CLI that never writes ``command_lifecycle`` (one log line says so after its
  first turn): echo heuristics, WEAKER (rounds 5 and 6 measured web content on Telegram
  through them); web and Telegram together want a CLI that writes the events. Each new
  block takes one owed report; a pending turn takes any other block. With a dispatch
  pending and an echo seen, a report owed to another conversation, or standing web work,
  opens the block there first and the message's echo hands it back (and gives the report
  back if it came before any assistant text); an echo of a recent dispatch in a handle-less
  block points it at that message's conversation. Unattributable blocks fail private.
- Fold limit (inherent): a task finishing while another conversation's turn runs tools is
  FOLDED into that turn; its result can only appear in that turn's reply. One Claude
  session serves both transports, so a Telegram reply can carry anything Claude knows
  from web turns. Routing is best effort, never a privacy boundary; the only full fix is
  a session per transport.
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
import re
import weakref
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Set, Tuple

from landline.runtime.logging import log
from landline.claude.tool_status import _extract_text_blocks, _format_tool_status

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

    def text(self, delta: str) -> None:
        self.ops.append(("text", delta))

    def status(self, line: Any) -> None:
        self.ops.append(("status", line))

    def flush(self) -> None:
        self.ops.append(("flush", None))

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        self.ops.append(("turn_boundary", (turn_id, started)))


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


class StreamPump:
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
        # Background work -> the sender of the turn that launched it (pump thread only).
        self._task_senders: "OrderedDict[str, Any]" = OrderedDict()
        # Reports still owed, oldest first: (task_id, sender). Each new block takes ONE.
        self._finished_task_senders: List[Tuple[str, Any]] = []
        # Running tasks whose own tool call already returned: BACKGROUND tasks (a report is owed).
        self._task_tool_use_ids: Dict[str, str] = {}   # task_id -> tool_use_id
        self._background_task_ids: Set[str] = set()
        # Tool calls made by subagents (their events carry ``parent_tool_use_id``): a task on one is
        # the subagent's own command and owes no report (fallback for a CLI without the task flags).
        self._subagent_tool_use_ids: "OrderedDict[str, None]" = OrderedDict()
        # Finished tasks -> their conversation: Claude Code can start the SAME task id again later
        # (a background subagent woken by its own command), with no block of the launcher open.
        self._finished_task_routes: "OrderedDict[str, Any]" = OrderedDict()
        # Recent dispatches, uuid -> sender (lock-guarded): an echo in a block whose handle already
        # completed on an earlier block still names its own conversation.
        self._recent_dispatches: "OrderedDict[str, Any]" = OrderedDict()
        # The newest dispatched sender off ``LESS_PRIVATE_TRANSPORTS`` on THIS process (lock-guarded):
        # where a block nobody can attribute goes (fail private).
        self._private_dispatch_sender: Optional[Any] = None
        # True once a block nobody could attribute went private on this process (standing work there).
        self._private_unattributed_seen = False
        # True once Claude Code echoed one of our dispatched messages on this process (pump thread).
        self._echo_seen = False
        # ``command_lifecycle`` (pump thread). Once Claude Code has written one on this process, it
        # decides attribution: ``started`` between blocks names the command(s) the NEXT block runs
        # (our message uuids, or a scheduled prompt via ``wakeup_source``); a block it announced for
        # nobody is a report or a monitor line. The echo heuristics below are then off.
        self._lifecycle_seen = False
        self._announced_uuids: List[str] = []
        self._announced_scheduled = False
        self._answered_uuids: "OrderedDict[str, None]" = OrderedDict()
        # run_id -> task_id (bounded): a report block's result names its run (``origin.runId``).
        self._run_task_ids: "OrderedDict[str, str]" = OrderedDict()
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

    def _track_background_task(self, block: Optional[_Block], event: Dict) -> None:
        """Remember which conversation launched each background task, so its report goes back there.

        - ``task_started`` inside a block: ``task_id`` -> that block's sender
          (the launching turn, dispatched or unsolicited), and its ``tool_use_id``;
          at most ``MAX_TRACKED_TASKS`` remembered, oldest dropped.
        - A task whose own tool call returns while it still runs is a BACKGROUND
          task (``_note_background_tool_results``); a foreground task's result
          comes after its notification.
        - A ``completed`` / ``failed`` notification queues ONE owed report for
          that sender (Claude Code writes one report block per task) when it
          arrives between blocks, inside another conversation's block, or for
          a background task (inside any block). A foreground task inside its
          own block, and any ``stopped`` task, owe nothing.
        """
        task_id = event.get("task_id")
        if not isinstance(task_id, str) or not task_id:
            return
        if event.get("owned_by_subagent") is True or event.get("parent_task_id"):
            return   # a subagent's own command: reported to the subagent, never in a block of its own
        subtype = event.get("subtype")
        tool_use_id = event.get("tool_use_id")
        if isinstance(tool_use_id, str) and tool_use_id in self._subagent_tool_use_ids:
            return   # same, for a CLI that does not flag it
        run_id = event.get("run_id")
        if isinstance(run_id, str) and run_id:
            self._run_task_ids[run_id] = task_id
            while len(self._run_task_ids) > MAX_TRACKED_TASKS:
                self._run_task_ids.popitem(last=False)
        if subtype == "task_started":
            sender = block.sender if block is not None else None
            launched_here = block is not None and isinstance(tool_use_id, str) and tool_use_id in block.seen_tool_ids
            if not launched_here and task_id in self._finished_task_routes:
                sender = self._finished_task_routes[task_id]   # the same task started again: its first conversation
            if sender is None:
                return
            self._task_senders[task_id] = sender
            self._task_senders.move_to_end(task_id)
            if isinstance(tool_use_id, str) and tool_use_id:
                self._task_tool_use_ids[task_id] = tool_use_id
            if event.get("is_backgrounded") is True:
                self._background_task_ids.add(task_id)   # the CLI says so; the tool_result rule is the fallback
            while len(self._task_senders) > MAX_TRACKED_TASKS:
                self._forget_task(self._task_senders.popitem(last=False)[0])
                log("StreamPump: over %d background tasks tracked; forgot the oldest" % MAX_TRACKED_TASKS)
        elif subtype == "task_notification" and event.get("status") in TERMINAL_TASK_STATUSES:
            sender = self._task_senders.pop(task_id, None)
            background = task_id in self._background_task_ids
            self._forget_task(task_id)
            if sender is not None:
                self._finished_task_routes[task_id] = sender
                self._finished_task_routes.move_to_end(task_id)
                while len(self._finished_task_routes) > MAX_TRACKED_TASKS:
                    self._finished_task_routes.popitem(last=False)
            if sender is None or event.get("status") == "stopped":
                return   # a stopped task gets no report (capture: the turn that stopped it reports)
            if block is None or not same_conversation(block.sender, sender) or background:
                self._finished_task_senders.append((task_id, sender))
                if len(self._finished_task_senders) > MAX_TRACKED_TASKS:
                    del self._finished_task_senders[0]   # drop the OLDEST; its report then fails private
                    log("StreamPump: over %d owed background reports; dropped the oldest" % MAX_TRACKED_TASKS)

    def _note_lifecycle(self, block: Optional[_Block], event: Dict) -> None:
        """Record what Claude Code says the next block runs (``started`` between blocks only).

        A ``started`` inside an open block is a message folded into that block (its echo adopts
        it); it never describes the next block.
        """
        self._lifecycle_seen = True
        if event.get("state") != "started" or block is not None:
            return
        if event.get("wakeup_source"):
            self._announced_scheduled = True
            return
        command_uuid = event.get("command_uuid")
        if (isinstance(command_uuid, str) and command_uuid and command_uuid not in self._announced_uuids
                and len(self._announced_uuids) < MAX_ANNOUNCED_UUIDS):
            self._announced_uuids.append(command_uuid)

    def _forget_task(self, task_id: str) -> None:
        self._task_tool_use_ids.pop(task_id, None)
        self._background_task_ids.discard(task_id)

    def _note_subagent_tool_uses(self, event: Dict) -> None:
        """Remember tool calls made inside a subagent (bounded), so their tasks are ignored."""
        for item in (event.get("message") or {}).get("content") or []:
            if isinstance(item, dict) and item.get("type") == "tool_use" and isinstance(item.get("id"), str):
                self._subagent_tool_use_ids[item["id"]] = None
                while len(self._subagent_tool_use_ids) > MAX_TRACKED_SUBAGENT_TOOL_USES:
                    self._subagent_tool_use_ids.popitem(last=False)

    def _note_background_tool_results(self, event: Dict) -> None:
        """A tracked task whose own tool call returned while it still runs is a background task."""
        content = (event.get("message") or {}).get("content")
        if not isinstance(content, list) or not self._task_tool_use_ids or event.get("parent_tool_use_id"):
            return
        returned = {item.get("tool_use_id") for item in content
                    if isinstance(item, dict) and item.get("type") == "tool_result"}
        for task_id, tool_use_id in self._task_tool_use_ids.items():
            if tool_use_id in returned:
                self._background_task_ids.add(task_id)

    def _note_replay(self, block: Optional[_Block], event: Dict) -> None:
        """Bookkeeping for a ``user`` replay: our message's echo, or a task folded into the turn.

        - The echo of a dispatched message (its ``uuid``) proves this process
          echoes, which the report-first rule in ``_attribute_block`` needs; an
          echo inside a block that took an owed report gives the report back.
        - A ``<task-notification>`` replay means Claude Code reports the task
          INSIDE the running turn (no separate report block): drop its queued
          route so it cannot claim a later, unrelated block.
        """
        echoed_uuid = event.get("uuid")
        with self._lock:
            pending = self._pending
        ours = False
        for handle in (pending, block.handle if block is not None else None):
            if handle is not None and isinstance(echoed_uuid, str) and echoed_uuid == handle.message_uuid:
                self._echo_seen = ours = True
        if self._lifecycle_seen:
            pass   # attribution came from command_lifecycle: no give-back, no late-echo repair
        elif ours and block is not None and block.claimed_report is not None and not block.saw_assistant:
            # The echo opens the block: it is the dispatched message's own, so the report is still
            # owed. After an assistant event it is a message folded INTO the report: nothing owed.
            self._finished_task_senders.insert(0, block.claimed_report)
            block.claimed_report = None
        if not self._lifecycle_seen and not ours and block is not None and block.handle is None \
                and isinstance(echoed_uuid, str):
            with self._lock:
                late_sender = self._recent_dispatches.get(echoed_uuid)
            if late_sender is not None:
                ours = True
                self._claim_block_for_late_echo(block, late_sender)
        if ours:
            return   # the owner's own text (it may quote a task tag) never cancels a report
        text = replay_text(event)
        if TASK_NOTIFICATION_TAG not in text:
            return
        folded = set(TASK_ID_PATTERN.findall(text))
        if block is not None and isinstance(block.sender, _HeldSender):
            for folded_task_id in folded:
                launcher = self._task_senders.get(folded_task_id) or self._finished_task_routes.get(folded_task_id)
                if launcher is not None and not is_less_private(launcher):
                    block.sender.folded_private = True   # e.g. a web monitor's line folded into a Telegram report
        self._finished_task_senders = [
            (task_id, sender) for task_id, sender in self._finished_task_senders if task_id not in folded]

    def _claim_block_for_late_echo(self, block: _Block, late_sender: Any) -> None:
        """An echo of a recent dispatch in a handle-less block: the block is that message's own.

        Its handle already completed on an earlier block (the report took it in the attribution
        race), so the block streams to the message's conversation, and a claimed report (taken
        before any assistant event) is still owed.
        """
        if block.claimed_report is not None and not block.saw_assistant:
            self._finished_task_senders.insert(0, block.claimed_report)
            block.claimed_report = None
        if same_conversation(block.sender, late_sender):
            return
        self._flush_block_sender(block)
        self._end_turn(block)
        block.sender = self._live_sender(late_sender)
        block.turn_id = None
        block.turn_ended = False
        block.text_sent_per_msg = {}
        block.routed_any_text = False
        self._start_turn(block)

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

    def _adopt_open_block(self, block: Optional[_Block], event: Dict) -> None:
        """Hand an open unsolicited block to the pending handle whose message it just consumed.

        Args:
            block: the pump's open block, if any.
            event: a stdin-message echo (`user` event with ``isReplay``).

        - Adopts only on an exact ``uuid`` match with the pending handle and
          only when the open block is unsolicited. An echo inside the
          handle's own block is the normal case and changes nothing.
        - Without this the block's `result` closes as unsolicited and the
          handle waits for an init that never comes (dispatch hang).
        - If the handle streams to a different conversation than the block
          was routing to, the old conversation's turn is flushed and ended
          and the rest of the block streams to the handle's sender.
        """
        if block is None or block.handle is not None:
            return
        echoed_uuid = event.get("uuid")
        if not isinstance(echoed_uuid, str) or not echoed_uuid:
            return
        with self._lock:
            handle = self._pending
            sender = self._pending_sender
        if handle is None or handle.message_uuid != echoed_uuid:
            return
        self._release_held(block)   # what a held block wrote before the echo fails private
        if (self._lifecycle_seen and block.saw_assistant and is_less_private(sender)
                and not is_less_private(block.sender)):
            # A Telegram message folded into a block that was already writing off Telegram (a web
            # job's report running a tool) is answered there, like a joined turn: the Telegram
            # turn completes on the notice, nothing is handed over. An echo that opens the block
            # (no assistant event yet) is the message's own block and is handed over as before.
            self._answer_elsewhere(sender, handle)
            return
        log("StreamPump: dispatched message was consumed inside a running "
            "background turn; that turn now completes the dispatch")
        if sender is not block.sender:
            self._flush_block_sender(block)
            self._end_turn(block)
            block.sender = sender
            block.turn_id = None
            block.turn_ended = False
            # Per-conversation routing state restarts with the new sender.
            block.text_sent_per_msg = {}
            block.routed_any_text = False
            self._start_turn(block)
        block.handle = handle
        block.adopted = True
        handle.saw_init = True
        sid = event.get("session_id")
        if sid:
            handle.init_session_id = sid
        self._bump_owned_if_pending(handle)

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

    def _attribute_block(self) -> _Block:
        """A new block goes to the pending dispatched turn if one is registered,
        else it is unsolicited and routes via the idle route."""
        with self._lock:
            handle = self._pending
            sender = self._pending_sender
            idle_route = self._idle_route
            private_sender = self._private_dispatch_sender
        announced, scheduled = self._announced_uuids, self._announced_scheduled
        self._announced_uuids, self._announced_scheduled = [], False
        if self._lifecycle_seen:
            block = self._attribute_announced(handle, sender, idle_route, private_sender, announced, scheduled)
            self._start_turn(block)
            return block
        # Fallback for a CLI that never wrote command_lifecycle: the echo heuristics.
        # One owed report per block (one report block per finished task), oldest first.
        claimed = self._finished_task_senders.pop(0) if self._finished_task_senders else None
        report_sender = self._live_sender(claimed[1]) if claimed is not None else None
        if (handle is not None and report_sender is not None
                and not same_conversation(report_sender, sender) and self._echo_seen):
            # A task finished just before this dispatch: Claude Code reports on it FIRST, in a
            # block without our echo. Open it as the report; if the echo shows up instead,
            # ``_adopt_open_block`` hands the block to the dispatched turn.
            log("StreamPump: a background report may precede the dispatched turn; opening it as the report")
            block = _Block(None, report_sender)
        elif (handle is not None and report_sender is None and self._echo_seen
                and self._private_standing_work() and private_sender is not None
                and not same_conversation(private_sender, sender)):
            # Standing work off Telegram (a monitor line, a scheduled prompt) can write its block just
            # before this dispatch's own: open it there; the dispatched message's echo hands it back.
            block = _Block(None, self._live_sender(private_sender))
        elif handle is not None:
            block = _Block(handle, sender)
        elif report_sender is not None:
            # A finished background task reports to the turn that launched it.
            block = _Block(None, report_sender)
        elif private_sender is not None:
            # Nobody can attribute this block (a monitor line, a scheduled prompt, a cron, a report
            # whose route was lost past a cap): FAIL PRIVATE, to the web chat when it ran a turn here.
            self._private_unattributed_seen = True
            block = _Block(None, self._live_sender(private_sender))
        else:
            block = _Block(None, self._idle_sender(idle_route))
        block.claimed_report = claimed
        self._start_turn(block)
        return block

    def _attribute_announced(self, handle: Optional[TurnHandle], sender: Any, idle_route: Any,
                             private_sender: Any, announced: List[str], scheduled: bool) -> _Block:
        """Attribution by Claude Code's own announcement ("Telegram only on proof").

        - ``started`` named our message(s): their own block. Several named (a joined turn) with
          any of them a web message: the block goes to the web only, and each Telegram message
          among them gets ``JOINED_ANSWER_NOTICE`` (a pending one completes on it). Else the
          pending message's block, or the named earlier message's conversation.
        - A scheduled prompt (``wakeup_source``): unsolicited, never takes an owed report, fails
          private.
        - Announced, but for none of our live messages (an unknown uuid, one whose block already
          came): fails private, takes no owed report.
        - Announced by nothing: a report or a monitor line. While a report is owed to Telegram
          its output is HELD; at its ``result`` it goes to Telegram only when ``origin.runId``
          names a Telegram task's owed report (that entry is used up); anything else fails
          private. With no Telegram report owed it takes the oldest owed report. Nothing owed:
          fail private.
        A pending turn never takes a block that was not announced for it.
        """
        fallback = self._live_sender(private_sender) if private_sender is not None else self._idle_sender(idle_route)
        if announced:
            with self._lock:
                named = [(uuid, self._recent_dispatches.get(uuid)) for uuid in announced
                         if uuid not in self._answered_uuids]
            named = [(uuid, named_sender) for uuid, named_sender in named if named_sender is not None]
            for uuid, _ in named:
                self._answered_uuids[uuid] = None
                while len(self._answered_uuids) > MAX_ANSWERED_UUIDS:
                    self._answered_uuids.popitem(last=False)
            if not named:
                return _Block(None, fallback)
            private_named = [named_sender for _, named_sender in named if not is_less_private(named_sender)]
            pending_named = handle is not None and any(uuid == handle.message_uuid for uuid, _ in named)
            if len(named) > 1 and private_named:
                for uuid, named_sender in named:
                    if is_less_private(named_sender):
                        self._answer_elsewhere(named_sender, handle if (handle is not None
                                                                         and uuid == handle.message_uuid) else None)
                if pending_named and not is_less_private(sender):
                    return _Block(handle, sender)
                return _Block(None, self._live_sender(private_named[-1]))
            if pending_named:
                return _Block(handle, sender)
            if named:
                return _Block(None, self._live_sender(named[-1][1]))
        if scheduled:
            return _Block(None, fallback)
        telegram_owed = any(is_less_private(self._live_sender(owed)) for _, owed in self._finished_task_senders)
        if telegram_owed and private_sender is not None:
            # It may be a Telegram task's report, or a web monitor's line or expiry notice (those can
            # come after the monitor ended): hold it until its result names what it reported.
            return _Block(None, _HeldSender(fallback))
        claimed = self._finished_task_senders.pop(0) if self._finished_task_senders else None
        if claimed is None:
            return _Block(None, fallback)
        block = _Block(None, self._live_sender(claimed[1]))
        block.claimed_report = claimed
        return block

    def _take_reported(self, event: Dict) -> Optional[Any]:
        """The conversation owed the report this result names (``origin.runId``); that entry is used up.

        A result with no ``origin`` at all (a CLI that does not write it) uses up the oldest
        Telegram entry, so the queue cannot go stale; its block still fails private.
        """
        origin = event.get("origin")
        if not isinstance(origin, dict):
            for index, (_, owed_sender) in enumerate(self._finished_task_senders):
                if is_less_private(self._live_sender(owed_sender)):
                    del self._finished_task_senders[index]
                    log("StreamPump: a held block's result names no origin; dropped the oldest Telegram report")
                    break
            return None
        run_id = origin.get("runId")
        task_id = self._run_task_ids.get(run_id) if isinstance(run_id, str) else None
        if task_id is None:
            return None
        for index, (owed_task_id, owed_sender) in enumerate(self._finished_task_senders):
            if owed_task_id == task_id:
                del self._finished_task_senders[index]
                return self._live_sender(owed_sender)
        return None

    def _release_held(self, block: _Block, target: Optional[Any] = None) -> None:
        """Replay a held block's output to ``target`` (default: fail private); it becomes the block's sender."""
        held = block.sender
        if not isinstance(held, _HeldSender):
            return
        target = target if target is not None else held.fallback
        block.sender = target
        for routes in (self._task_senders, self._finished_task_routes):
            for task_id, launcher in list(routes.items()):
                if launcher is held:
                    routes[task_id] = target
        if target is None:
            return
        for operation, argument in held.ops:
            try:
                if operation == "turn_boundary":
                    target.turn_boundary(*argument)
                elif operation == "flush":
                    target.flush()
                else:
                    getattr(target, operation)(argument)
            except Exception as replay_error:
                log("StreamPump: releasing a held block failed: %s" % type(replay_error).__name__)

    def _answer_elsewhere(self, telegram_sender: Any, handle: Optional[TurnHandle]) -> None:
        """Tell a Telegram conversation its message was answered in the web chat; complete ``handle``."""
        notice_block = _Block(handle, telegram_sender)
        self._start_turn(notice_block)
        try:
            telegram_sender.text(JOINED_ANSWER_NOTICE)
        except Exception as notice_error:
            log("StreamPump: joined-answer notice failed: %s" % type(notice_error).__name__)
        self._flush_block_sender(notice_block)
        self._end_turn(notice_block)
        if handle is None:
            return
        log("StreamPump: a Telegram message was answered with a web message; the answer stays on the web")
        handle.saw_init = True
        handle.streamed_parts.append(JOINED_ANSWER_NOTICE)
        handle.final_result = JOINED_ANSWER_NOTICE
        handle.saw_result = True
        with self._lock:
            if self._pending is handle:
                self._pending = None
                self._pending_sender = None
        handle.done.set()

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

    def _live_sender(self, sender: Any) -> Any:
        """The conversation's CURRENT sender (the registry replaces a dead one), else ``sender``."""
        sink = getattr(sender, "sink", None)
        if sink is None or getattr(sink, "conversation_key", None) is None:
            return sender
        return self._idle_sender(sink) or sender

    def _private_standing_work(self) -> bool:
        """Whether a conversation off Telegram has standing work: a running task, or an earlier block
        on this process that nobody could attribute (a monitor or a schedule writing there)."""
        if self._private_unattributed_seen:
            return True
        return any(not is_less_private(sender) for sender in self._task_senders.values())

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
            self._capture_usage_fields(event, handle)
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
        self._record_unsolicited_usage(event)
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
    def _capture_usage_fields(event: Dict, handle: TurnHandle) -> None:
        """Copy optional accounting fields from a ``result`` event onto the handle.

        Fields: ``usage`` (in/out/cache tokens), ``modelUsage`` (per-model),
        ``total_cost_usd``, ``num_turns``, ``duration_ms``. Defensive
        isinstance checks — CC event shapes drift and a missing/renamed key
        must never crash the pump thread.
        """
        usage = event.get("usage")
        if isinstance(usage, dict):
            handle.result_usage = usage
        model_usage = event.get("modelUsage")
        if isinstance(model_usage, dict):
            handle.result_model_usage = model_usage
        total_cost = event.get("total_cost_usd")
        if isinstance(total_cost, (int, float)):
            handle.result_total_cost_usd = float(total_cost)
        num_turns = event.get("num_turns")
        if isinstance(num_turns, int):
            handle.result_num_turns = num_turns
        duration_ms = event.get("duration_ms")
        if isinstance(duration_ms, int):
            handle.result_duration_ms = duration_ms

    @staticmethod
    def _record_unsolicited_usage(event: Dict) -> None:
        """Persist an unsolicited (background) turn's usage into the daily aggregate.

        - Fire-and-forget: fully wrapped so a broken usage_stats never affects
          the pump's routing. Lazy import keeps pump import-time side-effect-free.
        - Dispatched to a daemon thread — ``usage_stats.record_turn`` does a
          synchronous ``os.fsync`` inside its module-level ``_lock``; calling
          it on the pump thread would let a competing dispatch-thread
          ``record_turn`` (SSD stall) back-pressure the stdout pipe and break
          the "one reader for the process's life" invariant. See
          docs/ARCHITECTURE.md § StreamPump.
        """
        try:
            usage_snapshot = (
                event.get("usage")
                if isinstance(event.get("usage"), dict) else None
            )
            model_usage_snapshot = (
                event.get("modelUsage")
                if isinstance(event.get("modelUsage"), dict) else None
            )
            total_cost_snapshot = (
                float(event["total_cost_usd"])
                if isinstance(event.get("total_cost_usd"), (int, float))
                else None
            )
            duration_snapshot = (
                event.get("duration_ms")
                if isinstance(event.get("duration_ms"), int) else None
            )
        except Exception as capture_error:
            log(
                f"usage_stats.record_turn (unsolicited) capture failed: "
                f"{capture_error}"
            )
            return

        def _record_in_background() -> None:
            try:
                from landline.runtime import usage_stats
                usage_stats.record_turn(
                    result_usage=usage_snapshot,
                    result_model_usage=model_usage_snapshot,
                    total_cost_usd=total_cost_snapshot,
                    duration_ms=duration_snapshot,
                    dispatched=False,
                )
            except Exception as stats_error:
                log(
                    f"usage_stats.record_turn (unsolicited) failed: "
                    f"{stats_error}"
                )

        try:
            threading.Thread(
                target=_record_in_background,
                daemon=True,
                name="landline-usage-stats",
            ).start()
        except Exception as spawn_error:
            # Thread creation failed (resource exhaustion). Pump keeps going
            # — losing one unsolicited bucket update beats stalling the pipe.
            log(
                f"usage_stats.record_turn (unsolicited) thread spawn "
                f"failed: {spawn_error}"
            )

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
