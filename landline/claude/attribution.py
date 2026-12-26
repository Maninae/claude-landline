"""Which conversation a block of Claude output belongs to ("Telegram only on proof").

``AttributionMixin`` is mixed into ``StreamPump`` (pump thread; the lock stays on the pump). It
owns the attribution state (``_init_attribution_state``) and decides, per block: the
announcement handling (``command_lifecycle``), owed-report bookkeeping (task started /
notification, run ids), the held sender of an unannounced block, the take / give-back of owed
reports, folds of a dispatched message into a running block, and the echo-heuristics fallback
for a CLI that writes no lifecycle events. The rules and their evidence:
``docs/transport.md`` (Attribution bullet) and ``docs/ARCHITECTURE.md`` § Attribution rules.

The host provides the turn plumbing these methods call: ``_lock``, ``_pending``,
``_pending_sender``, ``_idle_route``, ``_start_turn``, ``_end_turn``, ``_flush_block_sender``,
``_bump_owned_if_pending`` and ``_idle_sender``.
"""

from collections import OrderedDict
from typing import Any, Dict, List, Optional, Set, Tuple

from landline.runtime.logging import log
from landline.claude.pump_state import (
    JOINED_ANSWER_NOTICE,
    MAX_ANNOUNCED_UUIDS,
    MAX_ANSWERED_UUIDS,
    MAX_TRACKED_SUBAGENT_TOOL_USES,
    MAX_TRACKED_TASKS,
    OwedReport,
    TASK_ID_PATTERN,
    TASK_NOTIFICATION_TAG,
    TERMINAL_TASK_STATUSES,
    TurnHandle,
    _Block,
    _HeldSender,
    is_less_private,
    replay_text,
    same_conversation,
)


class AttributionMixin:
    """Attribution state and decisions for ``StreamPump`` (pump thread only unless noted)."""

    def _init_attribution_state(self) -> None:
        """Create the attribution state; the pump calls this from ``__init__``."""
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
                self._finished_task_senders.append(OwedReport(task_id, sender, run_id if isinstance(run_id, str) else None))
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
                if launcher is not None and launcher is not block.sender and not is_less_private(launcher):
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
        if self._lifecycle_seen and isinstance(block.sender, _HeldSender):
            # A fold into a held block, or a missed announcement while a Telegram report is owed:
            # keep holding; the block's result says which (``_settle_folded_turn``).
            block.sender.folded_turn = (handle, sender)
            self._bump_owned_if_pending(handle)
            return
        if (self._lifecycle_seen and not block.saw_assistant and is_less_private(sender)
                and not is_less_private(block.sender)):
            # An echo that opens a block writing off Telegram: a Telegram message's own block (a
            # missed announcement) or a fold into a web report before its first assistant event.
            # Hold from here and decide at the result by its ``origin``.
            self._hold_for_folded_turn(block, handle, sender)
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

    def _hold_for_folded_turn(self, block: _Block, handle: TurnHandle, sender: Any) -> None:
        """Start holding an open unsolicited block for ``handle``'s folded message (pump thread).

        The private turn opened so far ends empty; a claimed report goes back to the head of
        the queue, so the result alone decides which entry is used up.
        """
        self._flush_block_sender(block)
        self._end_turn(block)
        if block.claimed_report is not None:
            self._finished_task_senders.insert(0, block.claimed_report)
            block.claimed_report = None
        held = _HeldSender(block.sender)
        held.folded_turn = (handle, sender)
        block.sender = held
        block.turn_id = None
        block.turn_ended = False
        self._start_turn(block)
        self._bump_owned_if_pending(handle)

    def _settle_folded_turn(self, block: _Block, event: Dict) -> None:
        """At the result of a held block that a dispatched message's echo arrived in: route it.

        - No ``origin``: the message's own block (a missed announcement): it answers home.
        - A report: a web message folded in answers on the web; a Telegram message folded into
          Telegram's own report (``origin.runId`` names Telegram's owed entry, nothing launched
          off Telegram folded in) answers on Telegram; anything else answers on the web and the
          Telegram turn completes on ``JOINED_ANSWER_NOTICE``. The named entry is used up.
        """
        held = block.sender
        folded_handle, folded_sender = held.folded_turn
        with self._lock:
            still_pending = self._pending is folded_handle
        has_origin = isinstance(event.get("origin"), dict)
        reported_owner = self._take_reported(event) if has_origin else None
        if held.folded_private or held.overflowed:
            reported_owner = None   # an overflowed block already went private: never Telegram
        if not still_pending:
            self._release_held(block, reported_owner)
            return
        if held.overflowed and is_less_private(folded_sender):
            self._release_held(block)
            self._answer_elsewhere(folded_sender, folded_handle)
            return
        if not has_origin:
            target = folded_sender                       # its own block
        elif not is_less_private(folded_sender):
            target = folded_sender                       # a web message: the block answers on the web
        elif reported_owner is not None and is_less_private(reported_owner):
            target = folded_sender                       # Telegram's message in Telegram's own report
        else:
            self._release_held(block)
            self._answer_elsewhere(folded_sender, folded_handle)
            return
        streamed = "".join(held.text_parts)
        self._release_held(block, target)
        block.handle = folded_handle
        block.adopted = True
        folded_handle.saw_init = True
        if streamed:
            folded_handle.streamed_parts.append(streamed)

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
        if not isinstance(run_id, str) or not run_id:
            return None
        for index, owed in enumerate(self._finished_task_senders):
            if getattr(owed, "run_id", None) == run_id:   # the exact run (a task id can have two)
                del self._finished_task_senders[index]
                return self._live_sender(owed[1])
        task_id = self._run_task_ids.get(run_id)
        if task_id is None:
            return None
        for index, owed in enumerate(self._finished_task_senders):
            if owed[0] == task_id and getattr(owed, "run_id", None) is None:   # fallback: no run recorded
                del self._finished_task_senders[index]
                return self._live_sender(owed[1])
        return None

    def _release_held(self, block: _Block, target: Optional[Any] = None) -> None:
        """Replay a held block's output to ``target`` (default: fail private); it becomes the block's sender."""
        held = block.sender
        if not isinstance(held, _HeldSender):
            return
        target = target if target is not None and not held.overflowed else held.fallback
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
