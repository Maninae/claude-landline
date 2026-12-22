"""``LandlineDaemon``: the coordinator that wires transports to the Claude core.

- Owns all state: the persisted state dict, the lock, the command router, the
  dispatcher, the /pause flag, the per-batch trackers, and the transports.
- Never imports a messaging backend. Transports come from
  ``transport_factory(context)``; inbound arrives as ``InboundItem``s, output
  leaves through ``Sink``s.
- Sibling modules take the daemon as their first arg: ``batch.py`` (per-batch
  pipeline), ``restart.py`` (restart continuation).
- The host API below (``_sink_for_item``, ``_commit_item``, ``_fetch_media``,
  ``_check_lock_gate``, ``_inject_and_dispatch``, ``_ack``) is what the media
  handlers in ``landline.media`` call.
- Daemon-initiated output (overflow, internal error, restart continuation,
  a stranded /pause with no item) goes to the primary transport's owner
  conversation.
"""

import signal
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from landline import config
from landline.claude.dispatch import ClaudeDispatcher, ClaudeStreamResult
from landline.claude.pause_flag import PauseFlag
from landline.config import (
    COALESCENCE_WINDOW_SECONDS,
    INJECT_QUEUE_DIR,
    MAX_QUEUED_UPDATES,
    STARTUP_DELAY,
)
from landline.media.cache import MediaCacheSweeper, sweep_media_caches
from landline.orchestrator import batch
from landline.orchestrator import item_isolation
from landline.orchestrator import restart
from landline import claude as claude_facade
from landline.runtime import notifications
from landline.runtime.commands import CommandRouter
from landline.runtime.lock import LockManager
from landline.runtime.logging import log
from landline.runtime.state import load_state, save_state
from landline.transport.base import (
    AckState,
    InboundItem,
    MediaRef,
    Sink,
    Transport,
    TransportContext,
    TransportHooks,
)

# Upper bound on one idle main-loop wait; transports wake it sooner.
WAKE_WAIT_SECONDS = 1.0

# Re-exported: the one notice a dead-lettered (poison) item earns.
DEAD_LETTER_NOTICE = item_isolation.DEAD_LETTER_NOTICE
# Longest exception text a log line may carry.
MAX_LOGGED_ERROR_CHARS = 200


def _reset_persistent_claude_for_new() -> None:
    """Kill the live PersistentClaude subprocess and clear its session id.

    Wired into ``CommandRouter`` as ``reset_claude_fn`` for ``/new``.

    - Goes through the ``landline.claude`` facade (the test patch surface),
      mirroring the lazy import the dispatcher uses.
    - Kill FIRST, then clear the session id: a dead proc with a stale id is
      safer than a new (nil) session while the old subprocess still drains.
    """
    from landline.claude import _get_persistent_claude
    persistent_claude = _get_persistent_claude()
    try:
        persistent_claude.kill()
    finally:
        # Clear even if kill() raised; the next ensure_alive respawns.
        persistent_claude.clear_session()


class LandlineDaemon:
    """Routes owner messages from N transports to one persistent Claude session.

    Args:
        run_claude_fn: the streaming Claude runner (``run_claude_streaming``).
        shutdown_hook: drained on SIGTERM/SIGINT.
        failure_tracker: Claude failure/backoff tracker.
        transport_factory: ``(TransportContext) -> Sequence[Transport]``;
            called once here, so a backend's fatal config check fires at construction.
        primary_transport: name of the transport whose owner conversation
            receives daemon-initiated output; defaults to ``config.PRIMARY_TRANSPORT``.

    Raises:
        ValueError: no transports, duplicate names, or an unknown primary.
    """

    def __init__(
        self,
        run_claude_fn: Callable[..., ClaudeStreamResult],
        shutdown_hook: Any,
        failure_tracker: Any,
        transport_factory: Callable[[TransportContext], Sequence[Transport]],
        primary_transport: Optional[str] = None,
    ) -> None:
        self.state: Dict[str, Any] = load_state()
        self.running = True
        self._shutdown_hook = shutdown_hook
        self._wake_event = threading.Event()

        self._lock_manager = LockManager(persist_state_fn=self._persist_state)
        self._lock_manager.restore_from_state(self.state)
        self._command_router = CommandRouter(
            state=self.state,
            lock_manager=self._lock_manager,
            persist_state_fn=self._persist_state,
            reset_claude_fn=_reset_persistent_claude_for_new,
        )
        self._failure_tracker = failure_tracker
        self._media_cache_sweeper: Optional[MediaCacheSweeper] = None

        # /pause flag: set only through the transports' request_pause hook;
        # cleared ONLY by ``_finalize_response`` on ``result.interrupted`` OR by
        # ``batch.handle_pause_items`` when no dispatch is pending. NEVER at
        # ``_invoke_claude_call`` entry (races the watchdog).
        self._pause_requested = PauseFlag()
        self._deferred_pause_items: List[InboundItem] = []

        # Per-batch trackers, set up and cleared by ``batch.process_item_batch``.
        self._batch_acked_items: Optional[List[InboundItem]] = None
        self._batch_locked_help_conversations: Optional[Set[str]] = None
        self._batch_pause_was_deferred = False
        self._batch_dispatch_attempted = False
        self._batch_pause_notify_sink: Optional[Sink] = None
        # (transport, item_id) committed during the current main-loop batch;
        # the batch-error path releases every item NOT in here.
        self._batch_committed_keys: Optional[Set[Tuple[str, str]]] = None

        self._dispatcher = ClaudeDispatcher(
            state=self.state,
            failure_tracker=failure_tracker,
            shutdown_hook=shutdown_hook,
            run_claude_fn=run_claude_fn,
            pause_flag=self._pause_requested,
            clear_pause_fn=self._pause_requested.clear,
        )

        context = TransportContext(
            state=self.state,
            persist_state=self._persist_state,
            lock_state=self._observed_lock_state,
        )
        self._transports: "OrderedDict[str, Transport]" = OrderedDict()
        for transport in transport_factory(context):
            if transport.name in self._transports:
                raise ValueError("duplicate transport %r" % transport.name)
            self._transports[transport.name] = transport
        if not self._transports:
            raise ValueError("at least one transport is required")
        primary_name = primary_transport or config.PRIMARY_TRANSPORT
        if primary_name not in self._transports:
            raise ValueError("primary transport %r is not configured" % primary_name)
        self._primary_transport = self._transports[primary_name]

        signal.signal(signal.SIGTERM, self._shutdown)
        signal.signal(signal.SIGINT, self._shutdown)

    # State + lifecycle

    def _persist_state(self, state: Optional[Dict[str, Any]] = None) -> None:
        """Write the state file (looked up at call time so tests can patch ``save_state``)."""
        save_state(self.state if state is None else state)

    def _shutdown(self, signum: int, frame: Any) -> None:
        log(f"Shutdown signal received ({signum})")
        self._shutdown_hook.drain_for_shutdown()
        for transport in self._transports.values():
            transport.signal_stop()
        if self._media_cache_sweeper is not None:
            self._media_cache_sweeper.stop()
        self.running = False
        # Stop the dispatcher so its stale-session retry guard doesn't fire a
        # fresh-session retry during shutdown and overwrite the persisted session_id.
        if self._dispatcher is not None:
            self._dispatcher.running = False
        self._wake_event.set()

    def _wake(self) -> None:
        """Transport hook: inbound is queued; end the main loop's idle wait."""
        self._wake_event.set()

    def _observed_lock_state(self) -> str:
        """``TransportContext.lock_state`` hook: "locked" / "unlocked", expiry applied.

        Read-only and safe from any thread (a transport's own poll thread calls it).
        """
        return self._lock_manager.effective_lock_state()

    def _notify_owner(self, transport_name: str, text: str) -> None:
        """Transport hook (any thread, never raises): a transport's health notice for the owner.

        - Goes to the primary transport's owner conversation, ordered behind
          any draining bubbles when a sender exists, else sent directly.
        - When the reporting transport IS the primary, or the send fails, it
          becomes an out-of-band health alert.
        """
        try:
            if transport_name != self._primary_transport.name:
                sink = self._owner_sink()
                if claude_facade.try_enqueue_chat_notice(sink, notice=text):
                    return
                sink.send_notice(text)
                return
        except Exception as notify_error:
            log(f"Owner notice from {transport_name} failed: {type(notify_error).__name__}")
        try:
            notifications.send_health_alert(subject=f"{transport_name}-health", body=text)
        except Exception as alert_error:
            log(f"Health alert from {transport_name} failed: {type(alert_error).__name__}")

    def _request_pause(self, transport_name: str) -> None:
        """Transport hook (any thread, O(1)): an owner-verified /pause arrived."""
        self._pause_requested.request_pause()

    # Host API (used by batch.py, restart.py and the media handlers)

    def _transport_for(self, item: InboundItem) -> Transport:
        return self._transports[item.transport_name]

    def _sink_for_item(self, item: InboundItem) -> Sink:
        """The sink that answers ``item``'s conversation."""
        return self._transport_for(item).sink_for(item.conversation_id)

    def _owner_sink(self) -> Sink:
        """The primary transport's owner conversation (daemon-initiated output)."""
        primary = self._primary_transport
        return primary.sink_for(primary.owner_conversation_id())

    def _commit_item(self, item: InboundItem) -> None:
        """Durably mark ``item`` processed and record it on the batch tracker."""
        self._transport_for(item).commit_item(item)
        # Recorded only once the commit returned: a failed commit stays retryable.
        if self._batch_committed_keys is not None:
            self._batch_committed_keys.add((item.transport_name, item.item_id))

    def _fetch_media(
        self,
        item: InboundItem,
        media_ref: MediaRef,
        dest_filename: str,
        target_dir: Optional[Path] = None,
        size_cap: Optional[int] = None,
    ) -> Optional[str]:
        """Fetch one attachment of ``item``; call only AFTER the lock gate passed."""
        return self._transport_for(item).fetch_media(
            media_ref, dest_filename, target_dir=target_dir, size_cap=size_cap,
        )

    def _check_lock_gate(self, items: List[InboundItem]) -> bool:
        """True if locked (LOCKED_HELP sent once per conversation, items committed)."""
        return batch.check_lock_gate(self, items)

    def _inject_and_dispatch(
        self, text: str, items: List[InboundItem], sink: Optional[Sink] = None,
    ) -> None:
        """Prepend the inject queue, dispatch to Claude, commit ``items``."""
        batch.inject_and_dispatch(self, text, items, sink=sink)

    def _ack(self, items: Sequence[InboundItem], state: AckState) -> None:
        """Set ``state`` on every item's receipt, one ``Sink.ack`` per conversation."""
        refs_by_key: "OrderedDict[str, Tuple[Sink, List[str]]]" = OrderedDict()
        for item in items:
            if item.ack_ref is None:
                continue
            sink = self._sink_for_item(item)
            refs_by_key.setdefault(sink.conversation_key, (sink, []))[1].append(item.ack_ref)
        for sink, refs in refs_by_key.values():
            sink.ack(refs, state)

    def _process_item_batch(self, items: List[InboundItem]) -> None:
        """Classify and process one batch (see ``batch.process_item_batch``)."""
        batch.process_item_batch(self, items)

    def _handle_restart_continuation(self) -> None:
        restart.handle_restart_continuation(self)

    # Main loop

    def _drain_all(self) -> List[InboundItem]:
        """Drain every transport; one transport raising never crashes the loop or starves the rest."""
        items: List[InboundItem] = []
        for transport in self._transports.values():
            try:
                items.extend(transport.drain())
            except Exception as drain_error:
                log(f"Transport {transport.name} drain failed: {drain_error}")
        return items

    def _check_transport_health(self) -> None:
        """Run every transport's health check; a raise is logged, never fatal."""
        for transport in self._transports.values():
            try:
                transport.check_health()
            except Exception as health_error:
                log(f"Transport {transport.name} health check failed: {health_error}")

    def _apply_overflow_cap(self, items: List[InboundItem]) -> List[InboundItem]:
        """Keep the first ``MAX_QUEUED_UPDATES`` items; notify, then commit the rest.

        - One budget across every kind and transport, so photo spam can't
          bypass it. Counts items only: transport-local skips are consumed
          during drain and never use the budget.
        - The notice goes to the owner conversation AND to every other
          conversation that lost items (each transport's own owner), never to
          a stranger (drained items are owner-verified).
        - The owner notice is sent BEFORE committing the dropped items; if it
          fails nothing is committed. Other conversations' notices are best effort.
        """
        if len(items) <= MAX_QUEUED_UPDATES:
            return items
        dropped = items[MAX_QUEUED_UPDATES:]
        notice = (
            f"(Received {len(items)} messages while busy — "
            f"processing the first {MAX_QUEUED_UPDATES}, "
            f"dropped {len(dropped)}.)"
        )
        owner_sink = self._owner_sink()
        try:
            owner_sink.send_text(notice)
        except Exception as overflow_notify_error:
            log(
                f"CRITICAL: Failed to send overflow notice — leaving {len(dropped)} "
                f"dropped updates un-advanced for re-delivery: "
                f"{type(overflow_notify_error).__name__}: "
                f"{str(overflow_notify_error)[:MAX_LOGGED_ERROR_CHARS]}"
            )
            return items[:MAX_QUEUED_UPDATES]
        notified_keys = {owner_sink.conversation_key}
        for dropped_item in dropped:
            sink = self._sink_for_item(dropped_item)
            if sink.conversation_key in notified_keys:
                continue
            notified_keys.add(sink.conversation_key)
            try:
                sink.send_text(notice)
            except Exception as notify_error:
                log(f"Overflow notice to {dropped_item.transport_name} failed: "
                    f"{type(notify_error).__name__}")
        for dropped_item in dropped:
            try:
                self._commit_item(dropped_item)
            except Exception as commit_error:
                log(f"Overflow commit failed for {dropped_item.transport_name}:"
                    f"{dropped_item.item_id}: {type(commit_error).__name__}")
        return items[:MAX_QUEUED_UPDATES]

    def _run_one_batch(self, items: List[InboundItem]) -> None:
        """Process ``items`` with per-item failure isolation (see ``item_isolation``).

        - Never bulk-commit on error: committed items already committed
          themselves; the rest are settled one at a time in arrival order
          (retried alone, dead-lettered after ``MAX_ITEM_ATTEMPTS`` with one
          notice to their own conversation), so a poison item never blocks
          the others and no later item commits past an unsettled one.
        """
        item_isolation.run_one_batch(self, items)

    def run(self) -> None:
        log("Telegram daemon starting (streaming mode)")
        log(f"Session: {self.state.get('session_id') or 'none'}")
        log(f"Lock state: {self._lock_manager.lock_state_label}")
        # Per-profile queue path, so several daemons on one Mac are tellable apart.
        log(f"Inject queue: {INJECT_QUEUE_DIR}")
        time.sleep(STARTUP_DELAY)

        # Sweep before ANY handler runs so it can never race a turn reading a
        # cached file; the background sweeper keeps caches trimmed after that.
        sweep_media_caches()
        self._media_cache_sweeper = MediaCacheSweeper()
        self._media_cache_sweeper.start()

        hooks = TransportHooks(
            wake=self._wake,
            request_pause=self._request_pause,
            notify_owner=self._notify_owner,
        )
        try:
            # Transports start BEFORE the restart continuation so a /pause sent
            # during it reaches the pause flag; the loop itself waits for it.
            for transport in self._transports.values():
                transport.start(hooks)
            self._handle_restart_continuation()
            while self.running:
                self._wake_event.wait(WAKE_WAIT_SECONDS)
                self._wake_event.clear()
                self._check_transport_health()
                items = self._drain_all()
                if not items:
                    continue
                if any(transport.has_pending() for transport in self._transports.values()):
                    time.sleep(COALESCENCE_WINDOW_SECONDS)
                    items.extend(self._drain_all())
                items = self._apply_overflow_cap(items)
                self._run_one_batch(items)
                # Checkpoint non-cursor state (session_id, lock fields); commits
                # persist on their own.
                self._persist_state()
        finally:
            for transport in self._transports.values():
                transport.stop()
            if self._media_cache_sweeper is not None:
                self._media_cache_sweeper.stop()
            self._persist_state()
            log("Telegram daemon stopped")
