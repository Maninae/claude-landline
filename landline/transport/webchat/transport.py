"""``WebChatTransport``: the web chat backend behind ``landline.transport.base.Transport``.

Inbound is a file spool the web app writes into ``<chat_dir>/inbound/``
(``spool.py``); outbound is the chat event log (``sink.py``). One owner, one
conversation (``"owner"``).

- A poll thread lists the spool every ``poll_ms``. A new pause file (or a
  ``/pause`` text) calls ``hooks.request_pause`` once per file; any new file
  then calls ``hooks.wake`` (wake after the file is in place).
- ``drain`` reads the spool itself, oldest first by filename, skipping files
  already handed out and not yet committed or released. Malformed files move
  to ``inbound/rejected/``; only a count is logged.
- ``commit_item`` unlinks the file and fsyncs the dir (durable).
- Fail closed, never fatal: if the chat dir cannot be set up or is not private,
  ``start`` logs once and the transport stays inert (``drain`` returns []),
  so Telegram and the daemon keep running.
- Lock state: when the core provides ``TransportContext.lock_state`` (a
  read-only, any-thread call), a change is published to the log as a lock
  ``notice`` through the owner sink: at start, then from the poll thread at
  most once per ``LOCK_CHECK_INTERVAL_SECONDS``, so an unlock or relock shows
  within ~1 s even while the main loop is busy in a Claude turn. This is the
  ONLY writer of lock state; no sink infers it from message text.
- At start, any turn the log still shows open (a stop mid-turn) is closed
  with a ``turn_end`` carrying ``meta.reason = "restart"``.
- Privacy: ``drain`` checks the chat dir and spool dirs before reading, and
  the poll thread re-checks every ``PRIVACY_RECHECK_SECONDS``. Only a real
  refusal (mode, owner, symlink) makes the transport inert; other errors are
  retried on the next tick. While inert the poll thread keeps re-checking
  every ``INERT_RECHECK_SECONDS`` and recovers when the dirs are private
  again. Going inert publishes "locked" (best effort) and tells the owner
  once per episode (``TransportHooks.notify_owner``).
- ``drain`` contains every per-file failure: a file it cannot judge is
  rejected, never raised.
- Logs carry counts, kinds and item ids only, never text or passphrases.

Python 3.9, stdlib only.
"""

import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Set

from landline.runtime.logging import log
from landline.transport.base import (
    InboundItem,
    MediaRef,
    TransportContext,
    TransportHooks,
)
from landline.transport.webchat import event_log, spool, spool_disposal, upkeep
from landline.transport.webchat.inbound_items import item_from_message
from landline.transport.webchat.privacy_lifecycle import (  # noqa: F401 (re-exported constants)
    PRIVACY_RECHECK_SECONDS,
    RESTART_TURN_END_REASON,
    PrivacyLifecycleMixin,
)
from landline.transport.webchat.capabilities import (
    OWNER_CONVERSATION_ID,
    TRANSPORT_NAME,
    WEBCHAT_CAPABILITIES,
)
from landline.transport.webchat.sink import WebChatSink

POLL_THREAD_JOIN_SECONDS = 2.0
LOCK_CHECK_INTERVAL_SECONDS = 1.0


class WebChatTransport(PrivacyLifecycleMixin):
    """The web chat as a Landline transport.

    Args:
        context: shared core state (unused: the spool itself is the cursor).
        chat_dir: the private chat dir shared with the web app.
        poll_ms: spool poll cadence for the /pause fast path and wake-ups.
    """

    name = TRANSPORT_NAME
    capabilities = WEBCHAT_CAPABILITIES

    def __init__(self, context: TransportContext, chat_dir: Path, poll_ms: int) -> None:
        self._context = context
        self.chat_dir = Path(chat_dir)
        self.inbound_dir = self.chat_dir / spool.INBOUND_DIRNAME
        self._poll_seconds = poll_ms / 1000.0
        self._hooks: Optional[TransportHooks] = None
        self._inert = True
        self._stop_event = threading.Event()
        self._poll_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._in_flight: Set[str] = set()       # filenames handed out by drain()
        self._seen_by_poller: Set[str] = set()  # filenames the poll thread already woke for
        self._pause_signaled: Set[str] = set()  # pause files that already called request_pause
        # The owner sink exists up front: the poll thread and the main loop both use it.
        self._sinks: Dict[str, WebChatSink] = {
            OWNER_CONVERSATION_ID: WebChatSink(self.chat_dir, OWNER_CONVERSATION_ID),
        }
        self._sinks_lock = threading.Lock()
        self._listing_error_logged = False
        self._monotonic = time.monotonic
        self._last_lock_check_at: Optional[float] = None
        self._last_privacy_check_at: Optional[float] = None
        self._inert_lock = threading.Lock()
        self._inert_notified = False
        self._privacy_error_streak = False
        self._open_turns_repaired = False

    @property
    def is_inert(self) -> bool:
        return self._inert

    # Lifecycle

    def start(self, hooks: TransportHooks) -> None:
        """Create/verify the private dirs, then start the poll thread (always, even inert).

        Never raises and never takes the daemon down: a dir that is not
        private yet leaves the transport inert, and the poll thread keeps
        re-checking and recovers on its own.
        """
        self._hooks = hooks
        upkeep.precreate_private_dir(self.chat_dir)
        self._last_privacy_check_at = self._monotonic()
        status = self._checked_privacy()
        if status == upkeep.PRIVACY_OK:
            self._become_active()
        elif status == upkeep.PRIVACY_REFUSED:
            self._go_inert()
        else:
            self._inert = True   # transient: the first poll tick retries
            log("webchat: chat dir not ready yet; retrying")
        self._start_poll_thread()
        log("webchat: spool poller started")

    def _start_poll_thread(self) -> None:
        self._poll_thread = threading.Thread(
            target=self._poll_loop, daemon=True, name="landline-webchat-poll",
        )
        self._poll_thread.start()

    def signal_stop(self) -> None:
        self._stop_event.set()

    def stop(self) -> None:
        self._stop_event.set()
        thread = self._poll_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=POLL_THREAD_JOIN_SECONDS)

    # Poll thread (pause fast path + wake)

    def _poll_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.poll_tick()
            except Exception as tick_error:
                log("webchat: poll tick failed: %s" % type(tick_error).__name__)
            self._stop_event.wait(self._poll_seconds)

    def poll_tick(self) -> None:
        """One poll-thread round: privacy check, lock publish, spool scan (never raises)."""
        now = self._monotonic()
        if not self._privacy_tick(now):
            return
        if self._last_lock_check_at is None or now - self._last_lock_check_at >= LOCK_CHECK_INTERVAL_SECONDS:
            self._publish_lock_state()
        try:
            self.poll_once()
        except Exception as poll_error:
            log("webchat: spool poll failed: %s" % type(poll_error).__name__)

    def poll_once(self) -> None:
        """One spool scan: request a pause per new pause file, then wake once for new files."""
        names = spool.list_spool_names(self.inbound_dir)
        present = set(names)
        with self._lock:
            new_names = [name for name in names if name not in self._seen_by_poller]
            self._seen_by_poller = (self._seen_by_poller & present) | set(new_names)
        if not new_names or self._hooks is None:
            return
        for name in new_names:
            try:
                message = spool.read_spool_file(self.inbound_dir, name)
            except (spool.SpoolRejected, OSError):
                continue  # drain() rejects it; nothing to fast-path
            if spool.is_pause_message(message):
                self._signal_pause_once(name)
        self._hooks.wake()

    def _signal_pause_once(self, filename: str) -> None:
        """``request_pause`` at most once per spool file (poll thread or drain, whichever first)."""
        with self._lock:
            if filename in self._pause_signaled:
                return
            self._pause_signaled.add(filename)
        if self._hooks is not None:
            self._hooks.request_pause(TRANSPORT_NAME)
            log("webchat: /pause detected, requesting interrupt")

    # Inbound (main loop)

    def drain(self) -> List[InboundItem]:
        """Hand out every spooled file not already in flight, oldest first."""
        if self._inert:
            return []
        status = upkeep.check_privacy(self.chat_dir, log_errors=False)
        if status != upkeep.PRIVACY_OK:
            # Read nothing now; the poll thread confirms (and goes inert) on its next tick.
            self._last_privacy_check_at = None
            return []
        try:
            names = spool.list_spool_names(self.inbound_dir)
        except OSError as listing_error:
            if not self._listing_error_logged:
                self._listing_error_logged = True
                log("webchat: cannot list spool: %s" % type(listing_error).__name__)
            return []
        self._listing_error_logged = False
        items: List[InboundItem] = []
        rejected_count = 0
        for name in names:
            with self._lock:
                if name in self._in_flight:
                    continue
            try:
                message = spool.read_spool_file(self.inbound_dir, name)
                item = item_from_message(message)
            except FileNotFoundError:
                continue
            except Exception as rejection:
                reason = rejection.args[0] if isinstance(rejection, spool.SpoolRejected) else "unreadable"
                try:
                    spool_disposal.reject_spool_file(self.inbound_dir, name, reason)
                except Exception as reject_error:
                    log("webchat: could not reject a spool file: %s" % type(reject_error).__name__)
                rejected_count += 1
                continue
            if spool.is_pause_message(message):
                # Drain can beat the poll thread to a new file while idle.
                self._signal_pause_once(name)
            with self._lock:
                self._in_flight.add(name)
            items.append(item)
        if rejected_count:
            log("webchat: rejected %d malformed spool file(s)" % rejected_count)
            try:
                spool_disposal.prune_rejected_dir(self.inbound_dir)
            except OSError as prune_error:
                log("webchat: pruning rejected/ failed: %s" % type(prune_error).__name__)
        if items:
            kind_counts: Dict[str, int] = {}
            for item in items:
                kind_counts[item.kind.value] = kind_counts.get(item.kind.value, 0) + 1
            log("webchat: drained %d item(s): %s" % (len(items), ", ".join(
                "%s=%d" % (kind, count) for kind, count in sorted(kind_counts.items()))))
        return items

    def has_pending(self) -> bool:
        """True when the spool holds a file not yet handed out."""
        if self._inert:
            return False
        try:
            names = spool.list_spool_names(self.inbound_dir)
        except OSError:
            return False
        with self._lock:
            return any(name not in self._in_flight for name in names)

    def commit_item(self, item: InboundItem) -> None:
        """Unlink the item's file durably; it is never redelivered after this.

        - Raises only if the unlink itself fails; once the file is gone, an
          fsync failure is logged by class name and swallowed.
        """
        filename = item.item_id + spool.SPOOL_FILE_SUFFIX
        spool_disposal.unlink_spool_file(self.inbound_dir, filename)
        try:
            spool_disposal.fsync_dir(self.inbound_dir)
        except Exception as fsync_error:
            log("webchat: spool dir fsync failed after commit: %s" % type(fsync_error).__name__)
        with self._lock:
            self._in_flight.discard(filename)
            self._pause_signaled.discard(filename)

    def release_items(self, items: Sequence[InboundItem]) -> None:
        """Forget in-flight files so the next ``drain`` hands them out again."""
        with self._lock:
            for item in items:
                self._in_flight.discard(item.item_id + spool.SPOOL_FILE_SUFFIX)

    def fetch_media(
        self,
        media: MediaRef,
        dest_filename: str,
        target_dir: Optional[Path] = None,
        size_cap: Optional[int] = None,
    ) -> Optional[str]:
        """No inbound media in Phase 2."""
        return None

    # Outbound

    def sink_for(self, conversation_id: str) -> WebChatSink:
        with self._sinks_lock:
            sink = self._sinks.get(conversation_id)
            if sink is None:
                sink = WebChatSink(self.chat_dir, conversation_id)
                self._sinks[conversation_id] = sink
            return sink

    def owner_conversation_id(self) -> str:
        return OWNER_CONVERSATION_ID

    # Health

    def _publish_lock_state(self) -> None:
        """Publish the core's lock state if it changed (never raises)."""
        if self._context.lock_state is None or self._inert:
            return
        self._last_lock_check_at = self._monotonic()
        upkeep.publish_lock_state(self.sink_for(OWNER_CONVERSATION_ID), self._context.lock_state)

    def check_health(self) -> None:
        """Restart a dead poll thread (it owns lock publishing and privacy re-checks, inert
        or not); never raises."""
        try:
            if self._stop_event.is_set() or self._hooks is None:
                return
            thread = self._poll_thread
            if thread is None or not thread.is_alive():
                log("webchat: spool poll thread not running, restarting it")
                self._start_poll_thread()
        except Exception as health_error:
            log("webchat: health check failed: %s" % type(health_error).__name__)
