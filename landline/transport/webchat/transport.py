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
- Lock state: when the core provides ``TransportContext.lock_state``, a
  change is published to the log as a lock ``notice`` (via the owner sink,
  which dedups against lock meta it already wrote): at start, then from
  ``check_health`` at most once per ``LOCK_CHECK_INTERVAL_SECONDS``.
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
from landline.transport.webchat import event_log, spool, spool_disposal
from landline.transport.webchat.inbound_items import item_from_message
from landline.transport.webchat.capabilities import (
    OWNER_CONVERSATION_ID,
    TRANSPORT_NAME,
    WEBCHAT_CAPABILITIES,
)
from landline.transport.webchat.sink import WebChatSink

POLL_THREAD_JOIN_SECONDS = 2.0
LOCK_CHECK_INTERVAL_SECONDS = 1.0


class WebChatTransport:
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
        self._sinks: Dict[str, WebChatSink] = {}
        self._listing_error_logged = False
        self._monotonic = time.monotonic
        self._last_lock_check_at: Optional[float] = None

    @property
    def is_inert(self) -> bool:
        return self._inert

    # Lifecycle

    def start(self, hooks: TransportHooks) -> None:
        """Verify the private chat dir and spool dirs, then start the poll thread."""
        self._hooks = hooks
        try:
            event_log.ensure_chat_dir(self.chat_dir)
            spool.ensure_spool_dirs(self.chat_dir)
        except Exception as setup_error:
            log("webchat: chat dir unusable (%s); web chat stays inert"
                % type(setup_error).__name__)
            self._inert = True
            return
        self._inert = False
        self._publish_lock_state()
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
                self.poll_once()
            except Exception as poll_error:
                log("webchat: spool poll failed: %s" % type(poll_error).__name__)
            self._stop_event.wait(self._poll_seconds)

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
            except FileNotFoundError:
                continue
            except spool.SpoolRejected as rejection:
                spool_disposal.reject_spool_file(self.inbound_dir, name, sensitive=rejection.sensitive)
                rejected_count += 1
                continue
            if spool.is_pause_message(message):
                # Drain can beat the poll thread to a new file while idle.
                self._signal_pause_once(name)
            with self._lock:
                self._in_flight.add(name)
            items.append(item_from_message(message))
        if rejected_count:
            log("webchat: rejected %d malformed spool file(s)" % rejected_count)
            try:
                spool_disposal.prune_rejected_dir(self.inbound_dir)
            except OSError as prune_error:
                log("webchat: pruning rejected/ failed: %s" % type(prune_error).__name__)
        if items:
            log("webchat: drained %d item(s): %s" % (
                len(items), ",".join(item.kind.value for item in items)))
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
        observe = self._context.lock_state
        if observe is None or self._inert:
            return
        self._last_lock_check_at = self._monotonic()
        try:
            lock_state = observe()
            if self.sink_for(OWNER_CONVERSATION_ID).publish_lock_state(lock_state):
                log("webchat: published lock state %s" % lock_state)
        except Exception as lock_error:
            log("webchat: lock state publish failed: %s" % type(lock_error).__name__)

    def check_health(self) -> None:
        """Restart a dead poll thread; publish lock changes at most once a second (never raises)."""
        try:
            if self._inert or self._stop_event.is_set():
                return
            last_check = self._last_lock_check_at
            if last_check is None or self._monotonic() - last_check >= LOCK_CHECK_INTERVAL_SECONDS:
                self._publish_lock_state()
            thread = self._poll_thread
            if thread is None or not thread.is_alive():
                log("webchat: spool poll thread not running, restarting it")
                self._start_poll_thread()
        except Exception as health_error:
            log("webchat: health check failed: %s" % type(health_error).__name__)
