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
- ``commit_item`` unlinks the file and fsyncs the dir (durable). A ``media``
  file makes one item per attachment and is unlinked only once every item
  from it is committed (``media_commits``); a release redelivers only the
  uncommitted ones.
- ``fetch_media`` copies (never moves) an uploaded file out of the web app's
  ``<chat_dir>/media/`` into the core's cache (``media_files``).
- Fail closed, never fatal: if the chat dir cannot be set up or is not private,
  ``start`` logs once and the transport stays inert (``drain`` returns []),
  so Telegram and the daemon keep running.
- Lock state: when the core provides ``TransportContext.lock_state`` (a
  read-only, any-thread call), a change is published to the log as a lock
  ``notice`` through the owner sink: at start, then from the poll thread at
  most once per ``LOCK_CHECK_INTERVAL_SECONDS``, so an unlock or relock shows
  within ~1 s even while the main loop is busy in a Claude turn. This is the
  ONLY writer of lock state; no sink infers it from message text.
- At start (and on every recovery: ``"recovered"``), any turn the log still
  shows open is closed with a ``turn_end`` carrying ``meta.reason =
  "restart"``. ``stop`` ends the live turn, clears open receipts, flushes
  the sinks' writers (bounded) and saves what did not land to the outbox,
  replayed at the next start (``output_lifecycle``, ``pending_writes``).
- A stale ``unlock`` file is rejected with one notice to type it again.
- Privacy: ``drain`` checks the chat dir and spool dirs before reading, and
  the poll thread re-checks every ``PRIVACY_RECHECK_SECONDS``. A real
  refusal (mode, owner, symlink) makes the transport inert; other errors are
  retried on the next tick, and a long streak of them goes inert too. While
  inert the poll thread keeps re-checking every ``INERT_RECHECK_SECONDS`` and
  recovers when the dirs are private again. Going inert publishes "locked"
  (best effort) and tells the owner at most once per episode and per
  cool-down (``TransportHooks.notify_owner``).
- ``drain`` contains every per-file failure: a file it cannot judge is
  rejected, never raised.
- ``build_mirror("telegram")`` returns the ``TelegramMirror`` that copies
  Telegram traffic into this log (one way; see ``telegram_mirror``).
- Logs carry counts, kinds and item ids only, never text or passphrases.

Python 3.9, stdlib only.
"""

import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Set

from landline.config import TELEGRAM_IMAGE_DIR
from landline.runtime.logging import log
from landline.transport.base import (
    InboundItem,
    NoticeLevel,
    MediaRef,
    TransportContext,
    TransportHooks,
)
from landline.transport.webchat import (
    drain_scan,
    media_files,
    media_layout,
    spool,
    spool_disposal,
    upkeep,
)
from landline.transport.webchat.media_commits import MultiItemCommits, spool_filename_for_item
from landline.transport.webchat.output_lifecycle import OutputLifecycleMixin
from landline.transport.webchat.privacy_lifecycle import (  # noqa: F401 (re-exported constants)
    INERT_OWNER_NOTICE,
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
from landline.transport.webchat.telegram_mirror import TelegramMirror

POLL_THREAD_JOIN_SECONDS = 2.0
LOCK_CHECK_INTERVAL_SECONDS = 1.0
STALE_UNLOCK_NOTICE = "(That unlock request was too old and was ignored. Please type the passphrase again.)"


class WebChatTransport(PrivacyLifecycleMixin, OutputLifecycleMixin):
    """The web chat as a Landline transport.

    Args:
        context: shared core state (unused: the spool itself is the cursor).
        chat_dir: the private chat dir shared with the web app.
        poll_ms: spool poll cadence for the /pause fast path and wake-ups.
    """

    name = TRANSPORT_NAME
    capabilities = WEBCHAT_CAPABILITIES
    # Read by the core video handler: web videos are fetched up to their store cap.
    max_video_fetch_bytes = media_layout.MEDIA_SIZE_CAPS[media_layout.KIND_VIDEO]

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
        self._privacy_error_count = 0
        self._last_inert_notice_at: Optional[float] = None
        self._open_turns_repaired = False
        self._owner_notice_thread: Optional[threading.Thread] = None
        self._inert_notice_pending: Optional[str] = None
        self._outbox_replayed = False
        self._outbox_retry_at: Optional[float] = None
        self._outbox_retry_failures = 0
        self._writer_stuck_notified = False
        self._last_writer_stuck_notice_at: Optional[float] = None
        self._reject_throttle = drain_scan.RejectRetryThrottle()
        self._multi_item_commits = MultiItemCommits(self.inbound_dir)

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
            self._go_inert(INERT_OWNER_NOTICE, notify_in_thread=True)
            self._purge_unlock_files()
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
        """Join the poll thread, then settle queued output (``OutputLifecycleMixin._stop_output``)."""
        self._stop_event.set()
        thread = self._poll_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=POLL_THREAD_JOIN_SECONDS)
        self._stop_output()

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
        self._writer_health_tick()
        self._outbox_retry_tick()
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
        self._multi_item_commits.forget_missing(names)
        found, pause_names, stale_unlocks = drain_scan.scan_spool_files(
            self.inbound_dir, names, self._is_in_flight, self._reject_throttle,
            document_name_lookup=self._document_name,
            register_media_file=self._multi_item_commits.register,
            finish_committed_file=self._finish_committed_file)
        if self._reject_throttle.first_stale_unlock_notice(stale_unlocks):
            self.sink_for(OWNER_CONVERSATION_ID).send_notice(STALE_UNLOCK_NOTICE, NoticeLevel.WARNING)
        for name in pause_names:
            self._signal_pause_once(name)   # drain can beat the poll thread to a new file
        with self._lock:
            self._in_flight.update(name for name, _ in found)
        return [item for _, item in found]

    def _document_name(self, media_id: str, ext: str) -> Optional[str]:
        return media_files.read_document_name(self.chat_dir, media_id, ext)

    def _is_in_flight(self, name: str) -> bool:
        with self._lock:
            return name in self._in_flight

    def has_pending(self) -> bool:
        """True when the spool holds a file not yet handed out."""
        if self._inert:
            return False
        try:
            names = spool.list_spool_names(self.inbound_dir)
        except OSError:
            return False
        with self._lock:
            waiting = [name for name in names if name not in self._in_flight]
        return any(not self._multi_item_commits.is_fully_committed(name) for name in waiting)

    def commit_item(self, item: InboundItem) -> None:
        """Unlink the item's file durably; it is never redelivered after this.

        - Raises only if the unlink itself fails; once the file is gone, an
          fsync failure is logged by class name and swallowed.
        - An item of a multi-item ``media`` file only records its commit
          until the last one; that one unlinks the file.
        """
        filename = spool_filename_for_item(item.item_id)
        if not self._multi_item_commits.record_commit(item.item_id):
            return
        spool_disposal.unlink_spool_file(self.inbound_dir, filename)
        try:
            spool_disposal.fsync_dir(self.inbound_dir)
        except Exception as fsync_error:
            log("webchat: spool dir fsync failed after commit: %s" % type(fsync_error).__name__)
        self._multi_item_commits.forget(filename)
        with self._lock:
            self._in_flight.discard(filename)
            self._pause_signaled.discard(filename)

    def _finish_committed_file(self, filename: str) -> None:
        """Unlink a spool file whose items are all committed already (drain; raises on unlink failure)."""
        spool_disposal.unlink_spool_file(self.inbound_dir, filename)
        try:
            spool_disposal.fsync_dir(self.inbound_dir)
        except Exception as fsync_error:
            log("webchat: spool dir fsync failed after finishing a file: %s" % type(fsync_error).__name__)
        self._multi_item_commits.forget(filename)
        log("webchat: removed a spool file whose items were all committed")

    def release_items(self, items: Sequence[InboundItem]) -> None:
        """Forget in-flight files so the next ``drain`` hands out their uncommitted items again."""
        with self._lock:
            for item in items:
                self._in_flight.discard(spool_filename_for_item(item.item_id))

    def fetch_media(
        self,
        media: MediaRef,
        dest_filename: str,
        target_dir: Optional[Path] = None,
        size_cap: Optional[int] = None,
    ) -> Optional[str]:
        """Copy one uploaded file into ``target_dir`` (default: the core's photo cache).

        Returns the local path, or None for any refusal or fault (logged by
        kind and class name only, never a name). Size must fit ``size_cap``
        and the kind's store cap.
        """
        if self._inert:
            return None
        return media_files.fetch_media_copy(
            self.chat_dir, media, dest_filename,
            Path(target_dir) if target_dir is not None else TELEGRAM_IMAGE_DIR, size_cap,
        )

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

    def build_mirror(self, source_transport_name: str) -> TelegramMirror:
        """The one-way mirror target for ``source_transport_name`` (only ``"telegram"``).

        It queues on the owner sink's writer, so mirrored events share the one
        ordered queue and outbox with every other daemon-written web event.

        Raises:
            ValueError: any other source transport.
        """
        if source_transport_name != "telegram":
            raise ValueError("only telegram can be mirrored into the web chat")
        return TelegramMirror(
            self.sink_for(OWNER_CONVERSATION_ID), self.chat_dir,
            self._context.lock_state, lambda: self._inert,
        )

    # Health

    def _publish_lock_state(self, force: bool = False) -> None:
        """Publish the core's lock state if it changed, or always with ``force`` (never raises)."""
        if self._context.lock_state is None or self._inert:
            return
        self._last_lock_check_at = self._monotonic()
        upkeep.publish_lock_state(self.sink_for(OWNER_CONVERSATION_ID), self._context.lock_state, force)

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

