"""Privacy lifecycle for ``WebChatTransport``: inert on refusal, retry on error, recover.

A mixin so the transport keeps its state on one object while this file owns
the privacy rules (see the transport module docstring and ``CLAUDE.md``):

- A real refusal (mode, owner, symlink), confirmed once after
  ``REFUSAL_CONFIRM_SECONDS``, makes the transport inert. Other errors retry
  on the next tick (logged once per streak, the tick serves nothing); after
  ``PRIVACY_ERROR_LIMIT`` in a row the transport goes inert too, so a
  persistent error is an announced outage, not a silent one.
- While inert the poll thread re-checks every ``INERT_RECHECK_SECONDS`` and
  calls ``_become_active`` when the dirs are private again.
- Every activation (start and each recovery) queues the repair of turns the
  log shows open (``meta.reason`` "restart" the first time, then
  "recovered") and publishes the lock state.
- While inert (every refused check) ``unlock`` spool files are deleted: a
  passphrase never waits in a directory that is not private.
- Going inert publishes "locked" (best effort) and tells the owner through
  ``TransportHooks.notify_owner`` at most once per episode and once per
  ``INERT_NOTICE_COOLDOWN_SECONDS`` (a flapping dir cannot spam the owner).

Expects on ``self``: ``chat_dir``, ``_hooks``, ``_inert``, ``_inert_lock``,
``_inert_notified``, ``_privacy_error_streak``, ``_privacy_error_count``,
``_open_turns_repaired``, ``_last_inert_notice_at``, ``_last_privacy_check_at``,
``_stop_event``, ``_monotonic``, ``inbound_dir``, ``_owner_notice_thread``,
``_inert_notice_pending``,
``sink_for``, ``_publish_lock_state``, ``_replay_outbox_once``.
Python 3.9, stdlib only.
"""

import threading

from landline.runtime.logging import log
from landline.transport.webchat import spool_disposal, upkeep
from landline.transport.webchat.capabilities import OWNER_CONVERSATION_ID, TRANSPORT_NAME
from landline.transport.webchat.sink import LOCK_STATE_LOCKED

PRIVACY_RECHECK_SECONDS = 10.0
RESTART_TURN_END_REASON = "restart"
RECOVERED_TURN_END_REASON = "recovered"
INERT_RECHECK_SECONDS = 2.0
REFUSAL_CONFIRM_SECONDS = 0.3
# Consecutive privacy-check errors (not refusals) before going inert.
PRIVACY_ERROR_LIMIT = 20
INERT_NOTICE_COOLDOWN_SECONDS = 600.0
INERT_OWNER_NOTICE = (
    "Web chat is paused: its private chat folder has the wrong permissions or owner. "
    "It resumes on its own once the folder is private again."
)
UNCHECKABLE_OWNER_NOTICE = (
    "Web chat is paused: its private chat folder cannot be checked. "
    "It resumes on its own once the folder is readable and private again."
)


class PrivacyLifecycleMixin:
    """Inert / active transitions driven by the private-dir checks."""

    def _checked_privacy(self) -> str:
        """``check_privacy`` with a refusal confirmed once after ``REFUSAL_CONFIRM_SECONDS``.

        A directory another process is creating is briefly 0755 between its
        mkdir and chmod; only a refusal that persists counts.
        """
        status = upkeep.check_privacy(self.chat_dir, log_errors=not self._privacy_error_streak)
        if status == upkeep.PRIVACY_REFUSED:
            self._stop_event.wait(REFUSAL_CONFIRM_SECONDS)
            status = upkeep.check_privacy(self.chat_dir, log_errors=not self._privacy_error_streak)
        self._privacy_error_streak = status == upkeep.PRIVACY_ERROR
        return status

    def _privacy_tick(self, now: float) -> bool:
        """Run the due privacy check; True when the transport may serve this tick."""
        interval = INERT_RECHECK_SECONDS if self._inert else PRIVACY_RECHECK_SECONDS
        if self._last_privacy_check_at is not None and now - self._last_privacy_check_at < interval:
            return not self._inert
        self._last_privacy_check_at = now
        status = self._checked_privacy()
        if status == upkeep.PRIVACY_REFUSED:
            self._privacy_error_count = 0
            self._go_inert(INERT_OWNER_NOTICE)
            self._purge_unlock_files()   # no passphrase waits in a dir that is not private
            return False
        if status == upkeep.PRIVACY_ERROR:
            self._privacy_error_count += 1
            if self._privacy_error_count >= PRIVACY_ERROR_LIMIT:
                self._go_inert(UNCHECKABLE_OWNER_NOTICE)
                self._purge_unlock_files()
            elif not self._inert:
                self._last_privacy_check_at = None   # retry on the next tick (logged once per streak)
            return False                             # serve nothing on an unchecked tick
        self._privacy_error_count = 0
        if self._inert:
            log("webchat: chat dir is private again; web chat resumes")
            self._become_active()
        return True

    def _purge_unlock_files(self) -> None:
        """While inert: delete every ``unlock`` spool file (each refused tick)."""
        removed = spool_disposal.purge_unlock_files(self.inbound_dir)
        if removed:
            log("webchat: deleted %d unlock file(s) while the chat dir is not private" % removed)

    def _become_active(self) -> None:
        """Private (again): repair open turns, publish lock state, serve the spool."""
        with self._inert_lock:
            self._inert = False
            self._inert_notified = False
        reason = RECOVERED_TURN_END_REASON if self._open_turns_repaired else RESTART_TURN_END_REASON
        self._open_turns_repaired = True
        replayed = self._replay_outbox_once()   # saved output lands before the repair scans the log
        upkeep.close_turns_left_open(self.sink_for(OWNER_CONVERSATION_ID), reason)
        with self._inert_lock:
            self._inert_notice_pending = None
        self._publish_lock_state(force=replayed)   # after a replay the core's state always lands last

    def _go_inert(self, owner_notice: str, notify_in_thread: bool = False) -> None:
        """Stop serving, publish "locked", tell the owner (once per episode, cooled down).

        ``notify_in_thread``: from ``start`` (the main loop) the notice goes out
        on a short-lived thread, so a slow Telegram send never delays startup.
        A notice held back by the cool-down stays pending and goes out on a
        later refused check once the cool-down has passed.
        """
        with self._inert_lock:
            already_inert = self._inert_notified
            self._inert = True
            self._inert_notified = True
            if not already_inert:
                self._inert_notice_pending = owner_notice
        if not already_inert:
            log("webchat: chat dir not private or not checkable; web chat is inert until it is fixed")
            try:
                self.sink_for(OWNER_CONVERSATION_ID).publish_lock_state(LOCK_STATE_LOCKED)
            except Exception as publish_error:
                log("webchat: could not publish locked while going inert: %s" % type(publish_error).__name__)
        self._send_pending_inert_notice(notify_in_thread)

    def _send_pending_inert_notice(self, notify_in_thread: bool) -> None:
        now = self._monotonic()
        with self._inert_lock:
            owner_notice = self._inert_notice_pending
            last_notice_at = self._last_inert_notice_at
            if owner_notice is None:
                return
            if last_notice_at is not None and now - last_notice_at < INERT_NOTICE_COOLDOWN_SECONDS:
                return
            self._inert_notice_pending = None
            self._last_inert_notice_at = now
        notify = self._hooks.notify_owner if self._hooks is not None else None
        if notify is None:
            return
        if notify_in_thread:
            self._owner_notice_thread = threading.Thread(
                target=_send_owner_notice, args=(notify, owner_notice),
                daemon=True, name="landline-webchat-notice")
            self._owner_notice_thread.start()
        else:
            _send_owner_notice(notify, owner_notice)


def _send_owner_notice(notify, owner_notice: str) -> None:
    try:
        notify(TRANSPORT_NAME, owner_notice)
    except Exception as notify_error:
        log("webchat: owner notice failed: %s" % type(notify_error).__name__)

