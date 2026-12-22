"""Privacy lifecycle for ``WebChatTransport``: inert on refusal, retry on error, recover.

A mixin so the transport keeps its state on one object while this file owns
the privacy rules (see the transport module docstring and ``CLAUDE.md``):

- Only a real refusal (mode, owner, symlink), confirmed once after
  ``REFUSAL_CONFIRM_SECONDS``, makes the transport inert; other errors retry
  on the next tick (logged once per streak).
- While inert the poll thread re-checks every ``INERT_RECHECK_SECONDS`` and
  calls ``_become_active`` when the dirs are private again.
- Going inert publishes "locked" (best effort) and tells the owner once per
  episode through ``TransportHooks.notify_owner``.

Expects on ``self``: ``chat_dir``, ``_hooks``, ``_inert``, ``_inert_lock``,
``_inert_notified``, ``_privacy_error_streak``, ``_open_turns_repaired``,
``_last_privacy_check_at``, ``_stop_event``, ``sink_for``,
``_publish_lock_state``. Python 3.9, stdlib only.
"""

from landline.runtime.logging import log
from landline.transport.webchat import upkeep
from landline.transport.webchat.capabilities import OWNER_CONVERSATION_ID, TRANSPORT_NAME
from landline.transport.webchat.sink import LOCK_STATE_LOCKED

PRIVACY_RECHECK_SECONDS = 10.0
RESTART_TURN_END_REASON = "restart"
INERT_RECHECK_SECONDS = 2.0
REFUSAL_CONFIRM_SECONDS = 0.3
INERT_OWNER_NOTICE = (
    "Web chat is paused: its private chat folder has the wrong permissions or owner. "
    "It resumes on its own once the folder is private again."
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
            self._go_inert()
            return False
        if status == upkeep.PRIVACY_ERROR:
            self._last_privacy_check_at = None   # retry on the next tick (logged once per streak)
            return not self._inert
        if self._inert:
            log("webchat: chat dir is private again; web chat resumes")
            self._become_active()
        return True

    def _become_active(self) -> None:
        """Private (again): repair open turns once, publish lock state, serve the spool."""
        with self._inert_lock:
            self._inert = False
            self._inert_notified = False
        if not self._open_turns_repaired:
            self._open_turns_repaired = True
            upkeep.close_turns_left_open(self.sink_for(OWNER_CONVERSATION_ID), RESTART_TURN_END_REASON)
        self._publish_lock_state()

    def _go_inert(self) -> None:
        """A real privacy refusal: stop serving, publish "locked", tell the owner once."""
        with self._inert_lock:
            already_notified = self._inert_notified
            self._inert = True
            self._inert_notified = True
        if already_notified:
            return
        log("webchat: chat dir not private; web chat is inert until it is fixed")
        try:
            self.sink_for(OWNER_CONVERSATION_ID).publish_lock_state(LOCK_STATE_LOCKED)
        except Exception as publish_error:
            log("webchat: could not publish locked while going inert: %s" % type(publish_error).__name__)
        notify = self._hooks.notify_owner if self._hooks is not None else None
        if notify is not None:
            try:
                notify(TRANSPORT_NAME, INERT_OWNER_NOTICE)
            except Exception as notify_error:
                log("webchat: owner notice failed: %s" % type(notify_error).__name__)

