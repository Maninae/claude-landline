"""``PendingSkipCommits``: transport-local Telegram skips whose commit was not persisted.

A skip (an edit, a stranger, a foreign chat, a missing id, an update already
settled, triage that keeps failing) is decided inside ``drain`` and committed
there. When that commit cannot be persisted (the state file is unwritable),
the update is neither an item nor committed. The poller has already de-duped
its id, so Telegram's redelivery never reaches ``drain`` again, and the
cursor never moves past it: 100 such updates would fill every getUpdates
page and hide the owner's next message for good. So:

- ``commit_skip`` commits once; when the persist fails the id is kept here
  (a persist that RAISES propagates: inside triage that releases the update
  for redelivery, elsewhere the adapter's drain re-queues every popped
  update) and the first failure of a streak raises one health alert, at most
  one per ``SKIP_ALERT_COOLDOWN_SECONDS`` (a held alert goes out once the
  cool-down passes while ids are still pending).
- ``retry_due`` (top of every drain) retries the kept ids in order, at most
  every ``SKIP_RETRY_SECONDS``, stopping at the first failure (the fault is
  shared); it never raises. The cursor then moves on and the poller fetches
  the next page.
- A kept id that arrives again is never re-triaged (no second reject reply).

Main loop only. Python 3.9, stdlib only.
"""

import time
from typing import Callable, Optional, Set

from landline.runtime.logging import log
from landline.runtime.notifications import send_health_alert

SKIP_RETRY_SECONDS = 2.0
SKIP_ALERT_COOLDOWN_SECONDS = 600.0
SKIP_COMMIT_ALERT_TEXT = (
    "Telegram updates cannot be marked done: the daemon's state file is not writable. "
    "New messages may not arrive until it is; check the disk and the state file."
)


class PendingSkipCommits:
    """Skipped update ids whose commit failed, retried until it is persisted."""

    def __init__(self, commit_fn: Callable[[int], bool],
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._commit = commit_fn
        self._clock = clock
        self._ids: Set[int] = set()
        self._next_retry_at = 0.0
        self._alerted = False            # this streak has been alerted (or its alert is held)
        self._alert_held = False
        self._last_alert_at: Optional[float] = None

    def __contains__(self, update_id: object) -> bool:
        return update_id in self._ids

    def __len__(self) -> int:
        return len(self._ids)

    def commit_skip(self, update_id: int) -> None:
        """Commit a skip; keep it for retry (alert once per streak) when the persist failed."""
        if update_id in self._ids:
            return
        if self._commit(update_id):      # a raise propagates: triage releases the update
            return
        self._ids.add(update_id)
        self._next_retry_at = self._clock() + SKIP_RETRY_SECONDS
        if self._alerted:
            return
        self._alerted = True
        self._alert_held = True
        log("Telegram skip commit for update %d not persisted; retrying every %.0f s"
            % (update_id, SKIP_RETRY_SECONDS))
        self._send_held_alert()

    def retry_due(self) -> None:
        """Retry the kept skips in order once their wait passed; stop at the first failure (never raises)."""
        if not self._ids:
            return
        self._send_held_alert()
        if self._clock() < self._next_retry_at:
            return
        for update_id in sorted(self._ids):
            if not self._try_commit(update_id):
                self._next_retry_at = self._clock() + SKIP_RETRY_SECONDS
                return
            self._ids.discard(update_id)
        log("Telegram skip commits persisted again")
        self._alerted = False
        self._alert_held = False

    def _try_commit(self, update_id: int) -> bool:
        try:
            return bool(self._commit(update_id))
        except Exception as commit_error:
            log("Telegram skip commit for update %d raised: %s" % (update_id, type(commit_error).__name__))
            return False

    def _send_held_alert(self) -> None:
        if not self._alert_held:
            return
        now = self._clock()
        if self._last_alert_at is not None and now - self._last_alert_at < SKIP_ALERT_COOLDOWN_SECONDS:
            return
        self._alert_held = False
        self._last_alert_at = now
        try:
            send_health_alert(subject="telegram-skip-commit", body=SKIP_COMMIT_ALERT_TEXT)
        except Exception as alert_error:
            log("Skip-commit alert failed: %s" % type(alert_error).__name__)
