"""``PendingSkipCommits``: transport-local Telegram skips whose commit was not persisted.

A skip (an edit, a stranger, a foreign chat, a missing id, an update already
settled, triage that keeps failing) is decided inside ``drain`` and committed
there. When that commit cannot be persisted (the state file is unwritable),
the update is neither an item nor committed. The poller has already de-duped
its id, so Telegram's redelivery never reaches ``drain`` again, and the
cursor never moves past it: 100 such updates would fill every getUpdates
page and hide the owner's next message for good. So:

- ``commit_skip`` commits once; on failure the id is kept here and the first
  failure of a streak raises one health alert.
- ``retry_due`` (top of every drain) retries the kept ids in order, at most
  every ``SKIP_RETRY_SECONDS``, stopping at the first failure (the fault is
  shared); the cursor then moves on and the poller fetches the next page.
- A kept id that arrives again is never re-triaged (no second reject reply).

Main loop only. Python 3.9, stdlib only.
"""

import time
from typing import Callable, Set

from landline.runtime.logging import log
from landline.runtime.notifications import send_health_alert

SKIP_RETRY_SECONDS = 2.0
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
        self._alerted = False

    def __contains__(self, update_id: object) -> bool:
        return update_id in self._ids

    def __len__(self) -> int:
        return len(self._ids)

    def commit_skip(self, update_id: int) -> None:
        """Commit a skip; keep it for retry (alert once per streak) when the persist failed."""
        if update_id in self._ids:
            return
        if self._commit(update_id):
            return
        self._ids.add(update_id)
        self._next_retry_at = self._clock() + SKIP_RETRY_SECONDS
        if self._alerted:
            return
        self._alerted = True
        log("Telegram skip commit for update %d not persisted; retrying every %.0f s"
            % (update_id, SKIP_RETRY_SECONDS))
        try:
            send_health_alert(subject="telegram-skip-commit", body=SKIP_COMMIT_ALERT_TEXT)
        except Exception as alert_error:
            log("Skip-commit alert failed: %s" % type(alert_error).__name__)

    def retry_due(self) -> None:
        """Retry the kept skips in order once their wait passed; stop at the first failure."""
        if not self._ids or self._clock() < self._next_retry_at:
            return
        for update_id in sorted(self._ids):
            if not self._commit(update_id):
                self._next_retry_at = self._clock() + SKIP_RETRY_SECONDS
                return
            self._ids.discard(update_id)
        log("Telegram skip commits persisted again")
        self._alerted = False
