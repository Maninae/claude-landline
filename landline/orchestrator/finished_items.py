"""``FinishedItems``: inbound items the core has finished with but not yet committed.

Once an item's side effect has happened (its Claude turn ran, its notice or
LOCKED_HELP went out, it unlocked the session, it was dead-lettered), the
only thing left to do for it is the commit. This registry makes that rule
hold for the rest of the process:

- ``mark`` records items as finished before their commit is attempted.
- A finished item is never processed again: item isolation and every later
  batch only retry its commit (``item_isolation.settle_finished``).
- A commit that fails schedules a retry with backoff
  (``COMMIT_RETRY_BACKOFF_SECONDS``) that the main loop runs between batches
  (``item_isolation.retry_due_commits``): nothing ever sleeps on the main loop.
- A dead-lettered item whose commit fails is quarantined: kept here, retried
  the same way, never redispatched. Any item whose commit has failed
  ``STUCK_COMMIT_ALERT_FAILURES`` times counts as stuck too (it would run
  again after a restart). The first quarantined or stuck item of a streak
  raises one health alert (``take_alert``); the streak ends when none is left.
- Logs carry transport name, item id and exception class only.

Main loop only (no lock). Python 3.9, stdlib only.
"""

import time
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from landline.runtime.logging import log
from landline.transport.base import InboundItem

# Wait after the 1st, 2nd, ... failed commit of a finished item; the last repeats.
COMMIT_RETRY_BACKOFF_SECONDS = (1.0, 2.0, 5.0, 15.0, 60.0)
# A finished item whose commit failed this many times raises the stuck alert.
STUCK_COMMIT_ALERT_FAILURES = 5
ALERT_QUARANTINED = "quarantined"
ALERT_STUCK = "stuck"

ItemKey = Tuple[str, str]


def item_key(item: InboundItem) -> ItemKey:
    return (item.transport_name, item.item_id)


@dataclass
class FinishedEntry:
    """One finished item and its commit-retry schedule."""

    item: InboundItem
    failed_commits: int = 0
    retry_at: float = 0.0
    quarantined: bool = False
    alerted: bool = False


class FinishedItems:
    """Finished-but-uncommitted items, keyed by (transport, item id)."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._entries: Dict[ItemKey, FinishedEntry] = {}
        self._pending_alert: Optional[str] = None

    def mark(self, items: Iterable[InboundItem]) -> None:
        for item in items:
            self._entries.setdefault(item_key(item), FinishedEntry(item=item))

    def is_finished(self, item: InboundItem) -> bool:
        return item_key(item) in self._entries

    def forget(self, item: InboundItem) -> None:
        """The commit landed."""
        entry = self._entries.pop(item_key(item), None)
        if entry is not None and entry.failed_commits:
            log("Commit of %s:%s succeeded after %d failed attempt(s)" % (
                item.transport_name, item.item_id, entry.failed_commits))

    def record_commit_failure(self, item: InboundItem, error: BaseException,
                              quarantine: bool = False) -> None:
        """Schedule the next commit retry (and quarantine a dead-lettered item)."""
        key = item_key(item)
        entry = self._entries.setdefault(key, FinishedEntry(item=item))
        entry.failed_commits += 1
        backoff = COMMIT_RETRY_BACKOFF_SECONDS[
            min(entry.failed_commits, len(COMMIT_RETRY_BACKOFF_SECONDS)) - 1]
        entry.retry_at = self._clock() + backoff
        if entry.failed_commits == 1:
            log("Commit of finished item %s:%s failed (%s); retrying the commit only" % (
                key[0], key[1], type(error).__name__))
        if quarantine and not entry.quarantined:
            entry.quarantined = True
            log("Item %s:%s quarantined: dead-lettered but its commit failed" % key)
            self._raise_alert_once(key, entry, ALERT_QUARANTINED)
        elif entry.failed_commits == STUCK_COMMIT_ALERT_FAILURES:
            log("Item %s:%s: commit failed %d times; it would run again after a restart" % (
                key[0], key[1], entry.failed_commits))
            self._raise_alert_once(key, entry, ALERT_STUCK)

    def _raise_alert_once(self, key: ItemKey, entry: FinishedEntry, kind: str) -> None:
        """One alert per streak: only when no other entry has alerted yet."""
        already = any(other.alerted for other_key, other in self._entries.items() if other_key != key)
        if not entry.alerted:
            entry.alerted = True
            if not already:
                self._pending_alert = kind

    def due(self) -> List[InboundItem]:
        """Items whose commit retry is due now (oldest first)."""
        now = self._clock()
        return [entry.item for entry in self._entries.values()
                if entry.failed_commits and entry.retry_at <= now]

    def take_alert(self) -> Optional[str]:
        """``ALERT_QUARANTINED`` / ``ALERT_STUCK`` once per streak (the caller alerts), else None."""
        pending, self._pending_alert = self._pending_alert, None
        return pending

    def __len__(self) -> int:
        return len(self._entries)
