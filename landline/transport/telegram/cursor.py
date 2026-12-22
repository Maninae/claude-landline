"""``ContiguousCursor``: the Telegram update cursor never passes an unsettled update.

Telegram redelivers every update above the confirmed offset, and only those.
If the cursor jumped past an update that was handed to the core but not yet
committed (a released item, a later command committing before an earlier
text), that earlier update could never come back. So:

- ``hand_out(id)`` marks an update as outstanding (drained, not settled).
- ``settle(id)`` marks it committed and returns the new cursor: the highest
  settled id below the lowest outstanding one (None when it does not move).
- A release keeps the update outstanding, so the cursor waits for its
  redelivery and commit.
- Safety valve: an update outstanding longer than ``OUTSTANDING_MAX_AGE_SECONDS``
  stops blocking (logged by id), so a core bug can never freeze the cursor forever.

Main-loop only (the adapter's drain / commit / release). Python 3.9, stdlib only.
"""

import time
from typing import Callable, Dict, Optional, Set

from landline.runtime.logging import log

OUTSTANDING_MAX_AGE_SECONDS = 30 * 60.0


class ContiguousCursor:
    """Tracks outstanding vs settled update ids above the persisted cursor."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._outstanding: Dict[int, float] = {}   # update id -> first hand-out time
        self._settled_ahead: Set[int] = set()

    def hand_out(self, update_id: int) -> None:
        self._outstanding.setdefault(update_id, self._clock())

    def is_outstanding(self, update_id: int) -> bool:
        return update_id in self._outstanding

    def settle(self, update_id: int) -> Optional[int]:
        """Record a commit; return the id the cursor may now advance to, or None."""
        self._outstanding.pop(update_id, None)
        self._settled_ahead.add(update_id)
        self._expire_stale()
        floor = min(self._outstanding) if self._outstanding else None
        eligible = [settled for settled in self._settled_ahead if floor is None or settled < floor]
        if not eligible:
            return None
        target = max(eligible)
        self._settled_ahead = {settled for settled in self._settled_ahead if settled > target}
        return target

    def _expire_stale(self) -> None:
        now = self._clock()
        for update_id, handed_at in list(self._outstanding.items()):
            if now - handed_at >= OUTSTANDING_MAX_AGE_SECONDS:
                del self._outstanding[update_id]
                log("Telegram update %d outstanding too long; cursor no longer waits for it" % update_id)
