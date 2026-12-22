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
- Settled-ahead ids (committed but above the cursor) are exposed via
  ``settled_ahead_ids`` so the adapter persists them, and ``seed`` restores
  them at start: a redelivered settled id is then a skip, never a re-run
  (a command behind a held cursor must not launch twice after a crash).
- A seeded id never moves the cursor by itself: it counts as settled for the
  cursor only once Telegram redelivers it in this process (the adapter
  commits it as a skip). Lower updates may still be only in the poller's
  queue, and a cursor persisted past them would lose them on the next crash.
- ``seed`` accepts only a list of ints in ``(cursor, cursor + MAX_SEED_SPAN]``
  (integral floats from a rewritten state file count); anything else is
  ignored with one log line, never a crash at startup.
- Safety valve: an update outstanding longer than ``OUTSTANDING_MAX_AGE_SECONDS``
  stops blocking (logged by id), so a core bug can never freeze the cursor forever.

Main-loop only (the adapter's drain / commit / release). Python 3.9, stdlib only.
"""

import time
from typing import Any, Callable, Dict, Optional, Set, Tuple

from landline.runtime.logging import log

OUTSTANDING_MAX_AGE_SECONDS = 30 * 60.0
# Seeded ids must sit this close above the cursor, and there may be at most this many.
MAX_SEED_SPAN = 10000
MAX_SEED_IDS = 1000


def validated_seed_ids(settled_ids: Any, cursor: Any) -> Set[int]:
    """The persisted settled-ahead ids worth keeping; logs once when it drops any."""
    if not isinstance(settled_ids, list) or len(settled_ids) > MAX_SEED_IDS or not _is_int(cursor):
        if settled_ids:
            log("Telegram settled-ahead seed ignored: not a short list of ids")
        return set()
    kept: Set[int] = set()
    dropped = 0
    for raw_id in settled_ids:
        update_id = _as_int(raw_id)
        if update_id is not None and cursor < update_id <= cursor + MAX_SEED_SPAN:
            kept.add(update_id)
        elif update_id is None or update_id > cursor:
            dropped += 1
    if dropped:
        log("Telegram settled-ahead seed: ignored %d malformed or far-ahead id(s)" % dropped)
    return kept


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _as_int(value: Any) -> Optional[int]:
    """An update id as an int: ints, and floats with no fraction; else None."""
    if _is_int(value):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


class ContiguousCursor:
    """Tracks outstanding vs settled update ids above the persisted cursor."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._outstanding: Dict[int, float] = {}   # update id -> first hand-out time
        self._settled_ahead: Set[int] = set()
        self._seeded: Set[int] = set()   # settled in an earlier run, not yet redelivered

    def seed(self, settled_ids: Any, cursor: Any) -> None:
        """Restore persisted settled-ahead ids (validated; see the module docstring)."""
        self._seeded = validated_seed_ids(settled_ids, cursor)

    def is_settled(self, update_id: int) -> bool:
        return update_id in self._settled_ahead or update_id in self._seeded

    def settled_ahead_ids(self):
        """Sorted settled ids still above the cursor (what must survive a restart)."""
        return sorted(self._settled_ahead | self._seeded)

    def hand_out(self, update_id: int) -> None:
        self._outstanding.setdefault(update_id, self._clock())

    def is_outstanding(self, update_id: int) -> bool:
        return update_id in self._outstanding

    def settle(self, update_id: int) -> Optional[int]:
        """Record a commit; return the id the cursor may now advance to, or None."""
        self._outstanding.pop(update_id, None)
        self._seeded.discard(update_id)
        self._settled_ahead.add(update_id)
        self._expire_stale()
        floor = min(self._outstanding) if self._outstanding else None
        eligible = [settled for settled in self._settled_ahead if floor is None or settled < floor]
        if not eligible:
            return None
        target = max(eligible)
        self._settled_ahead = {settled for settled in self._settled_ahead if settled > target}
        self._seeded = {seeded for seeded in self._seeded if seeded > target}
        return target

    def _expire_stale(self) -> None:
        now = self._clock()
        for update_id, handed_at in list(self._outstanding.items()):
            if now - handed_at >= OUTSTANDING_MAX_AGE_SECONDS:
                del self._outstanding[update_id]
                log("Telegram update %d outstanding too long; cursor no longer waits for it" % update_id)


def settle_and_persist(
    cursor: ContiguousCursor,
    state: Dict[str, Any],
    update_id: int,
    persist_state: Callable[[Dict[str, Any]], Any],
    settled_ahead_key: str,
) -> Tuple[Optional[int], bool]:
    """Settle ``update_id`` and persist the cursor and settled-ahead ids when they changed.

    Returns:
        (new cursor or None, False only when a needed persist failed).

    - Persist on every advance: an unclean exit must never leave Telegram
      confirmed past the on-disk cursor (duplicate replies on restart).
    """
    target = cursor.settle(update_id)
    settled_ahead = cursor.settled_ahead_ids()
    changed = (state.get(settled_ahead_key) or []) != settled_ahead
    if settled_ahead:
        state[settled_ahead_key] = settled_ahead
    else:
        state.pop(settled_ahead_key, None)
    if target is not None and target > state.get("last_update_id", 0):
        state["last_update_id"] = target
        changed = True
    persisted = True
    if changed:
        persisted = persist_state(state) is not False
    return target, persisted
