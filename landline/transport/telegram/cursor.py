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
- ``seed`` accepts only a short, tight list of ints above the cursor
  (``validated_seed_ids``; integral floats from a rewritten state file
  count); anything else is ignored with one log line, never a crash.
- Commits are transactional (``settle_and_persist``): the settle is planned,
  persisted, and only then applied; a failed persist changes nothing.
- Safety valve: an update outstanding longer than ``OUTSTANDING_MAX_AGE_SECONDS``
  stops blocking (logged by id), so a core bug can never freeze the cursor forever.

Main-loop only (the adapter's drain / commit / release). Python 3.9, stdlib only.
"""

import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from landline.runtime.logging import log

OUTSTANDING_MAX_AGE_SECONDS = 30 * 60.0
# A seed is kept only as a short, tight list: at most this many ids, spread over at most this range.
MAX_SEED_IDS = 200
MAX_SEED_SPREAD = 10000


def validated_seed_ids(settled_ids: Any, cursor: Any) -> Set[int]:
    """The persisted settled-ahead ids worth keeping; logs once when it drops any.

    - Only int ids above ``cursor`` count (integral floats too); ids at or
      below it are simply stale.
    - The whole seed is ignored when it is not a list, holds a malformed
      id, or the kept ids number more than ``MAX_SEED_IDS`` or spread over
      more than ``MAX_SEED_SPREAD``. Distance from the cursor does not
      matter: a fresh or reset state file has a cursor far behind.
    """
    if settled_ids is None or settled_ids == []:
        return set()
    if not isinstance(settled_ids, list) or not _is_int(cursor):
        log("Telegram settled-ahead seed ignored: not a list of ids")
        return set()
    converted = [_as_int(raw_id) for raw_id in settled_ids]
    if any(update_id is None for update_id in converted):
        log("Telegram settled-ahead seed ignored: it holds a malformed id")
        return set()
    kept = {update_id for update_id in converted if update_id > cursor}
    if len(kept) > MAX_SEED_IDS or (kept and max(kept) - min(kept) > MAX_SEED_SPREAD):
        log("Telegram settled-ahead seed ignored: %d id(s) are too many or too spread out" % len(kept))
        return set()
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


@dataclass
class SettlePlan:
    """The cursor state one settle WOULD produce; applied only once it is persisted."""

    outstanding: Dict[int, float]
    settled_ahead: Set[int]
    seeded: Set[int]
    target: Optional[int]
    expired: List[int]


class ContiguousCursor:
    """Tracks outstanding vs settled update ids above the persisted cursor."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._outstanding: Dict[int, float] = {}   # update id -> first hand-out time
        self._settled_ahead: Set[int] = set()
        self._seeded: Set[int] = set()   # settled in an earlier run, not yet redelivered

    def seed(self, settled_ids: Any, cursor: Any) -> None:
        """Restore persisted settled-ahead ids (validated; see ``validated_seed_ids``)."""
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

    def plan_settle(self, update_id: int) -> SettlePlan:
        """What committing ``update_id`` would do, without changing anything."""
        now = self._clock()
        outstanding = {uid: at for uid, at in self._outstanding.items() if uid != update_id}
        expired = [uid for uid, at in outstanding.items() if now - at >= OUTSTANDING_MAX_AGE_SECONDS]
        for uid in expired:
            del outstanding[uid]
        settled_ahead = set(self._settled_ahead) | {update_id}
        seeded = self._seeded - {update_id}
        floor = min(outstanding) if outstanding else None
        eligible = [settled for settled in settled_ahead if floor is None or settled < floor]
        target = max(eligible) if eligible else None
        if target is not None:
            settled_ahead = {settled for settled in settled_ahead if settled > target}
            seeded = {seeded_id for seeded_id in seeded if seeded_id > target}
        return SettlePlan(outstanding, settled_ahead, seeded, target, expired)

    def apply(self, plan: SettlePlan) -> Optional[int]:
        """Adopt a planned settle; returns its cursor target (None when it does not move)."""
        for update_id in plan.expired:
            log("Telegram update %d outstanding too long; cursor no longer waits for it" % update_id)
        self._outstanding = plan.outstanding
        self._settled_ahead = plan.settled_ahead
        self._seeded = plan.seeded
        return plan.target

    def settle(self, update_id: int) -> Optional[int]:
        """Record a commit (plan + apply); return the id the cursor may now advance to, or None."""
        return self.apply(self.plan_settle(update_id))


def settle_and_persist(
    cursor: ContiguousCursor,
    state: Dict[str, Any],
    update_id: int,
    persist_state: Callable[[Dict[str, Any]], Any],
    settled_ahead_key: str,
) -> Tuple[Optional[int], bool]:
    """Settle ``update_id`` TRANSACTIONALLY: persist the planned state, then apply it.

    Returns:
        (new cursor or None, False when the persist failed).

    - A failed persist (False, or any exception, re-raised) changes nothing:
      the cursor sets and ``state`` are exactly as before (``state`` is
      rolled back), so a retry starts clean.
    - Persist on every advance: an unclean exit must never leave Telegram
      confirmed past the on-disk cursor (duplicate replies on restart).
    """
    plan = cursor.plan_settle(update_id)
    settled_ahead = sorted(plan.settled_ahead | plan.seeded)
    old_settled = state.get(settled_ahead_key, _MISSING)
    old_cursor = state.get("last_update_id", _MISSING)
    changed = (state.get(settled_ahead_key) or []) != settled_ahead
    if settled_ahead:
        state[settled_ahead_key] = settled_ahead
    else:
        state.pop(settled_ahead_key, None)
    if plan.target is not None and plan.target > state.get("last_update_id", 0):
        state["last_update_id"] = plan.target
        changed = True
    if changed:
        try:
            persisted = persist_state(state) is not False
        except BaseException:
            _restore(state, settled_ahead_key, old_settled)    # a raising persist changes nothing
            _restore(state, "last_update_id", old_cursor)
            raise
        if not persisted:
            _restore(state, settled_ahead_key, old_settled)
            _restore(state, "last_update_id", old_cursor)
            return None, False
    return cursor.apply(plan), True


_MISSING = object()


def _restore(state: Dict[str, Any], key: str, old_value: Any) -> None:
    if old_value is _MISSING:
        state.pop(key, None)
    else:
        state[key] = old_value
