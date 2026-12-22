"""Helpers that keep a Telegram drain from losing or duplicating updates.

``TelegramTransport.drain`` pops updates off the poller queue before it
triages them, so a raise in the middle must put back exactly the updates
that still need work, and no update may reach the core twice:

- ``dedupe_updates``: one copy per update id within a drain (a release plus a
  re-queue can put the same id in the queue twice).
- ``updates_to_requeue``: after a raise, only updates not yet triaged: not at
  or below the cursor, not settled, not a pending skip commit. Handed-out
  updates whose items never reached the core are included.
- ``send_reject_reply``: the stranger reply is best effort; a raise there is
  logged by class and never aborts the drain.
- ``set_poller_hints``: optional hooks on the poller (test doubles may lack them).

Python 3.9, stdlib only.
"""

from typing import Any, Callable, Dict, Iterable, List, Set

from landline.runtime.logging import log


def update_id_of(update: Any) -> Any:
    update_id = update.get("update_id") if isinstance(update, dict) else None
    return update_id if isinstance(update_id, int) and not isinstance(update_id, bool) else None


def dedupe_updates(updates: Iterable[Any]) -> List[Any]:
    """Keep the first copy of each update id (id-less updates are kept as they are)."""
    seen: Set[int] = set()
    unique = []
    for update in updates:
        update_id = update_id_of(update)
        if update_id is not None:
            if update_id in seen:
                continue
            seen.add(update_id)
        unique.append(update)
    return unique


def updates_to_requeue(updates: Iterable[Any], cursor: Any, last_update_id: int,
                       pending_skips: Any) -> List[Dict]:
    """The updates a failed drain must put back: those it had not settled yet."""
    requeue = []
    for update in dedupe_updates(updates):
        update_id = update_id_of(update)
        if update_id is None or update_id <= last_update_id:
            continue
        if cursor.is_settled(update_id) or update_id in pending_skips:
            continue
        requeue.append(update)
    return requeue


def send_reject_reply(reject_fn: Callable[[str, str], None], token: str, chat_id: str) -> None:
    try:
        reject_fn(token, chat_id)
    except Exception as reject_error:
        log(f"Reject reply failed: {type(reject_error).__name__}")


def set_poller_hints(poller: Any, fault_pending: bool) -> None:
    set_fault_pacing = getattr(poller, "set_fault_pacing", None)
    if set_fault_pacing is not None:
        set_fault_pacing(fault_pending)


def requeue_after_failed_drain(transport: Any, updates: List[Any], drain_error: BaseException) -> None:
    """Put back the untriaged updates of a drain that raised (they leave the core's hands too)."""
    requeue = updates_to_requeue(updates, transport._cursor,
                                 transport._context.state.get("last_update_id", 0), transport._pending_skips)
    transport._handed_to_core.difference_update(update_id_of(update) for update in requeue)
    log(f"Telegram drain failed ({type(drain_error).__name__}); re-queued {len(requeue)} update(s)")
    transport._poller.preload_queue(requeue)


def attach_page_observer(poller: Any, observer: Callable[[bool], None]) -> None:
    set_page_observer = getattr(poller, "set_page_observer", None)
    if set_page_observer is not None:
        set_page_observer(observer)
