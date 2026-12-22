"""Batch failure isolation: one poison inbound item never blocks the others.

``run_one_batch`` processes a drained batch. When the batch raises:

- Items that already committed stay committed.
- The uncommitted items are then handled one at a time, in ARRIVAL order
  (drain order, which per transport is oldest first). Each is retried
  alone, right away, until it succeeds or has failed ``MAX_ITEM_ATTEMPTS``
  times; then it is dead-lettered: one ``DEAD_LETTER_NOTICE`` to its own
  conversation, then committed. Only then does the next item run.
- Nothing is released on this path (an item is settled before any later
  one), so a transport is never asked to commit past a released item.
  The one exception is shutdown mid-way: the unsettled rest is released.
- Retries of one item wait ``RETRY_BACKOFF_SECONDS`` (0.25 s, then 1 s)
  so a transient fault (a busy log lock, a disk hiccup) can clear.
- A dead-lettered item's RECEIVED receipt is cleared.
- Logs carry transport name, item id, attempt count and exception class
  only (never text: an exception message can quote message content).
"""

import time
from typing import List, Optional, Tuple

from landline.runtime.logging import log
from landline.transport.base import AckState, InboundItem

MAX_ITEM_ATTEMPTS = 3
# Wait before an item's 2nd and 3rd solo attempt.
RETRY_BACKOFF_SECONDS = (0.25, 1.0)
DEAD_LETTER_NOTICE = (
    "(This message could not be processed after %d attempts and was skipped. "
    "Please send it again.)" % MAX_ITEM_ATTEMPTS
)

ItemKey = Tuple[str, str]


def item_key(item: InboundItem) -> ItemKey:
    return (item.transport_name, item.item_id)


def attempt_batch(daemon, items: List[InboundItem]) -> Optional[Tuple[Exception, List[InboundItem]]]:
    """Process ``items`` once; None on success, else (error, uncommitted items in order)."""
    daemon._batch_committed_keys = set()
    try:
        daemon._process_item_batch(items)
        return None
    except Exception as batch_error:
        log("Batch of %d item(s) failed: %s" % (len(items), type(batch_error).__name__))
        committed = daemon._batch_committed_keys
        return batch_error, [item for item in items if item_key(item) not in committed]
    finally:
        daemon._batch_committed_keys = None


def run_one_batch(daemon, items: List[InboundItem]) -> None:
    """Process a batch; on failure settle each uncommitted item in arrival order."""
    outcome = attempt_batch(daemon, items)
    if outcome is None:
        return
    error, uncommitted = outcome
    if not uncommitted:
        return
    # A lone item has already used one attempt; in a multi-item batch the
    # culprit is unknown, so every leftover gets its full set of solo tries.
    first_item_tries = 1 if len(items) == 1 else 0
    if len(items) > 1:
        log("Settling %d uncommitted item(s) one at a time, in order" % len(uncommitted))
    for index, item in enumerate(uncommitted):
        tries = first_item_tries if index == 0 else 0
        last_error = error
        while True:
            if not daemon.running:
                release(daemon, uncommitted[index:])
                return
            if tries >= MAX_ITEM_ATTEMPTS:
                dead_letter(daemon, item, last_error)
                break
            if tries:
                log("Item %s:%s failed (%s), retry %d/%d" % (
                    item.transport_name, item.item_id, type(last_error).__name__,
                    tries + 1, MAX_ITEM_ATTEMPTS))
                time.sleep(RETRY_BACKOFF_SECONDS[min(tries, len(RETRY_BACKOFF_SECONDS)) - 1])
                if not daemon.running:
                    release(daemon, uncommitted[index:])
                    return
            single_outcome = attempt_batch(daemon, [item])
            tries += 1
            if single_outcome is None or not single_outcome[1]:
                break
            last_error = single_outcome[0]


def release(daemon, items: List[InboundItem]) -> None:
    """Hand uncommitted items back to their transports for redelivery."""
    for transport_name, transport in daemon._transports.items():
        owned = [item for item in items if item.transport_name == transport_name]
        if owned:
            transport.release_items(owned)


def dead_letter(daemon, item: InboundItem, error: Exception) -> None:
    """Notify the item's own conversation once, then commit it so it never returns."""
    key = item_key(item)
    log("Dead-lettering item %s:%s after %d failed attempts (last: %s)" % (
        key[0], key[1], MAX_ITEM_ATTEMPTS, type(error).__name__))
    try:
        daemon._ack([item], AckState.CLEARED)
    except Exception as ack_error:
        log("Dead-letter receipt clear failed for %s:%s: %s" % (key[0], key[1], type(ack_error).__name__))
    try:
        daemon._sink_for_item(item).send_text(DEAD_LETTER_NOTICE)
    except Exception as notify_error:
        log("Dead-letter notice failed for %s:%s: %s" % (key[0], key[1], type(notify_error).__name__))
    try:
        daemon._commit_item(item)
    except Exception as commit_error:
        log("Dead-letter commit failed for %s:%s: %s; releasing it" % (
            key[0], key[1], type(commit_error).__name__))
        release(daemon, [item])
