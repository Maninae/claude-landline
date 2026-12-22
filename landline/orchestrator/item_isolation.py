"""Batch failure isolation: one poison inbound item never blocks the others.

``run_one_batch`` processes a drained batch. When the batch raises:

- Items that already committed stay committed.
- In a multi-item batch every uncommitted item is retried ALONE, so the
  healthy ones go through and only an item that fails by itself is charged
  an attempt.
- A failing item is released for redelivery until it has failed
  ``MAX_ITEM_ATTEMPTS`` times; then it is dead-lettered: one
  ``DEAD_LETTER_NOTICE`` to its own conversation, then committed.
- Logs carry transport name, item id, attempt count and exception class
  only (never text: an exception message can quote message content).

Attempt counts live on the daemon (``daemon._item_attempts``) and are
forgotten when the item commits (``daemon._commit_item``).
"""

from typing import List, Optional, Tuple

from landline.runtime.logging import log
from landline.transport.base import InboundItem

MAX_ITEM_ATTEMPTS = 3
# Bound on remembered failure counts (a transport that never redelivers a
# released item would otherwise leave its key behind forever).
MAX_TRACKED_ITEM_FAILURES = 1000
DEAD_LETTER_NOTICE = (
    "(This message could not be processed after %d attempts and was skipped. "
    "Please send it again.)" % MAX_ITEM_ATTEMPTS
)

ItemKey = Tuple[str, str]


def item_key(item: InboundItem) -> ItemKey:
    return (item.transport_name, item.item_id)


def attempt_batch(daemon, items: List[InboundItem]) -> Optional[Tuple[Exception, List[InboundItem]]]:
    """Process ``items`` once; None on success, else (error, uncommitted items)."""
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
    """Process a batch; isolate and charge failures per item (see module docstring)."""
    outcome = attempt_batch(daemon, items)
    if outcome is None:
        return
    error, uncommitted = outcome
    if len(items) == 1:
        for item in uncommitted:
            record_item_failure(daemon, item, error)
        return
    # Even a single leftover is retried alone: the item that raised may have
    # committed itself first (a launching command), leaving an innocent one.
    log("Retrying %d uncommitted item(s) one at a time" % len(uncommitted))
    for index, item in enumerate(uncommitted):
        if not daemon.running:
            release(daemon, uncommitted[index:])
            return
        single_outcome = attempt_batch(daemon, [item])
        if single_outcome is not None and single_outcome[1]:
            record_item_failure(daemon, item, single_outcome[0])


def release(daemon, items: List[InboundItem]) -> None:
    """Hand uncommitted items back to their transports for redelivery."""
    for transport_name, transport in daemon._transports.items():
        owned = [item for item in items if item.transport_name == transport_name]
        if owned:
            transport.release_items(owned)


def record_item_failure(daemon, item: InboundItem, error: Exception) -> None:
    """Charge one failed attempt; release the item, or dead-letter it at the limit."""
    key = item_key(item)
    attempts = daemon._item_attempts.pop(key, 0) + 1
    if attempts < MAX_ITEM_ATTEMPTS:
        if len(daemon._item_attempts) >= MAX_TRACKED_ITEM_FAILURES:
            daemon._item_attempts.pop(next(iter(daemon._item_attempts)))
        daemon._item_attempts[key] = attempts
        log("Item %s:%s failed (%s), attempt %d/%d; released for redelivery" % (
            key[0], key[1], type(error).__name__, attempts, MAX_ITEM_ATTEMPTS))
        release(daemon, [item])
        return
    dead_letter(daemon, item, error)


def dead_letter(daemon, item: InboundItem, error: Exception) -> None:
    """Notify the item's own conversation once, then commit it so it never returns."""
    key = item_key(item)
    log("Dead-lettering item %s:%s after %d failed attempts (last: %s)" % (
        key[0], key[1], MAX_ITEM_ATTEMPTS, type(error).__name__))
    try:
        daemon._sink_for_item(item).send_text(DEAD_LETTER_NOTICE)
    except Exception as notify_error:
        log("Dead-letter notice failed for %s:%s: %s" % (key[0], key[1], type(notify_error).__name__))
    try:
        daemon._commit_item(item)
    except Exception as commit_error:
        log("Dead-letter commit failed for %s:%s: %s" % (key[0], key[1], type(commit_error).__name__))
        # Keep it at the limit so its next failure dead-letters straight away.
        daemon._item_attempts[key] = MAX_ITEM_ATTEMPTS - 1
        release(daemon, [item])
