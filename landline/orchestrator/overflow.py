"""The overflow cap: one drained batch keeps at most ``MAX_QUEUED_UPDATES`` items.

- One budget across every kind and transport, so photo spam can't bypass
  it. Counts items only: transport-local skips are consumed during drain and
  never use the budget.
- The notice goes to the owner conversation AND to every other conversation
  that lost items (each transport's own owner), never to a stranger (drained
  items are owner-verified).
- The owner notice is sent BEFORE the dropped items are committed. If it
  fails, the dropped items are RELEASED for redelivery (never left neither
  committed nor released). Other conversations' notices are best effort.
- Once the notice went out the dropped items are finished: a commit that
  fails is retried later by the main loop (``item_isolation``), never re-run.
"""

from typing import List

from landline.config import MAX_QUEUED_UPDATES
from landline.orchestrator import item_isolation
from landline.runtime.logging import log
from landline.transport.base import InboundItem


def apply_overflow_cap(daemon, items: List[InboundItem]) -> List[InboundItem]:
    """Keep the first ``MAX_QUEUED_UPDATES`` items; notify, then commit (or release) the rest."""
    if len(items) <= MAX_QUEUED_UPDATES:
        return items
    kept = items[:MAX_QUEUED_UPDATES]
    dropped = items[MAX_QUEUED_UPDATES:]
    notice = (
        f"(Received {len(items)} messages while busy — "
        f"processing the first {MAX_QUEUED_UPDATES}, "
        f"dropped {len(dropped)}.)"
    )
    owner_sink = daemon._owner_sink()
    try:
        owner_sink.send_text(notice)
    except Exception as overflow_notify_error:
        log(f"Failed to send the overflow notice ({type(overflow_notify_error).__name__}); "
            f"releasing {len(dropped)} dropped item(s) for redelivery")
        item_isolation.release(daemon, dropped)
        return kept
    notified_keys = {owner_sink.conversation_key}
    for dropped_item in dropped:
        sink = daemon._sink_for_item(dropped_item)
        if sink.conversation_key in notified_keys:
            continue
        notified_keys.add(sink.conversation_key)
        try:
            sink.send_text(notice)
        except Exception as notify_error:
            log(f"Overflow notice to {dropped_item.transport_name} failed: "
                f"{type(notify_error).__name__}")
    daemon._mark_finished(dropped)
    for dropped_item in dropped:
        item_isolation.commit_finished(daemon, dropped_item)
    return kept
