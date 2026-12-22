"""Telegram poller health: the network-outage alert latch and the in-process poller swap.

Used only by ``TelegramTransport`` (``adapter.py``), which owns the poller,
the swap rate limit and the recovery counter.

- The latch outlives poller swaps (it is held by the transport, not the
  poller), so a swap mid-outage never re-fires the alert.
- A swap carries the cursor, the dedup set, and the queued payloads to the
  replacement: at-least-once across the swap, never a double-process.
- ``send_network_alert`` and ``time`` are module globals looked up at call
  time so tests can patch them here.

Python 3.9, stdlib only.
"""

import time
from typing import Any, Callable, List, Optional

from landline import config
from landline.runtime.logging import log
from landline.runtime import notifications
from landline.runtime.notifications import send_network_alert


class NetworkOutageLatch:
    """At most one network alert per outage incident.

    Attributes:
        outage_start_at: wall-clock start of the current outage (seeds
            replacement pollers so they report the true duration); None when healthy.
        alert_sent_at: when the last alert fired; with
            ``NETWORK_ALERT_MIN_INTERVAL_SECONDS`` a floor in case a reset is missed.

    - Both methods run on the poller thread: O(1), and ``send_network_alert``
      is async (osascript on its own thread).
    """

    def __init__(self) -> None:
        self.outage_start_at: Optional[float] = None
        self.alert_sent_at: Optional[float] = None

    def on_network_error(self, outage_seconds: float) -> None:
        """Record the outage; fire the alert once it passes POLL_ERROR_ALERT_AFTER."""
        now = time.time()
        if self.outage_start_at is None:
            self.outage_start_at = now - max(outage_seconds, 0.0)
        if outage_seconds < config.POLL_ERROR_ALERT_AFTER:
            return
        if self.alert_sent_at is not None:
            if now - self.alert_sent_at < config.NETWORK_ALERT_MIN_INTERVAL_SECONDS:
                return
        self.alert_sent_at = now
        send_network_alert(outage_seconds)

    def on_network_recovered(self) -> None:
        """First successful poll after an outage: the next outage starts fresh."""
        self.outage_start_at = None
        self.alert_sent_at = None


def swap_poller(
    old: Any,
    make_poller: Callable[..., Any],
    outage_start_at: Optional[float],
) -> Any:
    """Signal-stop ``old`` and return a NOT-yet-started replacement carrying its state.

    Args:
        old: the stalled BackgroundPoller.
        make_poller: builds a poller with the transport's callbacks wired;
            receives ``initial_last_processed_update_id`` and
            ``initial_network_failure_start_at``.
        outage_start_at: the latch's outage start, seeded into the new poller.
    Returns:
        The new poller; the caller installs it, then calls ``start()``.

    - ``signal_stop`` not ``stop``: joining a stalled poller would stall the main loop.
    - Dedup is seeded with the old set PLUS the forwarded ids: an update can
      land in the queue between the dedup snapshot and the drain.
    """
    old.signal_stop()
    with old._last_processed_update_id_lock:
        old_cursor = old._last_processed_update_id
    old_dedup = old.snapshot_dedup_ids()
    orphaned_updates = old.drain()
    new_poller = make_poller(
        initial_last_processed_update_id=old_cursor,
        initial_network_failure_start_at=outage_start_at,
    )
    forwarded_ids: List[int] = [
        update["update_id"] for update in orphaned_updates
        if isinstance(update, dict) and isinstance(update.get("update_id"), int)
    ]
    new_poller.load_dedup_ids(list(old_dedup) + forwarded_ids)
    if orphaned_updates:
        forwarded = new_poller.preload_queue(orphaned_updates)
        log(
            f"Poller swap: forwarded {forwarded} in-flight update(s) "
            f"from old poller's queue"
        )
    return new_poller


def alert_foreign_chat_once(already_sent: bool) -> bool:
    """One health alert per process when owner-identity messages arrive from another chat.

    Returns the new "sent" latch (always True); a failed alert is logged by class only.
    """
    if already_sent:
        return True
    try:
        notifications.send_health_alert(
            subject="telegram-foreign-chat",
            body=("Ignoring owner messages from a chat other than the owner chat; "
                  "check the Telegram chat id in Keychain."),
        )
    except Exception as alert_error:
        log(f"Foreign-chat alert failed: {type(alert_error).__name__}")
    return True
