"""``FloodAlert``: tell the owner when a message flood blocks Telegram ``/pause`` mid-turn.

getUpdates returns at most 100 updates from the confirmed offset, and the
offset cannot move past the running turn's own (uncommitted) update. So 99
messages from anyone, sent during a turn, fill every page: the owner's
``/pause`` sits on page two and is not seen until the turn ends. The real fix
(a holdover file so the cursor can advance) is deferred; until then the
poller reports every page, and the owner hears about it:

- ``observe(True)`` for a full page with nothing new, ``observe(False)`` for
  any other page. A run of ``True`` is one incident: the first of each
  incident sends one health alert, at most one per ``FLOOD_ALERT_COOLDOWN_SECONDS``
  (an alert held by the cool-down goes out once it passes, while the incident lasts).
- Called on the poller thread; the alert itself is fire-and-forget (iMessage thread).

Python 3.9, stdlib only.
"""

import threading
import time
from typing import Callable, Optional

from landline.runtime.logging import log
from landline.runtime.notifications import send_health_alert

FLOOD_ALERT_COOLDOWN_SECONDS = 600.0
FLOOD_ALERT_TEXT = (
    "Telegram /pause is blocked by a message flood: a full page of messages is waiting behind "
    "the running turn. Use the web chat Stop to interrupt it."
)


class FloodAlert:
    """One health alert per flood incident, cooled down."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._in_incident = False
        self._alert_held = False
        self._last_alert_at: Optional[float] = None

    def observe(self, full_page_with_nothing_new: bool) -> None:
        """Poller callback, once per getUpdates page (never raises)."""
        try:
            with self._lock:
                if not full_page_with_nothing_new:
                    self._in_incident = False
                    self._alert_held = False
                    return
                if not self._in_incident:
                    self._in_incident = True
                    self._alert_held = True
                    log("Telegram: full getUpdates page with nothing new; /pause may be blocked")
                if not self._alert_held:
                    return
                now = self._clock()
                if self._last_alert_at is not None and now - self._last_alert_at < FLOOD_ALERT_COOLDOWN_SECONDS:
                    return
                self._alert_held = False
                self._last_alert_at = now
            send_health_alert(subject="telegram-pause-blocked", body=FLOOD_ALERT_TEXT)
        except Exception as alert_error:
            log("Flood alert failed: %s" % type(alert_error).__name__)
