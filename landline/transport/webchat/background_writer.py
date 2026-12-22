"""``OrderedEventWriter``: runs small chat-log writes on one background thread, in order.

The web sink's ``ack`` and ``send_typing`` are called from the main loop
(acks) and the typing thread. A log write can wait up to the event log's
lock timeout (another process holding ``events.lock``), so they must never
run on the main loop, where they would delay Telegram too.

- One daemon thread, started lazily, drains a FIFO queue: writes land in
  the order they were submitted.
- A failing job is logged by exception class only and never stops the thread.
- The queue is bounded (``MAX_PENDING_JOBS``): fire-and-forget receipts are
  dropped (counted in the log, once per burst) rather than growing without
  limit while the log is wedged.

Python 3.9, stdlib only.
"""

import queue
import threading
from typing import Callable, Optional

from landline.runtime.logging import log

MAX_PENDING_JOBS = 1000


class OrderedEventWriter:
    """FIFO background executor for fire-and-forget event-log writes."""

    def __init__(self, name: str) -> None:
        self._name = name
        self._jobs: "queue.Queue[Callable[[], None]]" = queue.Queue(maxsize=MAX_PENDING_JOBS)
        self._thread: Optional[threading.Thread] = None
        self._start_lock = threading.Lock()
        self._dropped = 0

    def submit(self, job: Callable[[], None]) -> None:
        """Queue ``job``; never blocks, never raises."""
        self._ensure_thread()
        try:
            self._jobs.put_nowait(job)
        except queue.Full:
            self._dropped += 1
            if self._dropped == 1:
                log("%s: background write queue full; dropping receipts" % self._name)

    def wait_idle(self, timeout: float = 5.0) -> bool:
        """Test helper: True once every queued job has run (or ``timeout`` passed)."""
        done = threading.Event()
        self.submit(done.set)
        return done.wait(timeout)

    def _ensure_thread(self) -> None:
        with self._start_lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._thread = threading.Thread(target=self._run, daemon=True, name=self._name)
            self._thread.start()

    def _run(self) -> None:
        while True:
            job = self._jobs.get()
            try:
                job()
            except Exception as job_error:
                log("%s: background write failed: %s" % (self._name, type(job_error).__name__))
            if self._dropped and self._jobs.empty():
                log("%s: dropped %d receipt write(s) while the queue was full" % (self._name, self._dropped))
                self._dropped = 0
