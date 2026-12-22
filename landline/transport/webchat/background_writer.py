"""``OrderedEventWriter``: runs every chat-log write on one background thread, in order.

Every ``WebChatSink`` write (bubbles, status, notices, typing, acks, turn
markers, lock publishes, restart repair) is a job queued here. The caller
never waits on ``events.lock`` and never sees a write error: queueing is the
"sent" point, like Telegram's persist-first spool (web output is at-least-once).

- One daemon thread, started lazily, drains a FIFO queue: jobs land in the
  order they were submitted.
- A failing job is retried IN PLACE (head of line, so nothing reorders) with
  backoff ``RETRY_BACKOFF_SECONDS``: a transient error (``is_transient``:
  a busy log lock, any ``OSError`` such as a not-yet-private dir) forever, until
  it succeeds or ``stop`` is called; any other error (a code bug) at most
  ``MAX_NON_TRANSIENT_ATTEMPTS`` times, then the job is dropped with a log line.
- The exception class is logged once per failure streak, plus one line when
  the streak ends. Never exception text (it can quote message content).
- The queue is unbounded on purpose (dropping is the bug); one log line when
  it passes ``PENDING_HIGH_WATER``.
- ``flush`` waits (bounded) until every queued job has finished.
- ``head_failing_seconds`` says how long the job at the head has been
  failing (the transport tells the owner when the log stays unwritable).
- ``stop`` waits for the thread to exit; a job that had not landed stays
  queued, and ``pending_jobs`` hands the un-landed jobs back (in order) so
  the transport can persist them. ``submit`` after ``stop`` is refused
  (logged once).

Python 3.9, stdlib only.
"""

import collections
import threading
import time
from typing import Callable, Deque, List, Optional

from landline.runtime.logging import log

# Wait before retry 1, 2, 3, ... of a failed job; the last value repeats.
RETRY_BACKOFF_SECONDS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.0)
MAX_NON_TRANSIENT_ATTEMPTS = 3
# Unbounded on purpose (dropping is the bug); log once past this depth.
PENDING_HIGH_WATER = 10000
# Longest ``stop`` waits for the thread to finish the attempt in hand.
STOP_JOIN_SECONDS = 3.0

Job = Callable[[], None]


class OrderedEventWriter:
    """FIFO background executor that retries each event-log write until it lands.

    Args:
        name: thread name and log prefix.
        is_transient: ``(exception) -> bool``; True means retry without limit.
    """

    def __init__(self, name: str, is_transient: Callable[[BaseException], bool],
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._name = name
        self._clock = clock
        self._head_failing_since: Optional[float] = None
        self._refused_after_stop_logged = False
        self._is_transient = is_transient
        self._jobs: Deque[Job] = collections.deque()
        self._condition = threading.Condition()
        self._unfinished = 0          # queued + running
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._high_water_logged = False

    def submit(self, job: Job) -> None:
        """Queue ``job``; never blocks on the log, never raises."""
        try:
            with self._condition:
                if self._stop_event.is_set():
                    if not self._refused_after_stop_logged:
                        self._refused_after_stop_logged = True
                        log("%s: chat write refused after stop" % self._name)
                    return
                self._jobs.append(job)
                self._unfinished += 1
                if self._unfinished > PENDING_HIGH_WATER and not self._high_water_logged:
                    self._high_water_logged = True
                    log("%s: over %d chat writes waiting; the event log is not accepting writes"
                        % (self._name, PENDING_HIGH_WATER))
                self._condition.notify_all()
            self._ensure_thread()
        except Exception as submit_error:
            log("%s: could not queue a chat write: %s" % (self._name, type(submit_error).__name__))

    @property
    def pending_count(self) -> int:
        with self._condition:
            return self._unfinished

    def head_failing_seconds(self) -> float:
        """How long the job at the head has been failing (0.0 when it is not)."""
        with self._condition:
            since = self._head_failing_since
        return 0.0 if since is None else max(0.0, self._clock() - since)

    def pending_jobs(self) -> List[Job]:
        """The jobs that have not landed, in order (call after ``stop``)."""
        with self._condition:
            return list(self._jobs)

    def flush(self, timeout: float = 5.0) -> bool:
        """Wait until every queued job has finished; True when idle within ``timeout``."""
        with self._condition:
            return self._condition.wait_for(lambda: self._unfinished == 0, timeout)

    def wait_idle(self, timeout: float = 5.0) -> bool:
        """Alias of ``flush`` (tests)."""
        return self.flush(timeout)

    def stop(self) -> None:
        """Stop retrying; wait (bounded) for the attempt in hand. Un-landed jobs stay queued."""
        self._stop_event.set()
        with self._condition:
            self._condition.notify_all()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(STOP_JOIN_SECONDS)

    def _ensure_thread(self) -> None:
        with self._condition:
            if self._stop_event.is_set():
                return
            if self._thread is not None and self._thread.is_alive():
                return
            self._thread = threading.Thread(target=self._run, daemon=True, name=self._name)
            self._thread.start()

    def _run(self) -> None:
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._jobs or self._stop_event.is_set())
                if self._stop_event.is_set():
                    return
                job = self._jobs[0]
            if not self._run_until_settled(job):
                return   # stopped before it landed: it stays queued for ``pending_jobs``
            with self._condition:
                self._jobs.popleft()
                self._unfinished -= 1
                if self._unfinished <= PENDING_HIGH_WATER // 2:
                    self._high_water_logged = False
                self._condition.notify_all()

    def _run_until_settled(self, job: Job) -> bool:
        """Run ``job`` until it succeeds or is given up on (True), or the writer stops (False)."""
        failures = 0
        while True:
            try:
                job()
                if failures:
                    log("%s: chat write succeeded after %d retr%s"
                        % (self._name, failures, "y" if failures == 1 else "ies"))
                self._set_head_failing_since(None)
                return True
            except Exception as job_error:
                failures += 1
                if failures == 1:
                    self._set_head_failing_since(self._clock())
                transient = self._is_transient(job_error)
                if failures == 1:
                    log("%s: chat write failed (%s); retrying in order"
                        % (self._name, type(job_error).__name__))
                if not transient and failures >= MAX_NON_TRANSIENT_ATTEMPTS:
                    log("%s: dropped one chat write after %d failures (%s)"
                        % (self._name, failures, type(job_error).__name__))
                    self._set_head_failing_since(None)
                    return True
            delay = RETRY_BACKOFF_SECONDS[min(failures, len(RETRY_BACKOFF_SECONDS)) - 1]
            if self._stop_event.wait(delay):
                return False

    def _set_head_failing_since(self, since: Optional[float]) -> None:
        with self._condition:
            self._head_failing_since = since
