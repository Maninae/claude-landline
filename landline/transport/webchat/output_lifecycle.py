"""Output lifecycle for ``WebChatTransport``: outbox replay, stop flush, stuck-writer notice.

A mixin so the transport keeps its state on one object while this file owns
what happens to queued web output across starts and stops:

- First activation: replay the outbox saved at the last stop
  (``pending_writes``), BEFORE the open-turn repair is queued.
- Stop: end the turn cut off by the stop (reason "restart"), clear receipts
  left at RECEIVED, give the writers ``WRITER_FLUSH_SECONDS`` to land, stop
  them, and save what is still un-landed to the outbox. If that save fails,
  one health alert with the count.
- Poll thread: when the owner sink's writer head has been failing for
  ``WRITER_STUCK_NOTICE_SECONDS``, tell the owner once per failure streak
  (and at most once per ``WRITER_STUCK_NOTICE_COOLDOWN_SECONDS``; an outage
  that starts inside the cool-down is told once it ends, not never).
- A saved outbox that is REFUSED is moved aside (kept), not replayed, with
  one health alert. One that hits a read error stays in place and is retried
  from the poll tick (``OUTBOX_RETRY_BACKOFF_SECONDS``); after
  ``OUTBOX_RETRY_ALERT_AFTER`` failed reads, one health alert. A late replay
  repairs open turns and forces a lock publish, like the start path.

Expects on ``self``: ``chat_dir``, ``_hooks``, ``_sinks``, ``_sinks_lock``,
``_monotonic``, ``_open_turns_repaired``, ``_writer_stuck_notified``,
``_last_writer_stuck_notice_at``, ``_outbox_replayed``, ``_outbox_retry_at``,
``_outbox_retry_failures``, ``sink_for``, ``_publish_lock_state``.
Python 3.9, stdlib only.
"""

from landline.runtime.logging import log
from landline.runtime.notifications import send_health_alert
from landline.transport.webchat import pending_writes, upkeep
from landline.transport.webchat.capabilities import OWNER_CONVERSATION_ID, TRANSPORT_NAME

WRITER_FLUSH_SECONDS = 3.0
# Waits before retry 1, 2, ... of an outbox that could not be read; the last repeats.
OUTBOX_RETRY_BACKOFF_SECONDS = (2.0, 4.0, 8.0, 16.0, 30.0, 60.0)
OUTBOX_RETRY_ALERT_AFTER = 5
RECOVERED_TURN_END_REASON = "recovered"
WRITER_STUCK_NOTICE_SECONDS = 30.0
WRITER_STUCK_NOTICE_COOLDOWN_SECONDS = 600.0
STOP_TURN_END_REASON = "restart"
WRITER_STUCK_OWNER_NOTICE = (
    "Web chat replies are not reaching the chat: its event log has refused writes for "
    "over 30 seconds. They are kept in order and will appear once it accepts writes again."
)
OUTBOX_ALERT_TEXT = (
    "%d web chat event(s) queued at this stop could not be saved and are lost "
    "(the chat folder was not writable or private). Older saved events, if any, are kept."
)
OUTBOX_RETRY_ALERT_TEXT = (
    "The saved web chat outbox still cannot be read after several tries. It is kept on disk "
    "and retried; events queued at the next stop are appended to it."
)
OUTBOX_UNREADABLE_ALERT_TEXT = (
    "The saved web chat outbox could not be read (wrong owner, mode or type, or unreadable). "
    "It was not replayed and was kept on disk for inspection."
)


class OutputLifecycleMixin:
    """Queued web output across starts, stops and long log outages."""

    def _replay_outbox_once(self) -> bool:
        """First activation only: queue the outbox saved at the last stop; True when it replayed.

        A replay may carry turns and bubbles from before the stop, so the caller
        then forces one fresh lock publish: the core's current state lands last.
        """
        if self._outbox_replayed:
            return False
        outcome = pending_writes.replay_at_start(self.chat_dir, self.sink_for(OWNER_CONVERSATION_ID))
        # A stuck or unreadable outbox is retried from the poll tick (and merged at stop).
        self._outbox_replayed = outcome not in (pending_writes.OUTBOX_STUCK, pending_writes.OUTBOX_RETRY)
        if outcome in (pending_writes.OUTBOX_MOVED_ASIDE, pending_writes.OUTBOX_STUCK):
            self._send_health_alert("webchat-outbox-unreadable", OUTBOX_UNREADABLE_ALERT_TEXT)
        if not self._outbox_replayed:
            self._schedule_outbox_retry()
        return outcome == pending_writes.OUTBOX_REPLAYED

    def _schedule_outbox_retry(self) -> None:
        self._outbox_retry_failures += 1
        backoff = OUTBOX_RETRY_BACKOFF_SECONDS[
            min(self._outbox_retry_failures, len(OUTBOX_RETRY_BACKOFF_SECONDS)) - 1]
        self._outbox_retry_at = self._monotonic() + backoff
        if self._outbox_retry_failures == OUTBOX_RETRY_ALERT_AFTER:
            self._send_health_alert("webchat-outbox-unreadable", OUTBOX_RETRY_ALERT_TEXT)

    def _outbox_retry_tick(self) -> None:
        """Poll thread: retry an outbox that could not be read at start (backoff, then one alert)."""
        if self._outbox_replayed or self._outbox_retry_at is None or self._monotonic() < self._outbox_retry_at:
            return
        if self._replay_outbox_once():
            log("webchat: the outbox was read on retry %d; replaying it" % self._outbox_retry_failures)
            upkeep.close_turns_left_open(self.sink_for(OWNER_CONVERSATION_ID), RECOVERED_TURN_END_REASON)
            self._publish_lock_state(force=True)   # the core's state lands after the replay

    def _send_health_alert(self, subject: str, body: str) -> None:
        try:
            send_health_alert(subject=subject, body=body)
        except Exception as alert_error:
            log("webchat: health alert failed: %s" % type(alert_error).__name__)

    def _stop_output(self) -> None:
        """End the cut-off turn, flush (bounded), stop the writers, save the rest."""
        with self._sinks_lock:
            sinks = list(self._sinks.values())
        deadline = self._monotonic() + WRITER_FLUSH_SECONDS
        for sink in sinks:
            sink.end_at_stop(STOP_TURN_END_REASON)
        for sink in sinks:
            sink.flush(max(0.0, deadline - self._monotonic()))
        for sink in sinks:
            sink.writer.stop()
        lost = pending_writes.persist_at_stop(
            self.chat_dir, [sink.writer for sink in sinks], replay_queued=self._outbox_replayed)
        if lost:
            self._send_health_alert("webchat-outbox", OUTBOX_ALERT_TEXT % lost)

    def _writer_health_tick(self) -> None:
        """Poll thread: tell the owner once when the log has refused writes too long."""
        failing_for = self.sink_for(OWNER_CONVERSATION_ID).writer.head_failing_seconds()
        if failing_for < WRITER_STUCK_NOTICE_SECONDS:
            self._writer_stuck_notified = False
            return
        if self._writer_stuck_notified:
            return
        now = self._monotonic()
        last = self._last_writer_stuck_notice_at
        if last is not None and now - last < WRITER_STUCK_NOTICE_COOLDOWN_SECONDS:
            return     # not latched: this outage is told once the cool-down passes
        self._writer_stuck_notified = True
        self._last_writer_stuck_notice_at = now
        log("webchat: event log refusing writes for %.0f s; telling the owner" % failing_for)
        notify = self._hooks.notify_owner if self._hooks is not None else None
        if notify is None:
            return
        try:
            notify(TRANSPORT_NAME, WRITER_STUCK_OWNER_NOTICE)
        except Exception as notify_error:
            log("webchat: owner notice failed: %s" % type(notify_error).__name__)
