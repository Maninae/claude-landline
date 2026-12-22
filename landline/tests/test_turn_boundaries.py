"""Turn boundaries: the pump queues start/end markers, the sender orders them after content.

- Pump: every block that opens with a sender gets exactly one start and one
  end, on result, unsolicited close, zero-turn pseudo-results, EOF and read
  errors, and the end comes after the block's final flush.
- Sender: ``turn_boundary`` flushes status then text, then calls
  ``sink.turn_boundary``; a raising sink is logged and never kills the worker.
"""

import re
import threading
import time
from unittest.mock import patch

from landline.claude.pump import TurnHandle
from landline.claude.sender import StreamSender
from landline.tests.sink_helpers import make_telegram_sink
from landline.tests.test_stream_pump import (
    _PumpTestCase,
    _assistant_text,
    _init_event,
    _result_event,
    _zero_turn_result,
)
from landline.transport.base import StatusKind, StatusLine

TURN_ID_PATTERN = re.compile(r"[0-9a-f]{12}")
WAIT_SECONDS = 2.0


class BoundarySender:
    """Pump-side fake sender that records boundaries alongside content ops."""

    def __init__(self):
        self.ops = []
        self.lock = threading.Lock()

    def _add(self, op):
        with self.lock:
            self.ops.append(op)

    def text(self, delta):
        self._add(("text", delta))

    def status(self, line):
        self._add(("status", line.label))

    def flush(self):
        self._add(("flush", None))

    def turn_boundary(self, turn_id, started):
        self._add(("start" if started else "end", turn_id))

    def snapshot(self):
        with self.lock:
            return list(self.ops)

    def wait_for_count(self, op_name, count):
        deadline = time.time() + WAIT_SECONDS
        while time.time() < deadline:
            if sum(1 for name, _ in self.snapshot() if name == op_name) >= count:
                return True
            time.sleep(0.01)
        return False


def assert_balanced(test_case, ops):
    """Every start has exactly one later end with the same id, none dangling."""
    open_ids = []
    seen_ids = set()
    for name, value in ops:
        if name == "start":
            test_case.assertRegex(value, TURN_ID_PATTERN)
            test_case.assertNotIn(value, seen_ids)
            seen_ids.add(value)
            open_ids.append(value)
        elif name == "end":
            test_case.assertIn(value, open_ids)
            open_ids.remove(value)
    test_case.assertEqual(open_ids, [])


class TestPumpBoundaries(_PumpTestCase):
    def test_dispatched_turn_start_then_content_then_flush_then_end(self):
        sender = BoundarySender()
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_assistant_text("m1", "hello"))
        self.proc.stdout.feed_event(_result_event("hello"))
        self.assertTrue(handle.done.wait(WAIT_SECONDS))
        ops = sender.snapshot()
        names = [name for name, _ in ops]
        self.assertEqual(names, ["start", "text", "flush", "end"])
        assert_balanced(self, ops)

    def test_end_is_queued_before_the_handle_completes(self):
        sender = BoundarySender()
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_result_event("tail only"))
        self.assertTrue(handle.done.wait(WAIT_SECONDS))
        # done.set() runs after the end marker on the pump thread.
        self.assertEqual(sender.snapshot()[-1][0], "end")

    def test_unsolicited_block_gets_its_own_pair(self):
        idle_sender = BoundarySender()
        with patch("landline.claude._get_or_create_sender", return_value=idle_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_assistant_text("m1", "background done"))
            self.proc.stdout.feed_event(_result_event("background done"))
            self.assertTrue(idle_sender.wait_for_count("end", 1))
        names = [name for name, _ in idle_sender.snapshot()]
        self.assertEqual(names, ["start", "text", "flush", "end"])

    def test_zero_turn_pseudo_result_never_double_ends(self):
        sender = BoundarySender()
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_zero_turn_result())
        self._settle()
        self.assertFalse(handle.done.is_set())
        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_assistant_text("m1", "PONG"))
        self.proc.stdout.feed_event({"type": "result", "subtype": "success",
                                     "result": "PONG", "num_turns": 1})
        self.assertTrue(handle.done.wait(WAIT_SECONDS))
        ops = sender.snapshot()
        self.assertEqual([name for name, _ in ops if name in ("start", "end")],
                         ["start", "end", "start", "end"])
        assert_balanced(self, ops)

    def test_eof_mid_turn_ends_the_turn_after_the_flush(self):
        sender = BoundarySender()
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_assistant_text("m1", "partial"))
        self._settle()
        self.proc.stdout.close()
        self.assertTrue(handle.done.wait(WAIT_SECONDS))
        ops = sender.snapshot()
        self.assertEqual([name for name, _ in ops], ["start", "text", "flush", "end"])

    def test_read_error_mid_turn_ends_the_turn(self):
        sender = BoundarySender()
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.feed_event(_init_event())
        self._settle()
        self.proc.stdout.feed_error(ValueError("I/O operation on closed file"))
        self.assertTrue(handle.done.wait(WAIT_SECONDS))
        self.assertIsNotNone(handle.error)
        assert_balanced(self, sender.snapshot())
        self.assertEqual(sender.snapshot()[-1][0], "end")

    def test_eof_in_unsolicited_block_ends_it(self):
        idle_sender = BoundarySender()
        with patch("landline.claude._get_or_create_sender", return_value=idle_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_assistant_text("m1", "half"))
            self._settle()
            self.proc.stdout.close()
            self.assertTrue(idle_sender.wait_for_count("end", 1))
        assert_balanced(self, idle_sender.snapshot())

    def test_registered_but_never_started_turn_gets_no_markers(self):
        sender = BoundarySender()
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.close()
        self.assertTrue(handle.done.wait(WAIT_SECONDS))
        self.assertEqual([name for name, _ in sender.snapshot()], ["flush"])

    def test_back_to_back_turns_each_balanced(self):
        sender = BoundarySender()
        for index in range(3):
            handle = TurnHandle()
            self.pump.register_turn(handle, sender)
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_assistant_text("m%d" % index, "reply %d" % index))
            self.proc.stdout.feed_event(_result_event("reply %d" % index))
            self.assertTrue(handle.done.wait(WAIT_SECONDS))
        ops = sender.snapshot()
        self.assertEqual(sum(1 for name, _ in ops if name == "start"), 3)
        assert_balanced(self, ops)


class RecordingSink:
    """Sink fake for the real StreamSender: records calls in order."""

    conversation_id = "conv"
    conversation_key = "fake:conv"

    def __init__(self, raise_on_boundary=False):
        self.calls = []
        self.raise_on_boundary = raise_on_boundary
        self.lock = threading.Lock()

    def _add(self, call):
        with self.lock:
            self.calls.append(call)

    def send_text(self, markdown):
        self._add(("text", markdown))

    def send_status(self, lines):
        self._add(("status", [line.label for line in lines]))

    def turn_boundary(self, turn_id, started):
        if self.raise_on_boundary:
            raise RuntimeError("secret body must not be logged")
        self._add(("start" if started else "end", turn_id))

    def snapshot(self):
        with self.lock:
            return list(self.calls)


def wait_for_calls(sink, expected_count):
    """Poll the recording sink until it has ``expected_count`` calls (no fixed sleeps)."""
    deadline = time.time() + WAIT_SECONDS
    while len(sink.snapshot()) < expected_count:
        if time.time() > deadline:
            raise AssertionError("sink saw %d calls, wanted %d" % (len(sink.snapshot()), expected_count))
        time.sleep(0.01)


class TestSenderBoundaries:
    def test_end_lands_after_the_last_bubble_and_status(self):
        sink = RecordingSink()
        # Long windows: only the boundary itself can flush the buckets in time.
        sender = StreamSender(sink, text_window=30.0, status_window=30.0)
        try:
            sender.turn_boundary("aaaaaaaaaaaa", True)
            sender.status(StatusLine(StatusKind.TOOL, label="Shell"))
            sender.text("the reply")
            sender.status(StatusLine(StatusKind.NOTICE, label="(Paused.)"))
            sender.turn_boundary("aaaaaaaaaaaa", False)
            wait_for_calls(sink, 5)
            assert sink.snapshot() == [
                ("start", "aaaaaaaaaaaa"),
                ("status", ["Shell"]),
                ("text", "the reply"),
                ("status", ["(Paused.)"]),
                ("end", "aaaaaaaaaaaa"),
            ]
        finally:
            sender.close()

    def test_raising_sink_boundary_is_logged_by_class_and_worker_survives(self, tmp_path):
        sink = RecordingSink(raise_on_boundary=True)
        sender = StreamSender(sink, text_window=0.01, status_window=0.01)
        try:
            for _ in range(5):
                sender.turn_boundary("bbbbbbbbbbbb", True)
            sender.text("still delivered")
            sender.flush()
            wait_for_calls(sink, 1)
            sender.close()
            assert not sender.worker_alive
            assert sink.snapshot() == [("text", "still delivered")]
            assert sender._consecutive_emit_failures == 0
            daemon_log = (tmp_path / "daemon.log").read_text()
            assert "turn_boundary error: RuntimeError" in daemon_log
            assert "secret body" not in daemon_log
        finally:
            sender.close()

    def test_boundary_on_closed_sender_is_dropped(self):
        sink = RecordingSink()
        sender = StreamSender(sink)
        sender.close()
        sender.turn_boundary("cccccccccccc", False)
        assert sink.snapshot() == []
