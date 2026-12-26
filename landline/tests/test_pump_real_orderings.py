"""Background-report routing on the event orderings real Claude Code produces.

Each scenario replays, with synthetic text, the ORDER of events captured from
the real ``claude`` binary (stream-json, ``--replay-user-messages``):

- idle:   a web turn launches a background task; it finishes while idle; a
          separate report block follows. The report goes to the web.
- stream: the task finishes while a Telegram turn is streaming (no tool
          call); the notification arrives INSIDE that turn; the report is a
          separate block after it. The report goes to the web.
- busy:   the task finishes while a Telegram turn waits on a tool; Claude Code
          FOLDS the report into that turn (a ``<task-notification>`` replay)
          and no report block follows. Nothing can be split out (documented
          limit); the queued route must not leak into the next block.
- race:   a Telegram message is written right after the notification; the
          report block (no echo) comes first, then the message's own block
          with its echo. The report goes to the web, the reply to Telegram,
          and the dispatched turn completes on its own block.
"""

import time
import unittest
from unittest.mock import patch

from landline.claude.pump import StreamPump, TurnHandle
from landline.tests.sink_helpers import make_telegram_sink
from landline.tests.test_stream_pump import _assistant_text, _FakeProc, _FakeSender, _init_event, _result_event


def named_sender(transport_name):
    sender = _FakeSender()
    sender.sink = type("FakeSinkName", (), {"transport_name": transport_name})()
    return sender


def task_started(task_id):
    return {"type": "system", "subtype": "task_started", "task_id": task_id, "tool_use_id": "toolu_" + task_id}


def task_notification(task_id):
    return {"type": "system", "subtype": "task_notification", "task_id": task_id,
            "status": "completed", "tool_use_id": "toolu_" + task_id}


def echo(handle, text="the owner's message"):
    return {"type": "user", "isReplay": True, "uuid": handle.message_uuid,
            "message": {"role": "user", "content": text}}


def folded_notification(task_id):
    """Claude Code feeding a finished task into the running turn (no uuid of ours)."""
    return {"type": "user", "isReplay": True, "uuid": "harness-" + task_id, "message": {"role": "user", "content": (
        "<task-notification>\n<task-id>%s</task-id>\n<status>completed</status>\n</task-notification>" % task_id)}}


class RealOrderingCase(unittest.TestCase):
    def setUp(self):
        self.proc = _FakeProc()
        self.pump = StreamPump(self.proc)
        self.idle_sender = named_sender("telegram")
        patcher = patch("landline.claude._get_or_create_sender", return_value=self.idle_sender)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self._teardown)
        self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
        self.web = named_sender("webchat")
        self.telegram = named_sender("telegram")

    def _teardown(self):
        self.proc.stdout.close()
        self.pump._thread.join(timeout=2)

    def feed(self, *events):
        for event in events:
            self.proc.stdout.feed_event(event)

    def register(self, sender):
        handle = TurnHandle()
        handle.message_uuid = "uuid-%f" % time.time()
        self.pump.register_turn(handle, sender)
        return handle

    def web_turn_launching(self, task_id):
        handle = self.register(self.web)
        self.feed(_init_event(), echo(handle), task_started(task_id),
                  _assistant_text("w1", "STARTED"), _result_event("STARTED"))
        self.assertTrue(handle.done.wait(2))

    def texts(self, sender):
        return [delta for op, delta in sender.snapshot() if op == "text"]

    def settle(self):
        deadline = time.time() + 2
        while not self.proc.stdout._q.empty() and time.time() < deadline:
            time.sleep(0.01)
        time.sleep(0.1)


class TestRealOrderings(RealOrderingCase):
    def test_idle_report_goes_to_the_launching_web_turn(self):
        self.web_turn_launching("bg1")
        self.feed(task_notification("bg1"), _init_event(),
                  _assistant_text("r1", "job report"), _result_event("job report"))
        self.assertTrue(self.web.wait_for(("text", "job report")))
        self.assertNotIn("job report", self.texts(self.idle_sender))

    def test_stream_notification_inside_a_telegram_turn_still_reports_to_the_web(self):
        self.web_turn_launching("bg1")
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), task_notification("bg1"),
                  _assistant_text("t1", "an essay"), _result_event("an essay"))
        self.assertTrue(handle.done.wait(2))
        self.feed(_init_event(), _assistant_text("r1", "job report"), _result_event("job report"))
        self.assertTrue(self.web.wait_for(("text", "job report")))
        self.assertNotIn("job report", self.texts(self.telegram) + self.texts(self.idle_sender))
        self.assertEqual(self.texts(self.telegram), ["an essay"])

    def test_busy_fold_into_the_telegram_turn_leaves_no_route_behind(self):
        self.web_turn_launching("bg1")
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), task_started("fg1"), task_notification("bg1"),
                  task_notification("fg1"), folded_notification("bg1"),
                  _assistant_text("t1", "FGDONE"), _result_event("FGDONE"))
        self.assertTrue(handle.done.wait(2))
        # The next Telegram turn opens straight on Telegram: the web sender sees nothing at all.
        before = list(self.web.snapshot())
        handle2 = self.register(self.telegram)
        self.feed(_init_event(), echo(handle2), _assistant_text("t2", "next reply"), _result_event("next reply"))
        self.assertTrue(handle2.done.wait(2))
        self.settle()
        self.assertEqual(self.web.snapshot(), before)
        self.assertEqual(handle2.final_result, "next reply")

    def test_race_report_block_before_the_dispatched_turn_goes_to_the_web(self):
        self.web_turn_launching("bg1")
        self.feed(task_notification("bg1"))
        self.settle()
        handle = self.register(self.telegram)   # written 0 ms after the notification
        self.feed(_init_event(), _assistant_text("r1", "job report"), _result_event("job report"))
        self.feed(_init_event(), echo(handle), _assistant_text("t1", "PONG"), _result_event("PONG"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, "PONG")
        self.assertTrue(self.web.wait_for(("text", "job report")))
        self.assertEqual(self.texts(self.telegram), ["PONG"])

    def test_race_where_claude_answers_the_message_first_hands_the_block_back_by_echo(self):
        self.web_turn_launching("bg1")
        self.feed(task_notification("bg1"))
        self.settle()
        handle = self.register(self.telegram)
        # The first block is the dispatched turn after all: its echo arrives before any text.
        self.feed(_init_event(), echo(handle), _assistant_text("t1", "PONG"), _result_event("PONG"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, "PONG")
        self.settle()
        self.assertEqual(self.texts(self.telegram), ["PONG"])
        self.assertEqual(self.texts(self.web), ["STARTED"])

    def test_without_any_echo_seen_the_race_keeps_the_old_attribution(self):
        # A Claude Code that never echoes: never open a pending turn's block as a report (it could hang).
        handle = TurnHandle()
        self.pump.register_turn(handle, self.web)
        self.feed(_init_event(), task_started("bg1"), _assistant_text("w1", "STARTED"), _result_event("STARTED"))
        self.assertTrue(handle.done.wait(2))
        self.feed(task_notification("bg1"))
        self.settle()
        handle2 = TurnHandle()
        self.pump.register_turn(handle2, self.telegram)
        self.feed(_init_event(), _assistant_text("t1", "reply"), _result_event("reply"))
        self.assertTrue(handle2.done.wait(2))
        self.assertEqual(handle2.final_result, "reply")
