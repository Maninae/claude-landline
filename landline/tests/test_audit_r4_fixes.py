"""Audit round 4: fail private for blocks nobody can attribute, a task started again under the
same id, and a late echo naming its own conversation. Unit-sized; the real orderings are in
``test_pump_cli_captures.py``. Synthetic content."""

from unittest.mock import patch

from landline.claude import attribution as attribution_module
from landline.tests.test_pump_real_orderings import RealOrderingCase, echo, task_notification, task_started
from landline.tests.test_stream_pump import _assistant_text, _init_event, _result_event


def tool_call(name, tool_id):
    return {"type": "assistant", "parent_tool_use_id": None, "message": {
        "id": "call-" + tool_id, "content": [{"type": "tool_use", "id": tool_id, "name": name, "input": {}}]}}


class TestFailPrivate(RealOrderingCase):
    def telegram_turn(self, *inside, text="pong"):
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), *inside, _assistant_text("t-" + text, text), _result_event(text))
        self.assertTrue(handle.done.wait(2))
        return handle

    def web_turn(self, *inside, text="STARTED"):
        handle = self.register(self.web)
        self.feed(_init_event(), echo(handle), *inside, _assistant_text("w-" + text, text), _result_event(text))
        self.assertTrue(handle.done.wait(2))

    def unsolicited(self, text):
        self.feed(_init_event(), _assistant_text("u-" + text, text), _result_event(text))

    def test_an_unattributable_block_goes_to_the_web_once_the_web_ran_a_turn_here(self):
        self.web_turn(text="hello")
        self.telegram_turn()
        self.unsolicited("cron fired")
        self.assertTrue(self.web.wait_for(("text", "cron fired")))
        self.assertNotIn("cron fired", self.texts(self.telegram))

    def test_without_a_web_turn_on_this_process_the_last_dispatched_rule_stands(self):
        self.telegram_turn()
        self.unsolicited("cron fired")
        self.assertTrue(self.idle_sender.wait_for(("text", "cron fired")))
        self.assertEqual(self.texts(self.web), [])

    def test_a_telegram_launched_report_that_is_owed_still_goes_to_telegram(self):
        self.web_turn(text="hello")
        self.telegram_turn(task_started("tg1"), text="started")
        self.feed(task_notification("tg1"))
        self.unsolicited("tg job report")
        self.assertTrue(self.telegram.wait_for(("text", "tg job report")))
        self.assertNotIn("tg job report", self.texts(self.web))

    def test_past_the_cap_an_unattributable_report_fails_private(self):
        with patch.object(attribution_module, "MAX_TRACKED_TASKS", 2):
            self.web_turn(*[task_started("w%d" % i) for i in range(4)])
            self.telegram_turn()
            self.feed(*[task_notification("w%d" % i) for i in range(4)])
            for i in range(4):
                self.unsolicited("web report %d" % i)
            self.settle()
        self.assertEqual([t for t in self.texts(self.telegram) if t.startswith("web report")], [])
        self.assertEqual(len([t for t in self.texts(self.web) if t.startswith("web report")]), 4)

    def test_b7_a_task_started_again_without_its_own_tool_call_keeps_its_first_conversation(self):
        self.web_turn(task_started("agent1"))
        self.feed(task_notification("agent1"))
        self.unsolicited("first report")
        self.assertTrue(self.web.wait_for(("text", "first report")))
        # Started again INSIDE a Telegram turn, with no tool call of that turn behind it.
        self.telegram_turn(dict(task_started("agent1"), is_backgrounded=True), text="essay")
        self.feed(task_notification("agent1"))
        self.unsolicited("second report")
        self.assertTrue(self.web.wait_for(("text", "second report")))
        self.assertNotIn("second report", self.texts(self.telegram))

    def test_b7_a_task_resumed_by_another_conversations_own_tool_call_follows_that_turn(self):
        self.web_turn(task_started("agent1"))
        self.feed(task_notification("agent1"))
        self.unsolicited("first report")
        self.assertTrue(self.web.wait_for(("text", "first report")))
        self.telegram_turn(tool_call("SendMessage", "toolu_send"),
                           dict(task_started("agent1"), tool_use_id="toolu_send", is_backgrounded=True))
        self.feed(task_notification("agent1"))
        self.unsolicited("answer to telegram")
        self.assertTrue(self.telegram.wait_for(("text", "answer to telegram")))

    def test_b8_a_late_echo_points_its_block_at_its_own_conversation_and_gives_the_report_back(self):
        self.web_turn(task_started("w1"))
        self.telegram_turn(task_started("t1"), text="tg started")
        self.feed(task_notification("t1"))
        self.settle()
        handle = self.register(self.telegram)
        # The Telegram handle takes the Telegram job's report block (attribution race)...
        self.feed(_init_event(), _assistant_text("r1", "tg job report"), _result_event("tg job report"))
        self.assertTrue(handle.done.wait(2))
        # ...then the web job finishes and the message's own block opens, holding the web entry.
        self.feed(task_notification("w1"), _init_event(), echo(handle), _assistant_text("t2", "PONG"),
                  _result_event("PONG"))
        self.feed(_init_event(), _assistant_text("r2", "web job report"), _result_event("web job report"))
        self.assertTrue(self.web.wait_for(("text", "web job report")))
        self.assertIn("PONG", self.texts(self.telegram))
        self.assertNotIn("PONG", self.texts(self.web))
        self.assertNotIn("web job report", self.texts(self.telegram))
