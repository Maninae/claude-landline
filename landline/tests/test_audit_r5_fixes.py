"""Audit round 5: attribution by Claude Code's ``command_lifecycle`` announcements ("Telegram only
on proof"), unit-sized. Real orderings are in ``test_pump_cli_captures.py``. Synthetic content."""

from landline.claude.pump import JOINED_ANSWER_NOTICE
from landline.tests.test_pump_real_orderings import RealOrderingCase, echo, task_notification, task_started
from landline.tests.test_stream_pump import _assistant_text, _init_event, _result_event


def started(uuid, **extra):
    event = {"type": "command_lifecycle", "command_uuid": uuid, "state": "started"}
    event.update(extra)
    return event


class TestLifecycleAttribution(RealOrderingCase):
    def own_turn(self, sender, *inside, text="reply"):
        handle = self.register(sender)
        self.feed(started(handle.message_uuid), _init_event(), echo(handle), *inside,
                  _assistant_text("m-" + text, text), _result_event(text))
        self.assertTrue(handle.done.wait(2))
        return handle

    def test_a_pending_turn_never_completes_on_a_block_announced_for_nobody(self):
        self.own_turn(self.web, task_started("w1"), text="STARTED")
        self.feed(task_notification("w1"))
        handle = self.register(self.web)
        self.feed(_init_event(), _assistant_text("r1", "job report"), _result_event("job report"))
        self.settle()
        self.assertFalse(handle.done.is_set())
        self.feed(started(handle.message_uuid), _init_event(), echo(handle), _assistant_text("a1", "the answer"),
                  _result_event("the answer"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, "the answer")

    def test_a_scheduled_prompt_fails_private_and_takes_no_owed_report(self):
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, dict(task_started("t1"), run_id="run-t1"), text="started")
        report_result = dict(_result_event("tg job report"), origin={"kind": "task-notification", "runId": "run-t1"})
        self.feed(dict(task_notification("t1"), run_id="run-t1"),
                  {"type": "command_lifecycle", "state": "started",
                   "command_uuid": "cron-1", "wakeup_source": "schedule_wakeup"},
                  _init_event(), _assistant_text("c1", "cron fired"), _result_event("cron fired"),
                  _init_event(), _assistant_text("r1", "tg job report"), report_result)
        self.assertTrue(self.telegram.wait_for(("text", "tg job report")))
        self.assertIn("cron fired", self.texts(self.web))
        self.assertNotIn("cron fired", self.texts(self.telegram))

    def test_an_unproven_block_fails_private_while_a_telegram_report_is_owed(self):
        self.own_turn(self.web, task_started("w1"), text="web started")
        self.own_turn(self.telegram, task_started("t1"), text="tg started")
        self.feed(task_notification("t1"), _init_event(), _assistant_text("r1", "unannounced block"),
                  _result_event("unannounced block"))
        self.assertTrue(self.web.wait_for(("text", "unannounced block")))
        self.assertNotIn("unannounced block", self.texts(self.telegram))

    def test_a_started_inside_an_open_block_is_a_fold_not_the_next_block(self):
        self.own_turn(self.web, text="hello")
        handle = self.register(self.telegram)
        self.feed(_init_event(), _assistant_text("r1", "line"), started(handle.message_uuid), echo(handle),
                  _assistant_text("r2", "PONG"), _result_event("PONG"))
        self.assertTrue(handle.done.wait(2))
        self.feed(_init_event(), _assistant_text("u1", "later block"), _result_event("later block"))
        self.assertTrue(self.web.wait_for(("text", "later block")))   # not carried to Telegram

    def test_joined_web_and_telegram_messages_answer_on_the_web_with_a_notice_on_telegram(self):
        self.own_turn(self.web, text="hello")
        web_handle = self.register(self.web)
        web_handle.done.set()   # a web turn that ended early (an error) while its message stayed queued
        tg_handle = self.register(self.telegram)
        self.feed(started(web_handle.message_uuid), started(tg_handle.message_uuid), _init_event(),
                  echo(tg_handle, "both texts joined"), _assistant_text("j1", "joined answer"),
                  _result_event("joined answer"))
        self.assertTrue(tg_handle.done.wait(2))
        self.assertEqual(tg_handle.final_result, JOINED_ANSWER_NOTICE)
        self.assertTrue(self.web.wait_for(("text", "joined answer")))
        self.assertEqual(self.texts(self.telegram), [JOINED_ANSWER_NOTICE])

    def test_joined_with_the_web_turn_pending_the_web_turn_gets_the_answer(self):
        tg_handle = self.register(self.telegram)
        tg_handle.done.set()   # a Telegram turn that ended early while its message stayed queued
        web_handle = self.register(self.web)
        self.feed(started(tg_handle.message_uuid), started(web_handle.message_uuid), _init_event(),
                  echo(web_handle), _assistant_text("j1", "joined answer"), _result_event("joined answer"))
        self.assertTrue(web_handle.done.wait(2))
        self.assertEqual(web_handle.final_result, "joined answer")
        self.assertEqual(self.texts(self.telegram), [JOINED_ANSWER_NOTICE])
