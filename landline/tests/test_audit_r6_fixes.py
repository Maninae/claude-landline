"""Audit round 6: an unannounced block reaches Telegram only on proof (its result's
``origin.runId`` names a Telegram task's owed report), folds into a web-bound block answer on
the web, and announcement hygiene. Unit-sized; the real orderings are in
``test_pump_cli_captures.py``. Synthetic content."""

from unittest.mock import patch

from landline.claude import pump as pump_module
from landline.claude.pump import JOINED_ANSWER_NOTICE
from landline.tests.test_pump_real_orderings import RealOrderingCase, echo, task_notification, task_started
from landline.tests.test_stream_pump import _assistant_text, _init_event, _result_event


def started(uuid, **extra):
    event = {"type": "command_lifecycle", "command_uuid": uuid, "state": "started"}
    event.update(extra)
    return event


def run_started(task_id):
    return dict(task_started(task_id), run_id="run-" + task_id, is_backgrounded=True)


def run_done(task_id, status="completed"):
    return dict(task_notification(task_id), run_id="run-" + task_id, status=status)


def reported(body, task_id=None, origin=True):
    event = _result_event(body)
    if origin:
        event["origin"] = {"kind": "task-notification", "producer": "session-task"}
        if task_id is not None:
            event["origin"]["runId"] = "run-" + task_id
    return event


class TestProofForTelegram(RealOrderingCase):
    def own_turn(self, sender, *inside, text="reply"):
        handle = self.register(sender)
        self.feed(started(handle.message_uuid), _init_event(), echo(handle), *inside,
                  _assistant_text("m-" + text, text), _result_event(text))
        self.assertTrue(handle.done.wait(2))
        return handle

    def owed(self):
        self.settle()
        return [task_id for task_id, _ in self.pump._finished_task_senders]

    def test_a_late_monitor_line_without_a_run_fails_private_and_leaves_the_report_owed(self):
        self.own_turn(self.web, run_started("mon"), text="watching")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        self.feed(run_done("mon", status="stopped"), run_done("tgjob"),   # the expiry shape
                  _init_event(), _assistant_text("l1", "late line"), reported("late line"),
                  _init_event(), _assistant_text("r1", "tg job report"), reported("tg job report", "tgjob"))
        self.assertTrue(self.telegram.wait_for(("text", "tg job report")))
        self.assertIn("late line", self.texts(self.web))
        self.assertNotIn("late line", self.texts(self.telegram))
        self.assertEqual(self.owed(), [])

    def test_a_held_block_that_folded_in_a_web_task_fails_private(self):
        self.own_turn(self.web, run_started("web1"), text="watching")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        fold = {"type": "user", "isReplay": True, "uuid": "harness-fold", "message": {"role": "user", "content":
                "<task-notification>\n<task-id>web1</task-id>\n</task-notification>"}}
        self.feed(run_done("tgjob"), run_done("web1"), _init_event(), fold,
                  _assistant_text("r1", "mixed report"), reported("mixed report", "tgjob"))
        self.assertTrue(self.web.wait_for(("text", "mixed report")))
        self.assertNotIn("mixed report", self.texts(self.telegram))

    def test_a_result_with_no_origin_at_all_drops_the_oldest_telegram_entry(self):
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        self.feed(run_done("tgjob"), _init_event(), _assistant_text("r1", "unproven"), reported("unproven", origin=False))
        self.assertTrue(self.web.wait_for(("text", "unproven")))
        self.assertEqual(self.owed(), [])   # the queue stays in step on a CLI without origin

    def test_with_no_telegram_report_owed_nothing_is_held(self):
        self.own_turn(self.web, run_started("web1"), text="web started")
        self.feed(run_done("web1"), _init_event(), _assistant_text("r1", "web report"))
        self.assertTrue(self.web.wait_for(("text", "web report")))   # streamed before its result

    def test_f1_a_telegram_message_folded_into_a_web_report_block_gets_the_notice(self):
        self.own_turn(self.web, run_started("web1"), text="web started")
        self.feed(run_done("web1"), _init_event(), _assistant_text("r1", "web report part"))
        self.settle()
        handle = self.register(self.telegram)
        self.feed(started(handle.message_uuid), echo(handle), _assistant_text("r2", "PONG and the rest"),
                  reported("PONG and the rest", "web1"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, JOINED_ANSWER_NOTICE)
        self.assertEqual(self.texts(self.telegram), [JOINED_ANSWER_NOTICE])
        self.assertTrue(self.web.wait_for(("text", "PONG and the rest")))

    # n18 / n19 / n20: announcement hygiene.

    def test_n18_an_unknown_announced_uuid_fails_private_and_takes_no_report(self):
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        self.feed(run_done("tgjob"), started("never-sent"), _init_event(),
                  _assistant_text("u1", "unknown command"), _result_event("unknown command"))
        self.assertTrue(self.web.wait_for(("text", "unknown command")))
        self.assertEqual(self.owed(), ["tgjob"])

    def test_n19_an_announcement_of_an_answered_message_is_stale(self):
        self.own_turn(self.web, text="hello")
        tg = self.own_turn(self.telegram, text="pong")
        self.feed(started(tg.message_uuid), _init_event(), _assistant_text("s1", "stale"), _result_event("stale"))
        self.assertTrue(self.web.wait_for(("text", "stale")))
        self.assertNotIn("stale", self.texts(self.telegram))

    def test_n19_a_duplicated_announcement_sends_one_notice(self):
        self.own_turn(self.web, text="hello")
        web_handle = self.register(self.web)
        web_handle.done.set()
        tg_handle = self.register(self.telegram)
        self.feed(started(web_handle.message_uuid), started(tg_handle.message_uuid), started(tg_handle.message_uuid),
                  _init_event(), echo(tg_handle), _assistant_text("j1", "joined"), _result_event("joined"))
        self.assertTrue(tg_handle.done.wait(2))
        self.assertEqual(self.texts(self.telegram).count(JOINED_ANSWER_NOTICE), 1)

    def test_n20_announcements_between_blocks_are_capped(self):
        self.own_turn(self.web, text="hello")
        self.feed(*[started("flood-%d" % index) for index in range(5000)])
        self.settle()
        self.assertLessEqual(len(self.pump._announced_uuids), pump_module.MAX_ANNOUNCED_UUIDS)

    def test_n17_one_warning_when_a_cli_writes_no_lifecycle(self):
        with patch("landline.claude.pump.log") as fake_log:
            for index in range(3):
                handle = self.register(self.telegram)
                self.feed(_init_event(), echo(handle), _assistant_text("n%d" % index, "x"), _result_event("x"))
                self.assertTrue(handle.done.wait(2))
        warnings = [call for call in fake_log.call_args_list if "no command_lifecycle" in str(call)]
        self.assertEqual(len(warnings), 1)

    def test_an_unannounced_block_that_opens_with_the_telegram_echo_is_still_handed_over(self):
        # A missed announcement (never seen): the echo opens the block, so it is the message's own.
        self.own_turn(self.web, text="hello")
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), _assistant_text("t1", "TG REPLY"), _result_event("TG REPLY"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, "TG REPLY")
        self.assertEqual(self.texts(self.telegram), ["TG REPLY"])
