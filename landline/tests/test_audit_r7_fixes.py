"""Audit round 7: folds into held blocks decided at the result, a report's own nested job, owed
entries matched by run id, and the origin test for an echo that opens a block. Unit-sized; the
real orderings (``foldtg``, ``nestjob``) are in ``test_pump_cli_captures.py``. Synthetic content."""

from landline.claude.pump import JOINED_ANSWER_NOTICE
from landline.tests.test_audit_r6_fixes import reported, run_done, run_started, started
from landline.tests.test_pump_real_orderings import RealOrderingCase, echo
from landline.tests.test_stream_pump import _assistant_text, _init_event, _result_event


def tool_call(tool_id):
    return {"type": "assistant", "parent_tool_use_id": None, "message": {
        "id": "call-" + tool_id, "content": [{"type": "tool_use", "id": tool_id, "name": "Bash", "input": {}}]}}


def fold_tag(task_id):
    return {"type": "user", "isReplay": True, "uuid": "harness-" + task_id, "message": {"role": "user", "content":
            "<task-notification>\\n<task-id>%s</task-id>\\n</task-notification>" % task_id}}


class TestR7(RealOrderingCase):
    def own_turn(self, sender, *inside, text="reply"):
        handle = self.register(sender)
        self.feed(started(handle.message_uuid), _init_event(), echo(handle), *inside,
                  _assistant_text("m-" + text, text), _result_event(text))
        self.assertTrue(handle.done.wait(2))
        return handle

    def owed(self):
        self.settle()
        return [task_id for task_id, _ in self.pump._finished_task_senders]

    def test_s3_a_telegram_message_folded_into_telegrams_own_report_answers_on_telegram(self):
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        self.feed(run_done("tgjob"), _init_event(), tool_call("toolu_sleep"))
        self.settle()
        handle = self.register(self.telegram)
        self.feed(started(handle.message_uuid), echo(handle), _assistant_text("r1", "PONG and the job report"),
                  reported("PONG and the job report", "tgjob"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, "PONG and the job report")
        self.assertIn("PONG and the job report", self.texts(self.telegram))
        self.assertNotIn(JOINED_ANSWER_NOTICE, self.texts(self.telegram))
        self.assertEqual(self.owed(), [])

    def test_s3_a_web_message_folded_into_a_held_telegram_report_answers_on_the_web(self):
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        self.feed(run_done("tgjob"), _init_event(), tool_call("toolu_sleep"))
        self.settle()
        handle = self.register(self.web)
        self.feed(started(handle.message_uuid), echo(handle), _assistant_text("r1", "web answer and the tg report"),
                  reported("web answer and the tg report", "tgjob"))
        self.assertTrue(handle.done.wait(2))
        self.assertIn("web answer and the tg report", self.texts(self.web))
        self.assertNotIn("web answer and the tg report", self.texts(self.telegram))
        self.assertEqual(self.owed(), [])

    def test_n24_a_report_folding_in_its_own_nested_job_still_reaches_telegram(self):
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        self.feed(run_done("tgjob"), _init_event(), tool_call("toolu_nested"), run_started("nested"),
                  run_done("nested"), fold_tag("nested"), _assistant_text("r1", "both jobs done"),
                  reported("both jobs done", "tgjob"))
        self.assertTrue(self.telegram.wait_for(("text", "both jobs done")))
        self.assertNotIn("both jobs done", self.texts(self.web))

    def test_n25_owed_entries_are_matched_by_run_id(self):
        # One task id, two runs owed to two conversations, reported out of order.
        # Each run is launched by its own tool call in its own block, as real launches are.
        self.own_turn(self.web, tool_call("toolu_agent"), dict(run_started("agent"), run_id="run-web"), text="web run")
        self.feed(dict(run_done("agent"), run_id="run-web"))
        self.own_turn(self.telegram, tool_call("toolu_agent"), dict(run_started("agent"), run_id="run-tg"), text="tg run")
        self.feed(dict(run_done("agent"), run_id="run-tg"))
        web_report = dict(_result_event("web run report"), origin={"kind": "task-notification", "runId": "run-web"})
        tg_report = dict(_result_event("tg run report"), origin={"kind": "task-notification", "runId": "run-tg"})
        self.feed(_init_event(), _assistant_text("b", "tg run report"), tg_report,
                  _init_event(), _assistant_text("a", "web run report"), web_report)
        self.assertTrue(self.telegram.wait_for(("text", "tg run report")))
        self.assertNotIn("web run report", self.texts(self.telegram))
        self.assertIn("web run report", self.texts(self.web))
        self.assertEqual(self.owed(), [])

    def test_n28_an_echo_before_a_web_reports_first_assistant_event_is_a_fold_answered_on_the_web(self):
        self.own_turn(self.web, run_started("web1"), text="web started")
        self.feed(run_done("web1"), _init_event())
        self.settle()
        handle = self.register(self.telegram)
        self.feed(echo(handle), _assistant_text("r1", "PONG plus the web job report"),
                  reported("PONG plus the web job report", "web1"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, JOINED_ANSWER_NOTICE)
        self.assertNotIn("PONG plus the web job report", self.texts(self.telegram))
        self.assertTrue(self.web.wait_for(("text", "PONG plus the web job report")))

    def test_n28_a_missed_announcement_still_answers_on_its_own_block(self):
        # The result of a message's own block carries no origin (275 of 275 real own blocks).
        self.own_turn(self.web, text="hello")
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), _assistant_text("t1", "TG REPLY"), _result_event("TG REPLY"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, "TG REPLY")
        self.assertEqual(self.texts(self.telegram), ["TG REPLY"])
        self.assertNotIn("TG REPLY", self.texts(self.web))

    def test_n26_a_held_block_past_its_bound_fails_private_and_streams_there(self):
        from unittest.mock import patch
        from landline.claude import pump_state
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        with patch.object(pump_state, "MAX_HELD_OPS", 5), patch("landline.claude.pump_state.log") as fake_log:
            self.feed(run_done("tgjob"), _init_event(),
                      *[_assistant_text("h%d" % index, "held part %d" % index) for index in range(8)])
            self.assertTrue(self.web.wait_for(("text", "held part 7")))   # released before the result
            self.feed(reported("held part 7", "tgjob"))
            self.settle()
        self.assertEqual([t for t in self.texts(self.telegram) if t.startswith("held part")], [])
        self.assertEqual(len([c for c in fake_log.call_args_list if "passed its bound" in str(c)]), 1)
        self.assertEqual(self.owed(), [])

    def test_n26_the_byte_bound_also_releases_private(self):
        from unittest.mock import patch
        from landline.claude import pump_state
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        with patch.object(pump_state, "MAX_HELD_BYTES", 50):
            self.feed(run_done("tgjob"), _init_event(), _assistant_text("big", "x" * 60))
            self.assertTrue(self.web.wait_for(("text", "x" * 60)))
            self.feed(reported("x" * 60, "tgjob"))
            self.settle()
        self.assertNotIn("x" * 60, self.texts(self.telegram))

    def test_n26_a_telegram_message_folded_into_an_overflowed_block_gets_the_notice(self):
        from unittest.mock import patch
        from landline.claude import pump_state
        self.own_turn(self.web, text="hello")
        self.own_turn(self.telegram, run_started("tgjob"), text="tg started")
        with patch.object(pump_state, "MAX_HELD_OPS", 3):
            self.feed(run_done("tgjob"), _init_event(), tool_call("toolu_sleep"),
                      *[_assistant_text("h%d" % index, "part %d" % index) for index in range(5)])
            self.settle()
            handle = self.register(self.telegram)
            self.feed(started(handle.message_uuid), echo(handle), _assistant_text("r1", "PONG"),
                      reported("PONG", "tgjob"))
            self.assertTrue(handle.done.wait(2))
        self.assertEqual(handle.final_result, JOINED_ANSWER_NOTICE)
        self.assertNotIn("PONG", self.texts(self.telegram))
        self.assertTrue(self.web.wait_for(("text", "PONG")))
