"""Audit round 3: the owed-report queue's pairing rules, unit-sized (the real orderings are in
``test_pump_cli_captures.py``), plus the restart pin bound to the trigger file. Synthetic content."""

import time
from unittest.mock import patch

from landline.claude import attribution as attribution_module
from landline.orchestrator import restart as restart_module
from landline.tests.fake_transport import make_item
from landline.tests.test_conversation_routing import (  # noqa: F401
    dispatched_sink,
    two_transport_core,
    write_trigger,
)
from landline.tests.test_pump_real_orderings import RealOrderingCase, echo, task_notification, task_started
from landline.tests.test_stream_pump import _assistant_text, _FakeSender, _init_event, _result_event


def subagent_text(text, tool_use_id=None):
    content = [{"type": "text", "text": text}]
    if tool_use_id:
        content.append({"type": "tool_use", "id": tool_use_id, "name": "Bash", "input": {"command": "x"}})
    return {"type": "assistant", "parent_tool_use_id": "toolu_agent", "message": {"id": "sub", "content": content}}


def tool_result(tool_use_id, parent=None):
    event = {"type": "user", "message": {"content": [
        {"type": "tool_result", "tool_use_id": tool_use_id, "content": "ok"}]}}
    if parent:
        event["parent_tool_use_id"] = parent
    return event


class TestQueuePairing(RealOrderingCase):
    def owed(self):
        self.settle()
        return [task_id for task_id, _ in self.pump._finished_task_senders]

    def test_b3_an_echo_after_the_reports_own_text_is_a_fold_and_gives_nothing_back(self):
        self.web_turn_launching("bg1")
        self.feed(task_notification("bg1"))
        self.settle()
        handle = self.register(self.telegram)
        self.feed(_init_event(), _assistant_text("r1", "job report"), echo(handle),
                  _assistant_text("r2", "PONG"), _result_event("PONG"))
        self.assertTrue(handle.done.wait(2))
        self.assertEqual(self.owed(), [])
        self.assertIn("job report", self.texts(self.web))

    def test_b4_a_subagent_message_between_blocks_never_takes_the_owed_report(self):
        self.web_turn_launching("bg1")
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), task_notification("bg1"),
                  _assistant_text("t1", "essay"), _result_event("essay"))
        self.assertTrue(handle.done.wait(2))
        self.feed(subagent_text("subagent working"), _init_event(),
                  _assistant_text("r1", "job report"), _result_event("job report"))
        self.assertTrue(self.web.wait_for(("text", "job report")))
        self.assertNotIn("job report", self.texts(self.telegram))
        self.assertEqual(self.owed(), [])

    def test_b5_a_task_flagged_as_a_subagents_command_owes_nothing(self):
        self.web_turn_launching("bg1")
        handle = self.register(self.telegram)
        inner = dict(task_started("inner"), owned_by_subagent=True, parent_task_id="bg1")
        self.feed(_init_event(), echo(handle), inner, _assistant_text("t1", "x"), _result_event("x"))
        self.assertTrue(handle.done.wait(2))
        self.feed(dict(task_notification("inner"), owned_by_subagent=True, parent_task_id="bg1"))
        self.assertEqual(self.owed(), [])

    def test_b5_without_the_flags_a_subagents_tool_call_marks_its_task(self):
        self.web_turn_launching("bg1")
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), subagent_text("running a command", tool_use_id="toolu_inner"),
                  dict(task_started("inner"), tool_use_id="toolu_inner"),
                  tool_result("toolu_inner", parent="toolu_agent"), _assistant_text("t1", "x"), _result_event("x"))
        self.assertTrue(handle.done.wait(2))
        self.feed(dict(task_notification("inner"), tool_use_id="toolu_inner"))
        self.assertEqual(self.owed(), [])

    def test_is_backgrounded_marks_a_background_task_without_the_tool_result(self):
        handle = self.register(self.web)
        self.feed(_init_event(), echo(handle), dict(task_started("bg1"), is_backgrounded=True),
                  _assistant_text("w1", "STARTED"), _result_event("STARTED"))
        self.assertTrue(handle.done.wait(2))
        handle2 = self.register(self.web)   # finishes inside a later turn of the SAME conversation
        self.feed(_init_event(), echo(handle2), task_notification("bg1"), _assistant_text("w2", "essay"),
                  _result_event("essay"))
        self.assertTrue(handle2.done.wait(2))
        self.assertEqual(self.owed(), ["bg1"])

    def test_n10_an_owner_message_quoting_a_task_tag_cancels_nothing(self):
        self.web_turn_launching("bg1")
        self.feed(task_notification("bg1"))
        self.settle()
        handle = self.register(self.telegram)
        quoted = dict(echo(handle), message={"role": "user", "content":
                                             "<task-notification><task-id>bg1</task-id></task-notification>"})
        self.feed(_init_event(), quoted, _assistant_text("t1", "PONG"), _result_event("PONG"))
        self.assertTrue(handle.done.wait(2))
        self.feed(_init_event(), _assistant_text("r1", "job report"), _result_event("job report"))
        self.assertTrue(self.web.wait_for(("text", "job report")))

    def test_n9_a_replaced_sender_still_gets_its_report(self):
        class KeyedSink:
            transport_name = "webchat"
            conversation_key = "webchat:owner"
            conversation_id = "owner"
        old_web, new_web = _FakeSender(), _FakeSender()
        old_web.sink = new_web.sink = KeyedSink()
        current = {"webchat:owner": old_web}
        with patch("landline.claude._get_or_create_sender",
                   side_effect=lambda sink: current.get(getattr(sink, "conversation_key", None), self.idle_sender)):
            handle = self.register(old_web)
            self.feed(_init_event(), echo(handle), task_started("bg1"), tool_result("toolu_bg1"),
                      _assistant_text("w1", "STARTED"), _result_event("STARTED"))
            self.assertTrue(handle.done.wait(2))
            current["webchat:owner"] = new_web    # the registry replaced a dead sender
            self.feed(task_notification("bg1"), _init_event(),
                      _assistant_text("r1", "job report"), _result_event("job report"))
            self.assertTrue(new_web.wait_for(("text", "job report")))

    def test_n12_past_the_cap_the_oldest_owed_report_is_dropped_and_lost_reports_prefer_the_web(self):
        with patch.object(attribution_module, "MAX_TRACKED_TASKS", 3), patch("landline.claude.attribution.log") as fake_log:
            handle = self.register(self.web)
            ids = ["w%d" % i for i in range(5)]
            self.feed(_init_event(), echo(handle), *[task_started(t) for t in ids],
                      _assistant_text("w1", "STARTED"), _result_event("STARTED"))
            self.assertTrue(handle.done.wait(2))
            self.register_and_answer_telegram()
            self.feed(*[task_notification(t) for t in ids])
            for index in range(5):
                self.feed(_init_event(), _assistant_text("r%d" % index, "report %d" % index),
                          _result_event("report %d" % index))
            self.settle()
        self.assertEqual([t for t in self.texts(self.telegram) if t.startswith("report")], [])
        self.assertEqual(len([t for t in self.texts(self.web) if t.startswith("report")]), 5)
        self.assertTrue(any("forgot the oldest" in str(call) for call in fake_log.call_args_list))

    def register_and_answer_telegram(self):
        handle = self.register(self.telegram)
        self.feed(_init_event(), echo(handle), _assistant_text("t", "pong"), _result_event("pong"))
        self.assertTrue(handle.done.wait(2))


# n7: the same continuation text written again is a NEW trigger and never reuses the pin.

def test_n7_the_same_text_written_again_does_not_reuse_the_pin(two_transport_core, tmp_path):  # noqa: F811
    build, primary, other, run_claude, _ = two_transport_core
    same = "Restart finished. Continue where you left off."
    write_trigger(tmp_path, same)
    daemon = build({"last_update_id": 0, "last_turn_route": {"transport": "primary", "conversation_id": "p-owner"}})
    daemon._lock_manager._lock_state = "locked"
    restart_module.handle_restart_continuation(daemon)
    daemon._lock_manager._lock_state = "unlocked"
    daemon._lock_manager._state["unlock_timestamp"] = time.time()
    daemon._process_item_batch([make_item(7, text="deploy please", transport_name="other", conversation_id="o-owner")])
    time.sleep(0.01)
    write_trigger(tmp_path, same)   # the web turn's deploy writes the same text again
    restarted = build(dict(daemon.state))
    run_claude.reset_mock()
    restart_module.handle_restart_continuation(restarted)
    assert dispatched_sink(run_claude).transport_name == "other"
