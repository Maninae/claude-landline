"""Output follows the conversation that caused it: background task results and the restart continuation.

- Background work (``run_in_background`` Bash, a background subagent): Claude
  Code announces it with ``system/task_started`` (``task_id``) inside the
  turn that launched it, and ends it with ``system/task_notification`` before
  the unsolicited block that reports on it. That block goes to the sender of
  the LAUNCHING turn, not to whichever conversation dispatched last. Without
  a known task the old rule stands (the idle route: last dispatched).
- Restart continuation: every dispatch records its conversation in state
  (``state["last_turn_route"]``, saved before the turn starts), so a restart
  requested from inside a turn continues in that turn's conversation; only
  when that is unknown or its transport is not running does it fall back to
  the primary transport's owner conversation.
"""

import time
import unittest
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

import pytest

from landline.claude.dispatch import ClaudeStreamResult
from landline.claude.pump import StreamPump, TurnHandle
from landline.orchestrator import LandlineDaemon
from landline.orchestrator import restart as restart_module
from landline.tests.conftest import make_quiet_failure_tracker
from landline.tests.fake_transport import FakeTransport, make_item
from landline.tests.sink_helpers import make_telegram_sink
from landline.tests.test_stream_pump import (
    _assistant_text,
    _FakeProc,
    _FakeSender,
    _init_event,
    _result_event,
)


def named_sender(transport_name):
    """A ``_FakeSender`` whose sink names its transport (the pump reads ``sender.sink.transport_name``)."""
    sender = _FakeSender()
    sender.sink = type("FakeSinkName", (), {"transport_name": transport_name})()
    return sender


def task_started(task_id):
    return {"type": "system", "subtype": "task_started", "task_id": task_id,
            "tool_use_id": "toolu_" + task_id, "description": "background job"}


def task_done(task_id, status="completed"):
    return {"type": "system", "subtype": "task_notification", "task_id": task_id, "status": status}


class TestBackgroundOutputFollowsTheLaunchingTurn(unittest.TestCase):
    def setUp(self):
        self.proc = _FakeProc()
        self.pump = StreamPump(self.proc)
        self.idle_sender = _FakeSender()
        patcher = patch("landline.claude._get_or_create_sender", return_value=self.idle_sender)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self._teardown)
        self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))

    def _teardown(self):
        self.proc.stdout.close()
        self.pump._thread.join(timeout=2)

    def dispatched_turn(self, sender, text, events_inside=()):
        handle = TurnHandle()
        self.pump.register_turn(handle, sender)
        self.proc.stdout.feed_event(_init_event())
        for event in events_inside:
            self.proc.stdout.feed_event(event)
        self.proc.stdout.feed_event(_assistant_text("m-" + text, text))
        self.proc.stdout.feed_event(_result_event(text))
        self.assertTrue(handle.done.wait(2))

    def unsolicited_turn(self, text, before=(), inside=()):
        for event in before:
            self.proc.stdout.feed_event(event)
        self.proc.stdout.feed_event(_init_event())
        for event in inside:
            self.proc.stdout.feed_event(event)
        self.proc.stdout.feed_event(_assistant_text("bg-" + text, text))
        self.proc.stdout.feed_event(_result_event(text))

    def test_a_finished_task_reports_to_the_turn_that_started_it(self):
        web_sender, telegram_sender = _FakeSender(), _FakeSender()
        self.dispatched_turn(web_sender, "started a job", [task_started("t1")])
        self.dispatched_turn(telegram_sender, "unrelated telegram turn")
        self.unsolicited_turn("job finished", before=[task_done("t1")])
        self.assertTrue(web_sender.wait_for(("text", "job finished")))
        self.assertNotIn(("text", "job finished"), telegram_sender.snapshot())
        self.assertNotIn(("text", "job finished"), self.idle_sender.snapshot())

    def test_a_progress_heartbeat_does_not_claim_the_next_block(self):
        web_sender, telegram_sender = _FakeSender(), _FakeSender()
        self.dispatched_turn(web_sender, "started a job", [task_started("t1")])
        self.dispatched_turn(telegram_sender, "later turn")
        self.unsolicited_turn("something else", before=[task_done("t1", status="running")])
        self.assertTrue(self.idle_sender.wait_for(("text", "something else")))
        self.unsolicited_turn("job finished", before=[task_done("t1")])
        self.assertTrue(web_sender.wait_for(("text", "job finished")))

    def test_an_unknown_task_keeps_the_idle_route(self):
        web_sender = _FakeSender()
        self.dispatched_turn(web_sender, "no background work")
        self.unsolicited_turn("orphan result", before=[task_done("never-started")])
        self.assertTrue(self.idle_sender.wait_for(("text", "orphan result")))
        self.assertNotIn(("text", "orphan result"), web_sender.snapshot())

    def test_a_task_started_by_a_background_turn_reports_back_there(self):
        web_sender, telegram_sender = _FakeSender(), _FakeSender()
        self.dispatched_turn(web_sender, "first job", [task_started("t1")])
        self.dispatched_turn(telegram_sender, "telegram turn")
        # t1's report turn launches t2; t2's report must follow it to the web.
        self.unsolicited_turn("t1 done, starting t2", before=[task_done("t1")], inside=[task_started("t2")])
        self.assertTrue(web_sender.wait_for(("text", "t1 done, starting t2")))
        self.unsolicited_turn("t2 done", before=[task_done("t2")])
        self.assertTrue(web_sender.wait_for(("text", "t2 done")))
        self.assertNotIn(("text", "t2 done"), telegram_sender.snapshot())

    # Round 3 (review M2 / S1): the task route is honoured only between turns, and never sticks.

    def test_a_task_finishing_inside_a_turn_leaves_no_route_behind(self):
        telegram_sender, web_sender = _FakeSender(), _FakeSender()
        self.dispatched_turn(telegram_sender, "tg turn", [task_started("fg"), task_done("fg")])
        self.dispatched_turn(web_sender, "web turn")
        self.unsolicited_turn("untracked unsolicited")
        self.assertTrue(self.idle_sender.wait_for(("text", "untracked unsolicited")))
        self.assertNotIn(("text", "untracked unsolicited"), telegram_sender.snapshot())

    def test_a_report_block_taken_by_a_dispatched_turn_clears_the_route(self):
        web_sender, telegram_sender = _FakeSender(), _FakeSender()
        self.dispatched_turn(web_sender, "started a job", [task_started("t1")])
        self.proc.stdout.feed_event(task_done("t1"))
        # The next block is a dispatched Telegram turn (attribution race): it takes the block...
        self.dispatched_turn(telegram_sender, "telegram turn")
        # ...and a later untracked unsolicited block uses the idle route, not the stale web route.
        self.unsolicited_turn("later untracked")
        self.assertTrue(self.idle_sender.wait_for(("text", "later untracked")))
        self.assertNotIn(("text", "later untracked"), web_sender.snapshot())

    # Audit r2 (B2): Claude Code writes ONE report block per finished task (capture "two"),
    # so each block takes one owed report, oldest first.

    def test_two_tasks_from_two_conversations_each_report_to_their_own(self):
        web_sender, telegram_sender = named_sender("webchat"), named_sender("telegram")
        self.dispatched_turn(web_sender, "web job", [task_started("w")])
        self.dispatched_turn(telegram_sender, "tg job", [task_started("t")])
        self.unsolicited_turn("web job report", before=[task_done("w"), task_done("t")])
        self.unsolicited_turn("tg job report")
        self.assertTrue(web_sender.wait_for(("text", "web job report")))
        self.assertTrue(telegram_sender.wait_for(("text", "tg job report")))
        self.assertNotIn(("text", "web job report"), telegram_sender.snapshot())

    def test_two_tasks_from_the_same_conversation_report_there_twice(self):
        web_sender, other = named_sender("webchat"), named_sender("telegram")
        self.dispatched_turn(web_sender, "two jobs", [task_started("a"), task_started("b")])
        self.dispatched_turn(other, "tg turn")
        self.unsolicited_turn("first done", before=[task_done("a"), task_done("b")])
        self.unsolicited_turn("second done")
        self.assertTrue(web_sender.wait_for(("text", "second done")))
        self.assertNotIn(("text", "second done"), other.snapshot())

    def test_a_combined_report_takes_the_oldest_owed_route_and_leaves_the_rest_owed(self):
        # The CLI pads a combined report with one empty zero-turn block per extra task (captures
        # twoessay / threeessay), so this unpadded shape is synthetic: pinned so the rule is explicit.
        first, second = named_sender("webchat"), named_sender("other")
        self.dispatched_turn(first, "job one", [task_started("a")])
        self.dispatched_turn(second, "job two", [task_started("b")])
        self.unsolicited_turn("combined", before=[task_done("a"), task_done("b")])
        self.assertTrue(first.wait_for(("text", "combined")))
        self.unsolicited_turn("next unsolicited")
        self.assertTrue(second.wait_for(("text", "next unsolicited")))

    def test_the_task_memory_is_bounded(self):
        from landline.claude import pump as pump_module
        sender = _FakeSender()
        many = [task_started("t%d" % index) for index in range(pump_module.MAX_TRACKED_TASKS + 5)]
        self.dispatched_turn(sender, "lots of jobs", many)
        time.sleep(0.1)
        self.assertLessEqual(len(self.pump._task_senders), pump_module.MAX_TRACKED_TASKS)


def successful_turn(**kwargs):
    result = ClaudeStreamResult()
    result.session_id = "fake-session"
    result.streamed_text = "ok"
    result.final_result = "ok"
    return result


@pytest.fixture
def two_transport_core(tmp_path):
    """(build, primary, other, run_claude, saved_states): ``build(state)`` makes a daemon over both fakes."""
    primary, other = FakeTransport(name="primary", owner="p-owner"), FakeTransport(name="other", owner="o-owner")
    run_claude = MagicMock(side_effect=successful_turn)
    saved_states = []
    with ExitStack() as stack:
        for target, kwargs in (
            ("landline.orchestrator.daemon.save_state",
             {"side_effect": lambda state: saved_states.append(dict(state))}),
            ("landline.orchestrator.batch.log_conversation", {}),
            ("landline.orchestrator.batch.drain_inject_queue", {"return_value": ("", [])}),
            ("landline.claude.dispatch.save_state", {}),
            ("landline.claude.dispatch.log_conversation", {}),
            ("landline.claude.dispatch.get_context_percent", {"return_value": None}),
            ("landline.claude.dispatch.read_recent_conversation_history", {"return_value": ""}),
            ("landline.orchestrator.restart.WORKSPACE", {"new": tmp_path}),
            ("signal.signal", {}),
        ):
            stack.enter_context(patch(target, **kwargs))

        def build(state, transports=None):
            with patch("landline.orchestrator.daemon.load_state", return_value=state):
                daemon = LandlineDaemon(
                    run_claude_fn=run_claude, shutdown_hook=MagicMock(),
                    failure_tracker=make_quiet_failure_tracker(),
                    transport_factory=lambda context: transports or [primary, other],
                    primary_transport="primary")
            daemon._lock_manager._lock_state = "unlocked"
            daemon._lock_manager._state["unlock_timestamp"] = time.time()
            return daemon

        yield build, primary, other, run_claude, saved_states


def write_trigger(tmp_path, text="Deploy complete."):
    trigger = tmp_path / "cache" / "restart-continuation.txt"
    trigger.parent.mkdir(exist_ok=True)
    trigger.write_text(text)
    return trigger


def dispatched_sink(run_claude):
    call = run_claude.call_args
    return call.kwargs.get("sink") if "sink" in call.kwargs else call.args[1]


def test_every_dispatch_records_and_saves_its_conversation_first(two_transport_core):
    build, primary, other, run_claude, saved_states = two_transport_core
    daemon = build({"last_update_id": 0})
    daemon._process_item_batch([make_item(1, text="hi", transport_name="other", conversation_id="o-owner")])
    assert daemon.state["last_turn_route"] == {"transport": "other", "conversation_id": "o-owner"}
    assert any(state.get("last_turn_route") == {"transport": "other", "conversation_id": "o-owner"}
               for state in saved_states)


def test_the_continuation_replies_in_the_recorded_conversation(two_transport_core, tmp_path):
    build, primary, other, run_claude, _ = two_transport_core
    trigger = write_trigger(tmp_path)
    daemon = build({"last_update_id": 0, "last_turn_route": {"transport": "other", "conversation_id": "o-owner"}})
    restart_module.handle_restart_continuation(daemon)
    assert dispatched_sink(run_claude) is other.sink_for("o-owner")
    assert not trigger.exists()


@pytest.mark.parametrize("route", [
    None,
    {"transport": "gone", "conversation_id": "x"},
    {"transport": 3},
    "other",
])
def test_an_unknown_or_stopped_route_falls_back_to_the_owner_sink(two_transport_core, tmp_path, route):
    build, primary, other, run_claude, _ = two_transport_core
    write_trigger(tmp_path)
    state = {"last_update_id": 0}
    if route is not None:
        state["last_turn_route"] = route
    daemon = build(state)
    restart_module.handle_restart_continuation(daemon)
    assert dispatched_sink(run_claude) is primary.sink_for("p-owner")


def test_a_recorded_conversation_that_is_not_the_owner_uses_that_transports_owner(two_transport_core, tmp_path):
    build, primary, other, run_claude, _ = two_transport_core
    write_trigger(tmp_path)
    daemon = build({"last_update_id": 0, "last_turn_route": {"transport": "other", "conversation_id": "stale"}})
    restart_module.handle_restart_continuation(daemon)
    assert dispatched_sink(run_claude) is other.sink_for("o-owner")


def test_a_web_originated_restart_without_the_web_transport_running_uses_the_primary(two_transport_core, tmp_path):
    build, primary, other, run_claude, _ = two_transport_core
    write_trigger(tmp_path)
    daemon = build({"last_update_id": 0, "last_turn_route": {"transport": "other", "conversation_id": "o-owner"}},
                   transports=[primary])
    restart_module.handle_restart_continuation(daemon)
    assert dispatched_sink(run_claude) is primary.sink_for("p-owner")
