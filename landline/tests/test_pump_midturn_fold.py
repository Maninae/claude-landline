"""Regression: a dispatched message Claude Code folds into a running background turn.

The 2026-12-25 hang. A background-task notification opened an unsolicited
block; while it was still running tools, an operator message was written to
stdin. Claude Code consumed that message INSIDE the running turn (at the next
tool boundary) and answered it there, so no new `system/init` .. `result`
block ever followed. The dispatched handle waited on a block that was never
coming, and every later message queued behind it until `/pause`.

The in-band signal: with `--replay-user-messages`, Claude Code echoes each
stdin message on stdout (`isReplay: true`, same `uuid` we sent) at the moment
it consumes it. An echo for the pending handle's uuid inside an open
unsolicited block means that block now carries the dispatched turn.
"""

import json
import threading
from unittest.mock import MagicMock, patch

from landline.claude.persistent import PersistentClaude
from landline.claude.pump import TurnHandle
from landline.tests.sink_helpers import make_telegram_sink
from landline.tests.test_stream_pump import (
    _FakeProc,
    _FakeSender,
    _PumpTestCase,
    _assistant_text,
    _init_event,
    _result_event,
)

OWNER_MESSAGE_UUID = "11111111-1111-4111-8111-111111111111"
OTHER_MESSAGE_UUID = "22222222-2222-4222-8222-222222222222"


class _MarkerSender(_FakeSender):
    """A fake sender that also records turn markers (and their ids)."""

    def __init__(self):
        super().__init__()
        self.turn_ids = []

    def turn_boundary(self, turn_id, started):
        with self._lock:
            self.ops.append(("turn", started))
            self.turn_ids.append((turn_id, started))


def _replay_event(message_uuid, text="Hello!"):
    return {
        "type": "user",
        "message": {"role": "user", "content": text},
        "parent_tool_use_id": None,
        "uuid": message_uuid,
        "isReplay": True,
    }


def _tool_use(msg_id, tool_id):
    return {
        "type": "assistant",
        "parent_tool_use_id": None,
        "message": {"id": msg_id, "content": [
            {"type": "tool_use", "id": tool_id, "name": "Bash",
             "input": {"command": "true"}},
        ]},
    }


def _tool_result(tool_id):
    return {
        "type": "user",
        "parent_tool_use_id": None,
        "message": {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": tool_id, "content": "ok"},
        ]},
    }


def _text_then_tool_use(msg_id, text, tool_id):
    """One assistant message that says something and then calls a tool."""
    event = _tool_use(msg_id, tool_id)
    event["message"]["content"].insert(0, {"type": "text", "text": text})
    return event


def _handle_for(message_uuid):
    handle = TurnHandle()
    handle.message_uuid = message_uuid
    return handle


class TestMessageFoldedIntoRunningBackgroundTurn(_PumpTestCase):
    def _open_background_block(self):
        """A background turn that is mid-tool-call, with no dispatch pending."""
        self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_tool_use("m1", "tool-1"))
        self._settle()

    def test_folded_message_completes_the_dispatched_handle(self):
        """The exact 2026-12-25 interleaving: one block, one result, no new init."""
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self._open_background_block()

            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)

            self.proc.stdout.feed_event(_tool_result("tool-1"))
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.feed_event(
                _assistant_text("m2", "Hello, and the task finished."))
            self.proc.stdout.feed_event(
                _result_event("Hello, and the task finished."))

            self.assertTrue(
                handle.done.wait(2),
                "dispatch hung: the folded message's block closed but the "
                "handle was left waiting for an init that never comes",
            )
        self.assertIsNone(handle.error)
        self.assertTrue(handle.saw_result)
        self.assertTrue(handle.saw_init)
        self.assertEqual(
            "".join(handle.streamed_parts),
            "Hello, and the task finished.")
        # Delivered once, and the slot is free for the next dispatch.
        texts = [op for op in chat_sender.snapshot() if op[0] == "text"]
        self.assertEqual(
            texts, [("text", "Hello, and the task finished.")])
        self.assertIsNone(self.pump._pending)

    def test_adoption_bumps_the_owned_progress_clock(self):
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self._open_background_block()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)
            handle.owned_last_active[0] = 0.0

            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self._settle()

        self.assertGreater(handle.owned_last_active[0], 0.0)

    def test_text_routed_before_the_fold_is_not_sent_twice(self):
        """Result text that was already delivered must not be re-sent as a tail."""
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_assistant_text("m1", "all done"))
            self._settle()

            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.feed_event(_result_event("all done"))

            self.assertTrue(handle.done.wait(2))
        texts = [op for op in chat_sender.snapshot() if op[0] == "text"]
        self.assertEqual(texts, [("text", "all done")])

    def test_fold_into_another_conversations_block_moves_the_stream(self):
        """The background block was routing to chat A; the message came from chat B."""
        idle_sender = _MarkerSender()
        dispatch_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=idle_sender):
            self._open_background_block()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, dispatch_sender)

            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.feed_event(_assistant_text("m2", "reply for B"))
            self.proc.stdout.feed_event(_result_event("reply for B"))
            self.assertTrue(handle.done.wait(2))

        # Chat A's turn is closed exactly once, with nothing of B's in it.
        idle_ops = idle_sender.snapshot()
        self.assertEqual(
            [op for op in idle_ops if op[0] == "turn"],
            [("turn", True), ("turn", False)])
        self.assertNotIn(("text", "reply for B"), idle_ops)
        # Chat B gets its own start, the reply, and one end.
        dispatch_ops = dispatch_sender.snapshot()
        self.assertEqual(
            [op for op in dispatch_ops if op[0] in ("turn", "text")],
            [("turn", True), ("text", "reply for B"), ("turn", False)])
        # Each conversation's end marker closes the id its start opened.
        for sender in (idle_sender, dispatch_sender):
            (start_id, _), (end_id, _) = sender.turn_ids
            self.assertEqual(start_id, end_id)
        self.assertNotEqual(idle_sender.turn_ids[0][0],
                            dispatch_sender.turn_ids[0][0])

    def test_text_before_the_fold_then_the_reply_each_arrive_once(self):
        """The shape Claude Code really emits: text + tool, result, echo, reply."""
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(
                _text_then_tool_use("m1", "Task done, checking.", "tool-1"))
            self._settle()

            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)
            self.proc.stdout.feed_event(_tool_result("tool-1"))
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.feed_event(_assistant_text("m2", "5"))
            self.proc.stdout.feed_event(_result_event("5"))
            self.assertTrue(handle.done.wait(2))

        texts = [op for op in chat_sender.snapshot() if op[0] == "text"]
        self.assertEqual(
            texts, [("text", "Task done, checking."), ("text", "5")])
        self.assertEqual("".join(handle.streamed_parts), "5")

    def test_zero_turn_result_on_an_adopted_block_completes_the_handle(self):
        """No later init is coming, so the keep-pending rule must not apply."""
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self._open_background_block()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            zero_turn_result = _result_event("")
            zero_turn_result["num_turns"] = 0
            self.proc.stdout.feed_event(zero_turn_result)

            self.assertTrue(handle.done.wait(2))
        self.assertTrue(handle.saw_result)

    def test_eof_right_after_adoption_completes_and_closes_the_turn(self):
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self._open_background_block()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.close()

            self.assertTrue(handle.done.wait(2))
        self.assertEqual(
            [op for op in chat_sender.snapshot() if op[0] == "turn"],
            [("turn", True), ("turn", False)])

    def test_eof_after_adoption_onto_another_conversation_closes_both(self):
        idle_sender = _MarkerSender()
        dispatch_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=idle_sender):
            self._open_background_block()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, dispatch_sender)
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.close()

            self.assertTrue(handle.done.wait(2))
        for sender in (idle_sender, dispatch_sender):
            self.assertEqual(
                [op for op in sender.snapshot() if op[0] == "turn"],
                [("turn", True), ("turn", False)])

    def test_stray_init_after_adoption_does_not_resend_delivered_text(self):
        """The re-anchor path keeps what was delivered before the fold."""
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_assistant_text("m1", "all done"))
            self._settle()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_result_event("all done"))

            self.assertTrue(handle.done.wait(2))
        texts = [op for op in chat_sender.snapshot() if op[0] == "text"]
        self.assertEqual(texts, [("text", "all done")])


class TestReplayThatMustNotAdopt(_PumpTestCase):
    def test_replay_with_a_different_uuid_leaves_the_handle_pending(self):
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self._settle()
            handle = _handle_for(OWNER_MESSAGE_UUID)
            self.pump.register_turn(handle, chat_sender)

            self.proc.stdout.feed_event(_replay_event(OTHER_MESSAGE_UUID))
            self.proc.stdout.feed_event(_assistant_text("m1", "background"))
            self.proc.stdout.feed_event(_result_event("background"))
            self._settle()
            self.assertFalse(handle.done.is_set())

            # The real turn follows under its own init, as before.
            self.proc.stdout.feed_event(_init_event())
            self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
            self.proc.stdout.feed_event(_assistant_text("m2", "mine"))
            self.proc.stdout.feed_event(_result_event("mine"))
            self.assertTrue(handle.done.wait(2))
        self.assertEqual("".join(handle.streamed_parts), "mine")

    def test_handle_without_a_uuid_never_adopts(self):
        """A handle built without a uuid keeps the next-init rule."""
        chat_sender = _MarkerSender()
        with patch("landline.claude._get_or_create_sender",
                   return_value=chat_sender):
            self.pump.set_idle_route(make_telegram_sink("tok", "chat1"))
            self.proc.stdout.feed_event(_init_event())
            self._settle()
            handle = TurnHandle()
            self.pump.register_turn(handle, chat_sender)

            replay_without_uuid = _replay_event(OWNER_MESSAGE_UUID)
            del replay_without_uuid["uuid"]
            self.proc.stdout.feed_event(replay_without_uuid)
            self.proc.stdout.feed_event(_result_event("background"))
            self._settle()
        self.assertFalse(handle.done.is_set())

    def test_replay_in_the_handles_own_block_changes_nothing(self):
        sender = _MarkerSender()
        handle = _handle_for(OWNER_MESSAGE_UUID)
        self.pump.register_turn(handle, sender)

        self.proc.stdout.feed_event(_init_event())
        self.proc.stdout.feed_event(_replay_event(OWNER_MESSAGE_UUID))
        self.proc.stdout.feed_event(_assistant_text("m1", "hello"))
        self.proc.stdout.feed_event(_result_event("hello"))

        self.assertTrue(handle.done.wait(2))
        self.assertEqual(
            [op for op in sender.snapshot() if op[0] in ("turn", "text")],
            [("turn", True), ("text", "hello"), ("turn", False)])


class TestStdinMessageCarriesItsUuid:
    def test_send_message_writes_the_uuid(self):
        pc = PersistentClaude()
        mock_proc = MagicMock()
        mock_proc.poll.return_value = None
        pc._proc = mock_proc

        pc.send_message("hello", message_uuid=OWNER_MESSAGE_UUID)

        written = json.loads(mock_proc.stdin.write.call_args[0][0])
        assert written["uuid"] == OWNER_MESSAGE_UUID
        assert written["message"]["content"] == "hello"

    def test_spawn_asks_claude_to_echo_stdin_messages(self, no_subprocess):
        pc = PersistentClaude()
        mock_proc = MagicMock()
        mock_proc.poll.return_value = None
        mock_proc.stderr.__iter__ = MagicMock(return_value=iter([]))
        no_subprocess["popen"].return_value = mock_proc

        pc.ensure_alive(force_new=True)

        assert "--replay-user-messages" in no_subprocess["popen"].call_args[0][0]

    def test_streaming_registers_the_same_uuid_it_writes(self):
        """The handle's uuid and the stdin uuid must be one value."""
        from landline.claude import streaming

        seen = {}

        class _Pump:
            alive = True

            def set_idle_route(self, sink):
                pass

            def register_turn(self, handle, sender):
                seen["handle"] = handle

            def cancel_turn(self, handle):
                handle.done.set()

        class _Claude:
            session_id = None

            def ensure_alive(self, session_id=None, force_new=False):
                return MagicMock()

            def send_message(self, text, message_uuid=None):
                seen["written_uuid"] = message_uuid
                raise RuntimeError("stop here")

        with patch("landline.claude._get_persistent_claude",
                   return_value=_Claude()), \
                patch("landline.claude._get_or_create_sender",
                      return_value=_FakeSender()), \
                patch.object(streaming, "get_or_create_pump",
                             return_value=_Pump()):
            streaming.run_claude_streaming(
                make_telegram_sink("tok", "chat1"), "hi", None, False)

        assert seen["written_uuid"]
        assert seen["handle"].message_uuid == seen["written_uuid"]


class TestFoldThroughRunClaudeStreaming:
    """The whole dispatch path: real pump, real streaming layer, scripted stdout."""

    def test_dispatch_during_a_background_turn_returns_with_the_folded_reply(self):
        from landline.claude.streaming import run_claude_streaming

        proc = _FakeProc()
        proc.returncode = None
        fake_pc = MagicMock()
        fake_pc.ensure_alive.return_value = proc
        fake_pc.session_id = "sess-1"
        fake_pc.get_stderr_tail.return_value = ""

        def _first_turn(_msg, message_uuid=None):
            for event in (_init_event(), _assistant_text("m1", "first reply"),
                          _result_event("first reply")):
                proc.stdout.feed_event(event)

        def _folded_into_background_turn(_msg, message_uuid=None):
            # Claude consumes the message at the running turn's tool
            # boundary: echo, reply, one result, and NO new init.
            proc.stdout.feed_event(_tool_result("tool-bg"))
            proc.stdout.feed_event(_replay_event(message_uuid))
            proc.stdout.feed_event(_assistant_text("m3", "folded reply"))
            proc.stdout.feed_event(_result_event("folded reply"))

        sender = _MarkerSender()
        sender.is_closed = False
        sender.worker_alive = True
        sink = make_telegram_sink("tok", "chatA")
        try:
            with patch("landline.claude._get_persistent_claude",
                       return_value=fake_pc), \
                    patch("landline.claude._get_or_create_sender",
                          return_value=sender), \
                    patch("landline.claude.streaming.CLAUDE_DISPATCH_WAIT_POLL_SECONDS",
                          0.05):
                fake_pc.send_message.side_effect = _first_turn
                first = run_claude_streaming(
                    sink=sink, message="A", session_id="sess-1", is_new=False)
                assert first.streamed_text == "first reply"

                # A background turn starts on its own and is mid-tool-call.
                proc.stdout.feed_event(_init_event())
                proc.stdout.feed_event(_tool_use("m2", "tool-bg"))

                fake_pc.send_message.side_effect = _folded_into_background_turn
                outcome = {}

                def _dispatch():
                    outcome["result"] = run_claude_streaming(
                        sink=sink, message="B", session_id="sess-1",
                        is_new=False)

                worker = threading.Thread(target=_dispatch, daemon=True)
                worker.start()
                worker.join(5)
                assert not worker.is_alive(), (
                    "dispatch is still waiting after the folded turn's result")
        finally:
            proc.stdout.close()

        second = outcome["result"]
        assert second.error is None
        assert second.streamed_text == "folded reply"
        assert second.final_result == "folded reply"
        assert second.saw_init is True
