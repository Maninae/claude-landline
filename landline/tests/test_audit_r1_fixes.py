"""Audit round 1 nits: command words without a separator, malformed outbox lines, a failing
mirror factory, a capped mirror share of the web writer, and restart routes that survive a
locked start or a failed state save. All content is synthetic."""

import time
from unittest.mock import patch

import pytest

from landline.orchestrator import batch as batch_module
from landline.orchestrator import restart as restart_module
from landline.runtime.owner_mirror import mirrored_command_text
from landline.tests.fake_transport import FakeTransport, make_item
from landline.tests.test_conversation_routing import (  # noqa: F401
    dispatched_sink,
    two_transport_core,
    write_trigger,
)
from landline.tests.webchat_helpers import make_chat_dir, read_events
from landline.transport.base import MirroredOwnerMessage
from landline.transport.mirroring import MirroringTransport
from landline.transport.webchat import outbox_store, pending_writes
from landline.transport.webchat import telegram_mirror as telegram_mirror_module
from landline.transport.webchat.sink import WebChatSink
from landline.transport.webchat.telegram_mirror import TelegramMirror


# n1: the command word is the leading /[A-Za-z0-9_]+ (plus @name); a word with unlock/pass is "/command" (audit r2).

@pytest.mark.parametrize("typed, mirrored", [
    ("/unlock:SECRET09", "/command"),
    ("/unlock\u200bSECRET10", "/command"),
    ("/unlockSECRET11", "/command"),
    ("/UNLOCKpw", "/command"),
    ("/passphrase hunter2", "/command"),
    ("/setpassword=abc", "/command"),
    ("/unlock@some_bot pw", "/command"),
    ("/status@some_bot", "/status@some_bot"),
    ("/status, please", "/status"),
    ("/doctor disk is full", "/doctor disk is full"),
    ("/new", "/new"),
    ("/", "/"),
    ("/\u00e9t\u00e9 x", "/"),
])
def test_command_words_are_cut_to_their_safe_prefix(typed, mirrored):
    assert mirrored_command_text(typed) == mirrored


# n2: a malformed outbox line is skipped, never raised.

@pytest.mark.parametrize("line", [
    b'{"type":"notice","origin":[],"body":"x"}',
    b'{"type":"notice","origin":{},"body":"x"}',
    b'{"type":[],"body":"x"}',
    b'{"type":{},"body":"x"}',
    b'{"type":null}',
    b"[" * 100000 + b"]" * 100000,
    b'{"type":"notice","meta":' + b'{"a":' * 50000 + b"1" + b"}" * 50001,
], ids=["origin-list", "origin-dict", "type-list", "type-dict", "type-null", "deep-list", "deep-meta"])
def test_malformed_outbox_lines_are_skipped(line):
    assert outbox_store._parse_record(line) is None


def test_a_malformed_outbox_never_stops_a_replay(tmp_path):
    chat_dir = make_chat_dir(tmp_path)
    path = outbox_store.pending_path(chat_dir)
    path.write_bytes(b'{"type":"notice","origin":[],"body":"x"}\n{"type":[]}\n'
                     b'{"type":"notice","body":"kept","meta":{"level":"info"}}\n')
    path.chmod(0o600)
    sink = WebChatSink(chat_dir, "owner")
    assert pending_writes.replay_at_start(chat_dir, sink) == pending_writes.OUTBOX_REPLAYED
    assert [e.get("body") for e in read_events(chat_dir)] == ["kept"]
    sink.writer.stop()


# n3: a failing mirror factory leaves the source sink working (mirror off, retried later).

def test_a_failing_mirror_factory_leaves_the_sink_working():
    source = FakeTransport()
    calls = []

    def factory():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("mirror unavailable")
        return recorder

    class Recorder:
        def __init__(self):
            self.texts = []

        def text(self, key, markdown):
            self.texts.append(markdown)

    recorder = Recorder()
    wrapped = MirroringTransport(source, factory)
    with patch("landline.transport.mirroring.MIRROR_FACTORY_RETRY_SECONDS", 0.0):
        sink = wrapped.sink_for("c")
        sink.send_text("first")             # delivered, not mirrored
        assert source.texts_sent() == ["first"]
        assert wrapped.sink_for("c") is sink   # identity kept; the retry succeeds now
        sink.send_text("second")
    assert source.texts_sent() == ["first", "second"]
    assert recorder.texts == ["second"]


# n5: mirrored events are dropped (one log line per streak) once the web writer is deep.

def test_mirrored_events_are_dropped_past_the_queue_cap(tmp_path):
    chat_dir = make_chat_dir(tmp_path)
    sink = WebChatSink(chat_dir, "owner")
    mirror = TelegramMirror(sink, chat_dir, lambda: "unlocked", lambda: False)
    with patch.object(sink.writer, "_ensure_thread"), \
            patch.object(telegram_mirror_module, "MIRROR_MAX_PENDING_WRITES", 3), \
            patch("landline.transport.webchat.telegram_mirror.log") as fake_log:
        for index in range(6):
            mirror.text("telegram:1", "reply %d" % index)
        sink.send_text("a web reply is never dropped")
    assert sink.writer.pending_count == 4
    assert sum("dropping" in str(call) for call in fake_log.call_args_list) == 1
    sink.writer.stop()


# n4: the continuation route survives a locked start and a failed state save.

def test_a_continuation_kept_while_locked_keeps_its_route(two_transport_core, tmp_path):  # noqa: F811
    build, primary, other, run_claude, saved_states = two_transport_core
    write_trigger(tmp_path)
    state = {"last_update_id": 0, "last_turn_route": {"transport": "other", "conversation_id": "o-owner"}}
    locked = build(state)
    locked._lock_manager._lock_state = "locked"
    restart_module.handle_restart_continuation(locked)
    assert run_claude.call_count == 0
    assert locked.state["restart_continuation_route"] == {"transport": "other", "conversation_id": "o-owner"}
    # A Telegram-side turn moves the last route, then the next start fires the kept continuation.
    locked._lock_manager._lock_state = "unlocked"
    locked._lock_manager._state["unlock_timestamp"] = time.time()
    locked._process_item_batch([make_item(1, text="hi", transport_name="primary", conversation_id="p-owner")])
    restart_module.handle_restart_continuation(locked)
    assert dispatched_sink(run_claude) is other.sink_for("o-owner")
    assert "restart_continuation_route" not in locked.state


def test_a_route_whose_save_failed_is_saved_again_at_the_next_dispatch(two_transport_core):  # noqa: F811
    build, primary, other, run_claude, saved_states = two_transport_core
    daemon = build({"last_update_id": 0})
    results = iter([False, True])
    with patch.object(daemon, "_persist_state", side_effect=lambda *a: next(results, True)) as persist:
        daemon._process_item_batch([make_item(1, text="a", transport_name="other", conversation_id="o-owner")])
        daemon._process_item_batch([make_item(2, text="b", transport_name="other", conversation_id="o-owner")])
    route_saves = [call for call in persist.call_args_list]
    assert len(route_saves) >= 2   # the failed save was retried, not skipped as "unchanged"
