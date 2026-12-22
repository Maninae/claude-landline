"""``WebChatSink``: every sink call maps to the contracted chat event."""

import os
import re

import pytest

from landline.config import LOCKED_HELP, UNLOCKED_REPLY
from landline.tests.webchat_helpers import make_chat_dir, read_events
from landline.transport.base import AckState, NoticeLevel, StatusKind, StatusLine
from landline.transport.webchat.sink import TYPING_MIN_INTERVAL_SECONDS, WebChatSink


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def sink(chat_dir, clock):
    return WebChatSink(chat_dir, "owner", clock=clock)


def only_event(chat_dir):
    (event,) = read_events(chat_dir)
    assert event["origin"] == "webchat"
    return event


class TestContent:
    def test_bubble_final_carries_turn_and_bubble_ids(self, sink, chat_dir):
        sink.turn_boundary("aaaaaaaaaaaa", True)
        sink.send_text("**hi**")
        start, bubble = read_events(chat_dir)
        assert start["type"] == "turn_start" and start["turn_id"] == "aaaaaaaaaaaa"
        assert bubble["type"] == "bubble_final"
        assert bubble["body"] == "**hi**"
        assert bubble["turn_id"] == "aaaaaaaaaaaa"
        assert re.fullmatch(r"[0-9a-f]{12}", bubble["bubble_id"])
        assert "meta" not in bubble

    def test_bubble_outside_a_turn_has_no_turn_id(self, sink, chat_dir):
        sink.send_text("direct reply")
        assert "turn_id" not in only_event(chat_dir)

    def test_unlocked_reply_is_flagged(self, sink, chat_dir):
        sink.send_text(UNLOCKED_REPLY)
        event = only_event(chat_dir)
        assert event["type"] == "bubble_final"
        assert event["meta"] == {"lock": "unlocked"}

    def test_locked_help_via_send_text_is_a_locked_notice(self, sink, chat_dir):
        sink.send_text(LOCKED_HELP)
        event = only_event(chat_dir)
        assert event["type"] == "notice"
        assert event["body"] == LOCKED_HELP
        assert event["meta"] == {"level": "info", "lock": "locked"}

    def test_locked_help_via_send_notice_is_flagged(self, sink, chat_dir):
        sink.send_notice(LOCKED_HELP)
        assert only_event(chat_dir)["meta"]["lock"] == "locked"

    def test_notice_level(self, sink, chat_dir):
        sink.send_notice("(Paused.)", NoticeLevel.WARNING)
        event = only_event(chat_dir)
        assert event["type"] == "notice"
        assert event["body"] == "(Paused.)"
        assert event["meta"] == {"level": "warning"}

    def test_status_lines_serialize_enums_as_strings(self, sink, chat_dir):
        sink.turn_boundary("bbbbbbbbbbbb", True)
        sink.send_status([
            StatusLine(StatusKind.TOOL, label="Shell", code="git status", repeat_count=3),
            StatusLine(StatusKind.NOTICE, label="heads up", level=NoticeLevel.WARNING),
        ])
        status = read_events(chat_dir)[-1]
        assert status["type"] == "status"
        assert status["turn_id"] == "bbbbbbbbbbbb"
        assert status["meta"]["lines"] == [
            {"kind": "tool", "label": "Shell", "code": "git status", "repeat_count": 3, "level": "info"},
            {"kind": "notice", "label": "heads up", "code": None, "repeat_count": 1, "level": "warning"},
        ]

    def test_send_media_not_implemented(self, sink):
        with pytest.raises(NotImplementedError):
            sink.send_media("/x.png")

    def test_send_text_delta_is_a_no_op(self, sink, chat_dir):
        sink.send_text_delta("partial", "bubble")
        assert read_events(chat_dir) == []

    def test_send_text_raises_on_disk_error(self, sink, chat_dir):
        os.chmod(str(chat_dir), 0o755)  # no longer private: the log helper refuses
        try:
            with pytest.raises(PermissionError):
                sink.send_text("hi")
        finally:
            os.chmod(str(chat_dir), 0o700)


class TestFireAndForget:
    def test_ack_event(self, sink, chat_dir):
        sink.ack(["c1", "c2"], AckState.RECEIVED)
        event = only_event(chat_dir)
        assert event["type"] == "ack"
        assert event["meta"] == {"client_msg_ids": ["c1", "c2"], "state": "received"}

    def test_empty_ack_writes_nothing(self, sink, chat_dir):
        sink.ack([], AckState.DONE)
        assert read_events(chat_dir) == []

    def test_typing_rate_limited(self, sink, chat_dir, clock):
        sink.turn_boundary("cccccccccccc", True)
        sink.send_typing()
        sink.send_typing()
        clock.now += TYPING_MIN_INTERVAL_SECONDS - 0.1
        sink.send_typing()
        clock.now += 0.2
        sink.send_typing()
        typing = [event for event in read_events(chat_dir) if event["type"] == "typing"]
        assert len(typing) == 2
        assert all(event["turn_id"] == "cccccccccccc" for event in typing)

    def test_turn_end_clears_current_turn(self, sink, chat_dir):
        sink.turn_boundary("dddddddddddd", True)
        sink.turn_boundary("dddddddddddd", False)
        sink.send_text("after")
        types = [(event["type"], event.get("turn_id")) for event in read_events(chat_dir)]
        assert types == [("turn_start", "dddddddddddd"), ("turn_end", "dddddddddddd"),
                         ("bubble_final", None)]

    @pytest.mark.parametrize("call", [
        lambda sink: sink.ack(["c1"], AckState.DONE),
        lambda sink: sink.send_typing(),
        lambda sink: sink.turn_boundary("eeeeeeeeeeee", True),
        lambda sink: sink.turn_boundary("eeeeeeeeeeee", False),
    ])
    def test_never_raise_on_disk_error(self, sink, chat_dir, call, tmp_path):
        os.chmod(str(chat_dir), 0o755)
        try:
            call(sink)
        finally:
            os.chmod(str(chat_dir), 0o700)
        assert "PermissionError" in (tmp_path / "daemon.log").read_text()


def test_bodies_never_reach_the_daemon_log(sink, chat_dir, tmp_path):
    sink.send_text("very private words")
    sink.send_notice("another private line")
    log_path = tmp_path / "daemon.log"
    assert not log_path.exists() or "private" not in log_path.read_text()
