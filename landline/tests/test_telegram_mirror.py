"""``TelegramMirror`` and the registry wiring: what lands in the web log, with which origin, and when.

A real ``WebChatSink`` on a tmp chat dir is the writer; ``read_events`` waits
for it. All content here is synthetic.
"""

import os
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import patch

import pytest

from landline.tests.test_mirror_media import synthetic_jpeg
from landline.tests.webchat_helpers import make_chat_dir, read_events
from landline.transport import registry
from landline.transport.base import (
    MirroredAttachment,
    MirroredOwnerMessage,
    NoticeLevel,
    StatusKind,
    StatusLine,
    TransportContext,
)
from landline.transport.mirroring import MirroringTransport
from landline.transport.webchat import bodies, event_log, outbox_store, pending_writes
from landline.transport.webchat.sink import UNSTORABLE_EVENT_NOTICE, WebChatSink
from landline.transport.webchat.telegram_mirror import (
    MIRROR_ID_MEMORY,
    TelegramMirror,
    sanitize_document_display_name,
)
from landline.transport.webchat.transport import WebChatTransport

KEY = "telegram:123"
FORBIDDEN_META_KEYS = {"lock", "client_msg_id", "undelivered", "delivered", "client_msg_ids"}
NEVER_MIRRORED_TYPES = {"turn_start", "turn_end", "typing", "ack"}


class Gate:
    """A switchable lock state and inert flag."""

    def __init__(self) -> None:
        self.state = "unlocked"
        self.inert = False

    def lock_state(self) -> str:
        return self.state


@pytest.fixture
def setup(tmp_path):
    chat_dir = make_chat_dir(tmp_path)
    sink = WebChatSink(chat_dir, "owner")
    gate = Gate()
    mirror = TelegramMirror(sink, chat_dir, gate.lock_state, lambda: gate.inert)
    yield chat_dir, sink, mirror, gate
    sink.writer.stop()


def mirrored(chat_dir: Path) -> List[Dict[str, Any]]:
    return [event for event in read_events(chat_dir) if event["origin"] == "telegram"]


def assert_clean(events: List[Dict[str, Any]]) -> None:
    for event in events:
        assert event["origin"] == "telegram"
        assert event["type"] not in NEVER_MIRRORED_TYPES
        assert not set(event.get("meta") or {}) & FORBIDDEN_META_KEYS


def test_owner_text_and_command(setup):
    chat_dir, _, mirror, _ = setup
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-1", text="hello"))
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-2", text="/status", is_command=True))
    events = mirrored(chat_dir)
    assert_clean(events)
    assert [(e["type"], e["body"], e["meta"]) for e in events] == [
        ("user_msg", "hello", {"mirror_id": "tg-1"}),
        ("user_msg", "/status", {"mirror_id": "tg-2", "command": True}),
    ]


@pytest.mark.parametrize("state, inert", [("locked", False), ("unlocked", True), ("weird", False)])
def test_nothing_is_mirrored_unless_unlocked_and_active(setup, state, inert):
    chat_dir, _, mirror, gate = setup
    gate.state, gate.inert = state, inert
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-1", text="x"))
    mirror.text(KEY, "reply")
    mirror.notice(KEY, "note")
    mirror.status(KEY, [StatusLine(StatusKind.TOOL, "Shell")])
    assert mirrored(chat_dir) == []
    gate.state, gate.inert = "unlocked", False
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-1", text="x"))
    assert len(mirrored(chat_dir)) == 1   # a gated message was not remembered as mirrored


def test_no_lock_source_or_a_failing_one_mirrors_nothing(tmp_path):
    chat_dir = make_chat_dir(tmp_path)
    sink = WebChatSink(chat_dir, "owner")

    def broken() -> str:
        raise RuntimeError("lock read failed")

    for lock_state in (None, broken):
        TelegramMirror(sink, chat_dir, lock_state, lambda: False).text(KEY, "x")
    assert mirrored(chat_dir) == []
    sink.writer.stop()


def test_reply_bubbles_carry_the_current_turn_and_split_like_the_sink(setup):
    chat_dir, _, mirror, _ = setup
    mirror.text(KEY, "before")
    mirror.turn_boundary(KEY, "a1b2c3d4e5f6", True)
    with patch.object(bodies, "MAX_BUBBLE_BODY_CHARS", 10):
        mirror.text(KEY, "0123456789abcdefghij")
    mirror.status(KEY, [StatusLine(StatusKind.TOOL, "Shell", code="ls"),
                        StatusLine(StatusKind.NOTICE, "(Paused.)", level=NoticeLevel.WARNING),
                        StatusLine(StatusKind.TOOL, "Read")])
    mirror.turn_boundary(KEY, "a1b2c3d4e5f6", False)
    mirror.text(KEY, "after \ud800 surrogate")
    events = mirrored(chat_dir)
    assert_clean(events)
    assert [(e["type"], e.get("turn_id")) for e in events] == [
        ("bubble_final", None), ("bubble_final", "a1b2c3d4e5f6"), ("bubble_final", "a1b2c3d4e5f6"),
        ("status", "a1b2c3d4e5f6"), ("notice", None), ("status", "a1b2c3d4e5f6"), ("bubble_final", None)]
    assert events[1]["body"] + events[2]["body"] == "0123456789abcdefghij"
    assert all(len(e["bubble_id"]) == 12 for e in events if e["type"] == "bubble_final")
    assert events[3]["meta"]["lines"][0]["label"] == "Shell" and events[3]["meta"]["lines"][0]["code"] == "ls"
    assert events[4]["body"] == "(Paused.)" and events[4]["meta"] == {"level": "warning"}
    assert events[6]["body"] == "after ? surrogate"
    assert not [e for e in read_events(chat_dir) if e["type"] in ("turn_start", "turn_end")]


def test_notice_keeps_its_level(setup):
    chat_dir, _, mirror, _ = setup
    mirror.notice(KEY, "heads up", NoticeLevel.WARNING)
    (event,) = mirrored(chat_dir)
    assert (event["type"], event["body"], event["meta"]) == ("notice", "heads up", {"level": "warning"})


def test_a_refused_event_becomes_the_sinks_warning_notice_with_the_mirror_origin(setup):
    chat_dir, _, mirror, _ = setup
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-9", text="x" * (event_log.MAX_EVENT_LINE_BYTES + 10)))
    (event,) = mirrored(chat_dir)
    assert (event["type"], event["body"], event["meta"]["level"]) == ("notice", UNSTORABLE_EVENT_NOTICE, "warning")


def test_each_mirror_id_lands_once_within_the_bounded_memory(setup):
    chat_dir, _, mirror, _ = setup
    for _ in range(3):
        mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-1", text="once"))
    assert len(mirrored(chat_dir)) == 1
    for index in range(MIRROR_ID_MEMORY):
        mirror._remember_once("tg-filler-%d" % index)
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-1", text="forgotten, so again"))
    assert len(mirrored(chat_dir)) == 2


def test_media_attachments_use_the_web_attachment_shape(setup, tmp_path):
    chat_dir, _, mirror, _ = setup
    good = tmp_path / "cached.jpg"
    good.write_bytes(synthetic_jpeg(320, 240))
    os.chmod(str(good), 0o600)
    bad = tmp_path / "not-a-photo.jpg"
    bad.write_bytes(b"not a jpeg at all")
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-10", text=None, attachments=(
        MirroredAttachment("photo", local_path=str(good), size_bytes=1),
        MirroredAttachment("photo", local_path=str(bad), size_bytes=17),
        MirroredAttachment("photo", local_path=None, size_bytes=True),
    )))
    mirror.owner_message(KEY, MirroredOwnerMessage(
        mirror_id="tg-11", text="", attachments=(MirroredAttachment("voice", size_bytes=800, duration_seconds=7),),
        transcript="x" * 9000))
    mirror.owner_message(KEY, MirroredOwnerMessage(
        mirror_id="tg-12", text=None, attachments=(MirroredAttachment("voice", duration_seconds=3),),
        transcript_failed=True))
    mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-13", text="see", attachments=(
        MirroredAttachment("document", size_bytes=12, name="  ..-Ré port<script>.PDF"),
        MirroredAttachment("video", size_bytes=5000, duration_seconds=-1),
    )))
    photo_event, voice_event, failed_voice, file_event = mirrored(chat_dir)
    assert_clean([photo_event, voice_event, failed_voice, file_event])
    keys = {"media_id", "kind", "mime", "size", "duration_s", "width", "height", "name"}
    for event in (photo_event, voice_event, failed_voice, file_event):
        assert all(set(entry) == keys for entry in event["meta"]["attachments"])
    copied, refused, missing = photo_event["meta"]["attachments"]
    assert "body" not in photo_event
    assert copied["media_id"] and (copied["mime"], copied["width"], copied["height"]) == ("image/jpeg", 320, 240)
    assert copied["size"] == len(synthetic_jpeg(320, 240))
    assert (chat_dir / "media" / (copied["media_id"] + ".jpg")).exists()
    assert refused == {"media_id": None, "kind": "photo", "mime": None, "size": 17, "duration_s": None,
                       "width": None, "height": None, "name": None}
    assert missing["media_id"] is None and missing["size"] is None   # a bool is not a size
    assert voice_event["body"] == "" and voice_event["meta"]["transcript"] == {"text": "x" * 8000}
    assert voice_event["meta"]["attachments"][0]["duration_s"] == 7
    assert failed_voice["meta"]["transcript"] == {"text": None, "failed": True}
    document, video = file_event["meta"]["attachments"]
    assert (document["media_id"], document["name"], document["size"]) == (None, "R portscript.pdf", 12)
    assert (video["media_id"], video["duration_s"], video["size"]) == (None, None, 5000)


@pytest.mark.parametrize("raw, expected", [
    ("notes.txt", "notes.txt"),
    ("Budget   2027.CSV", "Budget 2027.csv"),
    ("..-.hidden.md", "hidden.md"),
    ("报告.pdf", "document.pdf"),
    ("no extension", "no extension"),
    ("", "document"),
    (None, "document"),
    ("a" * 300 + ".pdf", "a" * 116 + ".pdf"),
    ("trailing.", "trailing"),
    ("e\u0301clair.txt", "clair.txt"),   # NFC first: é becomes one code point, then dropped
])
def test_document_display_names_follow_the_engine_rule(raw, expected):
    assert sanitize_document_display_name(raw) == expected


def test_mirrored_events_survive_the_outbox_with_their_origin(tmp_path):
    chat_dir = make_chat_dir(tmp_path)
    sink = WebChatSink(chat_dir, "owner")
    gate = Gate()
    mirror = TelegramMirror(sink, chat_dir, gate.lock_state, lambda: False)
    with patch.object(sink.writer, "_ensure_thread"):   # queue without a writer thread: nothing lands
        mirror.owner_message(KEY, MirroredOwnerMessage(mirror_id="tg-1", text="hi"))
        sink.send_text("web reply")
        mirror.text(KEY, "tg reply")
    sink.writer.stop()
    records = pending_writes.records_of(sink.writer.pending_jobs())
    assert [(r["type"], r.get("origin"), r["body"]) for r in records] == [
        ("user_msg", "telegram", "hi"), ("bubble_final", None, "web reply"), ("bubble_final", "telegram", "tg reply")]
    assert pending_writes.persist_at_stop(chat_dir, [sink.writer], replay_queued=True) == 0
    replay_sink = WebChatSink(chat_dir, "owner")
    assert pending_writes.replay_at_start(chat_dir, replay_sink) == pending_writes.OUTBOX_REPLAYED
    events = read_events(chat_dir)
    assert [(e["type"], e["origin"], e.get("body")) for e in events] == [
        ("user_msg", "telegram", "hi"), ("bubble_final", "webchat", "web reply"),
        ("bubble_final", "telegram", "tg reply")]
    assert events[0]["meta"] == {"mirror_id": "tg-1"}
    assert not outbox_store.pending_path(chat_dir).exists()
    replay_sink.writer.stop()


@pytest.mark.parametrize("line", [
    b'{"type":"user_msg","body":"web text"}',                                   # user_msg needs the mirror origin
    b'{"type":"user_msg","origin":"webchat","body":"x"}',                       # only "telegram" is saved
    b'{"type":"turn_start","origin":"telegram","turn_id":"a"}',                  # never a mirrored type
    b'{"type":"user_msg","origin":"telegram","meta":{"client_msg_id":"abcdefgh"}}',
    b'{"type":"notice","origin":"telegram","meta":{"lock":"unlocked"}}',
])
def test_the_outbox_refuses_lines_a_mirror_never_writes(line):
    assert outbox_store._parse_record(line) is None


def test_build_mirror_supports_only_telegram(tmp_path):
    transport = WebChatTransport(TransportContext(state={}, persist_state=lambda s: True),
                                 chat_dir=make_chat_dir(tmp_path), poll_ms=150)
    assert isinstance(transport.build_mirror("telegram"), TelegramMirror)
    with pytest.raises(ValueError):
        transport.build_mirror("other")


class TestRegistryWiring:
    def build(self, tmp_path, names, mirror_telegram):
        context = TransportContext(state={}, persist_state=lambda s: True, lock_state=lambda: "unlocked")
        with patch("landline.config.WEBCHAT_STATE_DIR", make_chat_dir(tmp_path)):
            return registry.build_transports(names, context, mirror_telegram=mirror_telegram)

    def test_telegram_is_wrapped_when_both_run_and_the_flag_is_on(self, tmp_path):
        telegram, webchat = self.build(tmp_path, ["telegram", "webchat"], True)
        assert isinstance(telegram, MirroringTransport) and telegram.name == "telegram"
        assert isinstance(webchat, WebChatTransport)
        assert type(webchat.sink_for("owner")) is WebChatSink

    def test_order_is_kept_with_webchat_first(self, tmp_path):
        webchat, telegram = self.build(tmp_path, ["webchat", "telegram"], True)
        assert isinstance(webchat, WebChatTransport) and isinstance(telegram, MirroringTransport)

    @pytest.mark.parametrize("names, flag", [(["telegram", "webchat"], False), (["telegram"], True),
                                             (["webchat"], True)])
    def test_nothing_is_wrapped_otherwise(self, tmp_path, names, flag):
        assert not any(isinstance(t, MirroringTransport) for t in self.build(tmp_path, names, flag))

    def test_the_default_reads_the_config_flag(self, tmp_path):
        with patch("landline.config.WEBCHAT_MIRROR_TELEGRAM", False):
            assert not any(isinstance(t, MirroringTransport)
                           for t in self.build(tmp_path, ["telegram", "webchat"], None))
        assert isinstance(self.build(tmp_path, ["telegram", "webchat"], None)[0], MirroringTransport)
