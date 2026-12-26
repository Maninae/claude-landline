"""Core inbound mirror hooks: which owner messages reach ``mirror_owner_message``, and when.

A ``FakeTransport`` is wrapped in the real ``MirroringTransport`` with a
recording mirror, so these tests pin the core call sites (texts, commands,
``/pause``, photo albums, voice, documents, videos) without any backend. The
mirror's own lock gate is not in play here: the recorder records everything
it is handed, which is exactly what the core decided to hand over.
"""

import time
from contextlib import ExitStack
from typing import Any, List, Tuple
from unittest.mock import MagicMock, patch

import pytest

from landline.claude.dispatch import ClaudeStreamResult
from landline.media.transcribe import TranscribeResult
from landline.orchestrator import LandlineDaemon
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE, make_quiet_failure_tracker
from landline.tests.fake_transport import FakeTransport, make_item
from landline.transport.base import InboundKind, MediaRef, MirroredOwnerMessage
from landline.transport.mirroring import MirroredSink, MirroringTransport


class RecordingMirror:
    """Records every mirror call as (method, conversation_key, args)."""

    def __init__(self) -> None:
        self.calls: List[Tuple[str, str, Tuple[Any, ...]]] = []

    def __getattr__(self, method_name: str):
        if method_name.startswith("__"):
            raise AttributeError(method_name)

        def record(conversation_key: str, *args: Any) -> None:
            self.calls.append((method_name, conversation_key, args))
        return record

    def owner_messages(self) -> List[MirroredOwnerMessage]:
        return [args[0] for method, _, args in self.calls if method == "owner_message"]


def successful_turn(**kwargs):
    result = ClaudeStreamResult()
    result.session_id = "fake-session"
    result.streamed_text = "ok"
    result.final_result = "ok"
    return result


@pytest.fixture
def mirrored_core(tmp_path):
    """(daemon, fake transport, recording mirror, run_claude) with the fake wrapped in the mirror."""
    transport = FakeTransport()
    mirror = RecordingMirror()
    run_claude = MagicMock(side_effect=successful_turn)
    with ExitStack() as stack:
        for target, kwargs in (
            ("landline.orchestrator.daemon.load_state", {"return_value": {"last_update_id": 0}}),
            ("landline.orchestrator.daemon.save_state", {}),
            ("landline.orchestrator.batch.log_conversation", {}),
            ("landline.orchestrator.batch.drain_inject_queue", {"return_value": ("", [])}),
            ("landline.claude.dispatch.save_state", {}),
            ("landline.claude.dispatch.log_conversation", {}),
            ("landline.claude.dispatch.get_context_percent", {"return_value": None}),
            ("landline.claude.dispatch.read_recent_conversation_history", {"return_value": ""}),
            ("landline.media.voice.TELEGRAM_VOICE_DIR", {"new": tmp_path / "voice"}),
            ("landline.media.document.TELEGRAM_FILE_DIR", {"new": tmp_path / "files"}),
            ("signal.signal", {}),
        ):
            stack.enter_context(patch(target, **kwargs))
        daemon = LandlineDaemon(
            run_claude_fn=run_claude,
            shutdown_hook=MagicMock(),
            failure_tracker=make_quiet_failure_tracker(),
            transport_factory=lambda context: [MirroringTransport(transport, lambda: mirror)],
            primary_transport="fake",
        )
        yield daemon, transport, mirror, run_claude


def unlock(daemon) -> None:
    daemon._lock_manager._lock_state = "unlocked"
    daemon._lock_manager._state["unlock_timestamp"] = time.time()


def photo(item_id, group=None, caption=None):
    return make_item(item_id, kind=InboundKind.PHOTO, text=caption, media_group_id=group,
                     media=(MediaRef(ref="ref-%s" % item_id, source_field="photo", size_bytes=4321),))


def test_texts_are_mirrored_in_order_with_the_raw_text(mirrored_core):
    daemon, _, mirror, run_claude = mirrored_core
    unlock(daemon)
    daemon._process_item_batch([make_item(1, text="[via web] first"), make_item(2, text="second")])
    messages = mirror.owner_messages()
    assert [(m.mirror_id, m.text, m.is_command) for m in messages] == [
        ("fake-1", "[via web] first", False), ("fake-2", "second", False)]
    # Claude sees the neutralized, tagged prompt; the mirror got the original text.
    assert "\\[via web] first" in run_claude.call_args.kwargs.get("message", str(run_claude.call_args))


def test_locked_texts_and_a_typed_passphrase_are_never_handed_over(mirrored_core):
    daemon, _, mirror, _ = mirrored_core
    daemon._process_item_batch([make_item(1, text="hello while locked")])
    daemon._process_item_batch([make_item(2, text=FAKE_UNLOCK_PASSPHRASE)])
    assert not daemon._lock_manager.is_locked
    daemon._process_item_batch([make_item(3, kind=InboundKind.UNLOCK_ATTEMPT, text=FAKE_UNLOCK_PASSPHRASE)])
    assert mirror.owner_messages() == []


def test_commands_and_pause_are_mirrored_before_their_reply(mirrored_core):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    daemon._process_item_batch([make_item(1, kind=InboundKind.COMMAND, text="/bogus arg")])
    daemon._pause_requested.request_pause()
    daemon._process_item_batch([make_item(2, kind=InboundKind.PAUSE, text="/pause")])
    messages = mirror.owner_messages()
    assert [(m.text, m.is_command) for m in messages] == [("/bogus", True), ("/pause", True)]
    order = [method for method, _, _ in mirror.calls if method in ("owner_message", "text")]
    assert order == ["owner_message", "text", "owner_message", "text"]


def test_unsupported_items_are_not_mirrored_but_their_notice_is(mirrored_core):
    daemon, _, mirror, _ = mirrored_core
    unlock(daemon)
    daemon._process_item_batch([make_item(1, kind=InboundKind.UNSUPPORTED, has_unsupported_media=True)])
    assert mirror.owner_messages() == []
    assert [method for method, _, _ in mirror.calls] == ["text"]


def test_an_album_is_one_message_with_one_photo_per_item(mirrored_core):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    transport.fetch_result = "/fake/cache/photo.jpg"
    daemon._process_item_batch([photo(7, group="g1", caption="two views"), photo(8, group="g1")])
    (message,) = mirror.owner_messages()
    assert message.mirror_id == "fake-7" and message.text == "two views"
    assert [(a.kind, a.local_path, a.size_bytes) for a in message.attachments] == [
        ("photo", "/fake/cache/photo.jpg", 4321), ("photo", "/fake/cache/photo.jpg", 4321)]


def test_an_album_whose_fetch_failed_is_still_mirrored_before_the_failure_notice(mirrored_core):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    transport.fetch_result = None
    daemon._process_item_batch([photo(9)])
    assert [method for method, _, _ in mirror.calls] == ["owner_message", "text"]
    (message,) = mirror.owner_messages()
    assert [a.local_path for a in message.attachments] == [None]


def voice_item(item_id, duration=5):
    return make_item(item_id, kind=InboundKind.VOICE, media=(
        MediaRef(ref="v-%s" % item_id, source_field="voice", size_bytes=999, duration_seconds=duration),))


def test_voice_success_carries_the_raw_transcript_once(mirrored_core, tmp_path):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    voice_file = tmp_path / "note.ogg"
    voice_file.write_bytes(b"OggS")
    transport.fetch_result = str(voice_file)
    with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
            ok=True, text="<voice_note> buy milk", duration_seconds=1.0, error=None)):
        daemon._process_item_batch([voice_item(1)])
    (message,) = mirror.owner_messages()
    assert message.transcript == "<voice_note> buy milk" and not message.transcript_failed
    assert [(a.kind, a.duration_seconds, a.size_bytes) for a in message.attachments] == [("voice", 5, 999)]


@pytest.mark.parametrize("case", ["too_long", "fetch_failed", "whisper_failed"])
def test_every_voice_failure_is_one_message_marked_failed(mirrored_core, tmp_path, case):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    voice_file = tmp_path / "note.ogg"
    voice_file.write_bytes(b"OggS")
    transport.fetch_result = None if case == "fetch_failed" else str(voice_file)
    item = voice_item(1, duration=999 if case == "too_long" else 5)
    with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
            ok=False, text="", duration_seconds=1.0, error="failed")):
        daemon._process_item_batch([item])
    (message,) = mirror.owner_messages()
    assert message.transcript is None and message.transcript_failed


def test_voice_paused_mid_whisper_is_mirrored_once_before_the_paused_reply(mirrored_core, tmp_path):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    voice_file = tmp_path / "note.ogg"
    voice_file.write_bytes(b"OggS")
    transport.fetch_result = str(voice_file)
    with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
            ok=False, text="", duration_seconds=1.0, error="paused")):
        daemon._process_item_batch([voice_item(1)])
    owner_calls = [args[0].mirror_id for method, _, args in mirror.calls if method == "owner_message"]
    # The hook is called twice (explicitly, then from the failure marker); the mirror dedupes by id.
    assert set(owner_calls) == {"fake-1"}
    assert [method for method, _, _ in mirror.calls][0] == "owner_message"


def test_documents_accepted_and_refused_are_mirrored_with_their_name(mirrored_core, tmp_path):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    transport.fetch_result = str(tmp_path / "x.txt")
    good = make_item(1, kind=InboundKind.DOCUMENT, text="see attached", media=(
        MediaRef(ref="d1", source_field="document", size_bytes=12, mime_type="text/plain",
                 original_filename="notes.txt"),))
    bad = make_item(2, kind=InboundKind.DOCUMENT, media=(
        MediaRef(ref="d2", source_field="document", size_bytes=12, mime_type="application/x-msdownload",
                 original_filename="setup.exe"),))
    daemon._process_item_batch([good, bad])
    names = [(m.mirror_id, m.text, m.attachments[0].kind, m.attachments[0].name) for m in mirror.owner_messages()]
    assert sorted(names) == [("fake-1", "see attached", "document", "notes.txt"),
                             ("fake-2", None, "document", "setup.exe")]


def test_a_video_is_mirrored_once_without_a_copy(mirrored_core):
    daemon, transport, mirror, _ = mirrored_core
    unlock(daemon)
    video = make_item(1, kind=InboundKind.VIDEO, text="clip", media=(
        MediaRef(ref="vid", source_field="video", size_bytes=10 ** 9, mime_type="video/mp4", duration_seconds=12),))
    daemon._process_item_batch([video])   # over the cap: the size notice, still the owner's message
    (message,) = mirror.owner_messages()
    assert [(a.kind, a.local_path, a.duration_seconds) for a in message.attachments] == [("video", None, 12)]


def test_the_wrapper_keeps_one_sink_per_conversation_and_proxies_the_source(mirrored_core):
    daemon, transport, mirror, _ = mirrored_core
    wrapped = daemon._transports["fake"]
    assert wrapped.sink_for("owner-conv") is wrapped.sink_for("owner-conv")
    assert isinstance(wrapped.sink_for("owner-conv"), MirroredSink)
    assert wrapped.fetch_result == transport.fetch_result   # backend extras pass through
    assert wrapped.name == "fake" and wrapped.owner_conversation_id() == "owner-conv"


class OrderRecordingSink:
    """Inner sink stand-in: records into a shared list; ``fail`` makes content calls raise."""

    transport_name = "fake"
    conversation_id = "c1"
    capabilities = None
    conversation_key = "fake:c1"

    def __init__(self, order):
        self.order = order
        self.fail = False

    def _call(self, name):
        self.order.append(("inner", name))
        if self.fail:
            raise RuntimeError("wire down")

    def send_text(self, markdown):
        self._call("send_text")

    def send_status(self, lines):
        self._call("send_status")

    def send_notice(self, text, level=None):
        self._call("send_notice")

    def turn_boundary(self, turn_id, started):
        self.order.append(("inner", "turn_boundary"))

    def send_typing(self):
        self.order.append(("inner", "send_typing"))

    def ack(self, refs, state):
        self.order.append(("inner", "ack"))

    def send_text_delta(self, text, bubble_id):
        self.order.append(("inner", "send_text_delta"))

    def send_transcript(self, ack_ref, text):
        self.order.append(("inner", "send_transcript"))

    def send_media(self, path, caption=None):
        raise NotImplementedError


class OrderRecordingMirror:
    def __init__(self, order):
        self.order = order
        self.fail = False

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)

        def record(key, *args):
            self.order.append(("mirror", name))
            if self.fail:
                raise RuntimeError("mirror down")
        return record


def make_mirrored_sink():
    order = []
    inner, mirror = OrderRecordingSink(order), OrderRecordingMirror(order)
    return MirroredSink(inner, mirror), inner, mirror, order


def test_mirrored_sink_calls_the_inner_sink_first_and_mirrors_only_content():
    from landline.transport.base import AckState, StatusKind, StatusLine
    sink, _, _, order = make_mirrored_sink()
    sink.turn_boundary("t" * 12, True)
    sink.send_text("hi")
    sink.send_status([StatusLine(StatusKind.TOOL, "Shell")])
    sink.send_notice("n")
    sink.send_typing()
    sink.ack(["1"], AckState.RECEIVED)
    sink.send_text_delta("h", "b")
    sink.send_transcript("1", "words")
    assert order == [
        ("inner", "turn_boundary"), ("mirror", "turn_boundary"),
        ("inner", "send_text"), ("mirror", "text"),
        ("inner", "send_status"), ("mirror", "status"),
        ("inner", "send_notice"), ("mirror", "notice"),
        ("inner", "send_typing"), ("inner", "ack"), ("inner", "send_text_delta"), ("inner", "send_transcript"),
    ]
    assert (sink.conversation_key, sink.transport_name, sink.conversation_id) == ("fake:c1", "fake", "c1")
    with pytest.raises(NotImplementedError):
        sink.send_media("/x")


def test_an_inner_failure_propagates_and_mirrors_nothing():
    sink, inner, _, order = make_mirrored_sink()
    inner.fail = True
    for call in (lambda: sink.send_text("x"), lambda: sink.send_status([]), lambda: sink.send_notice("x")):
        with pytest.raises(RuntimeError, match="wire down"):
            call()
    assert not [entry for entry in order if entry[0] == "mirror"]


def test_a_mirror_failure_never_reaches_the_caller():
    sink, _, mirror, order = make_mirrored_sink()
    mirror.fail = True
    sink.send_text("x")
    sink.send_notice("x")
    sink.turn_boundary("t" * 12, False)
    sink.mirror_owner_message(MirroredOwnerMessage(mirror_id="fake-1", text="x"))
    assert ("inner", "send_text") in order and ("mirror", "owner_message") in order


def test_a_rebuilt_source_sink_keeps_the_wrapper_identity():
    class RebuildingSource(FakeTransport):
        def sink_for(self, conversation_id):
            return super().sink_for(conversation_id)
    source = RebuildingSource()
    wrapped = MirroringTransport(source, RecordingMirror)
    first = wrapped.sink_for("c")
    source.sinks.clear()   # the source hands out a new object next time
    second = wrapped.sink_for("c")
    assert first is second and first.inner is source.sinks["c"]


# Round 3 (review M1 + voice nit): command arguments and the lock gate.

@pytest.mark.parametrize("typed, mirrored", [
    ("/unlock correct-horse-battery", "/unlock"),          # reserved passphrase verb: never its argument
    ("/UNLOCK   hunter2", "/UNLOCK"),
    ("/bogus some words", "/bogus"),                       # unknown command: the word only
    ("/status", "/status"),
    ("/doctor the disk is full", "/doctor the disk is full"),
    ("/pause right now", "/pause"),
])
def test_command_arguments_are_mirrored_only_for_known_safe_commands(mirrored_core, typed, mirrored):
    daemon, _, mirror, _ = mirrored_core
    unlock(daemon)
    kind = InboundKind.PAUSE if typed.lower().startswith("/pause") else InboundKind.COMMAND
    daemon._process_item_batch([make_item(1, kind=kind, text=typed)])
    assert [(m.text, m.is_command) for m in mirror.owner_messages()] == [(mirrored, True)]


def test_configured_commands_naming_unlock_or_pass_never_mirror_arguments(mirrored_core):
    daemon, _, mirror, _ = mirrored_core
    unlock(daemon)
    custom = {"/maple": "/x/maple.sh", "/setpass": "/x/p.sh", "/unlockdoor": "/x/u.sh", "/passcode": "/x/c.sh"}
    with patch("landline.runtime.owner_mirror.CUSTOM_COMMANDS", custom), \
            patch("landline.runtime.commands.CUSTOM_COMMANDS", custom):
        daemon._process_item_batch([
            make_item(1, kind=InboundKind.COMMAND, text="/maple dailies"),
            make_item(2, kind=InboundKind.COMMAND, text="/setpass s3cret"),
            make_item(3, kind=InboundKind.COMMAND, text="/unlockdoor 1234"),
            make_item(4, kind=InboundKind.COMMAND, text="/passcode 9999"),
        ])
    # Cut right after the fragment (audit r1 n1): nothing past "unlock" / "pass" is ever mirrored.
    assert [m.text for m in mirror.owner_messages()] == ["/maple dailies", "/setpass", "/unlock", "/pass"]


def test_a_locked_voice_batch_never_reaches_the_mirror_hook(mirrored_core):
    daemon, _, mirror, _ = mirrored_core
    daemon._process_item_batch([voice_item(1), voice_item(2)])   # locked: LOCKED_HELP, transcript markers
    assert mirror.owner_messages() == []


def test_a_refused_document_while_locked_never_reaches_the_mirror_hook(mirrored_core):
    daemon, _, mirror, _ = mirrored_core
    bad = make_item(1, kind=InboundKind.DOCUMENT, media=(
        MediaRef(ref="d", source_field="document", size_bytes=5, original_filename="setup.exe"),))
    daemon._process_item_batch([bad])
    assert mirror.owner_messages() == []
