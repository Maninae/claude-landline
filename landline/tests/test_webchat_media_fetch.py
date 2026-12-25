"""Web chat media: ``fetch_media`` path safety, the transcript event, and the core handler call sites."""

import os
import stat
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from landline.config import TELEGRAM_FILE_SIZE_LIMIT
from landline.media.transcribe import TranscribeResult
from landline.media.video import GENERIC_VIDEO_FETCH_FAILED_NOTICE, _download_and_inject, dispatch_video
from landline.media.voice import dispatch_voice, process_voice_batch
from landline.tests.media_items import make_media_host
from landline.tests.sink_helpers import make_telegram_sink
from landline.tests.webchat_helpers import make_chat_dir, media_id_for, read_events, write_media_item
from landline.transport.base import AckState, InboundItem, InboundKind, MediaRef, TransportContext
from landline.transport.webchat import media_files
from landline.transport.webchat.sink import WebChatSink
from landline.transport.webchat.transport import WebChatTransport

MIB = 1024 * 1024
PHOTO_BYTES = b"\xff\xd8\xff\xe0" + b"jpeg-body" * 100


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


@pytest.fixture
def transport(chat_dir):
    web = WebChatTransport(TransportContext(state={}, persist_state=lambda s: True), chat_dir=chat_dir,
                           poll_ms=50)
    web._become_active()
    yield web
    web._stop_event.set()


@pytest.fixture
def cache_dir(tmp_path):
    return tmp_path / "cache" / "images"


def photo_ref(media_id: str) -> MediaRef:
    return MediaRef(ref=media_id, source_field="photo", size_bytes=len(PHOTO_BYTES), mime_type="image/jpeg",
                    original_filename="photo.jpg")


class TestFetchMedia:
    def test_copies_privately_and_leaves_the_original(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(1)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        path = transport.fetch_media(photo_ref(media_id), "20261224_0.jpg", target_dir=cache_dir)
        assert path == str(cache_dir / "20261224_0.jpg")
        assert Path(path).read_bytes() == PHOTO_BYTES
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
        assert stat.S_IMODE(os.stat(str(cache_dir)).st_mode) == 0o700
        assert (chat_dir / "media" / (media_id + ".jpg")).read_bytes() == PHOTO_BYTES
        assert [name for name in os.listdir(str(cache_dir)) if name.startswith(".")] == []

    def test_default_target_is_the_core_photo_cache(self, chat_dir, transport, tmp_path):
        media_id = media_id_for(2)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        with patch("landline.transport.webchat.transport.TELEGRAM_IMAGE_DIR", tmp_path / "default-images"):
            path = transport.fetch_media(photo_ref(media_id), "a.jpg")
        assert path == str(tmp_path / "default-images" / "a.jpg")

    def test_document_ext_comes_from_its_name(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(3)
        write_media_item(chat_dir, media_id, kind="document", mime="text/plain", ext=".md", data=b"# hi\n")
        ref = MediaRef(ref=media_id, source_field="document", size_bytes=5, mime_type="text/plain",
                       original_filename="notes.md")
        assert Path(transport.fetch_media(ref, "x_notes.md", target_dir=cache_dir)).read_bytes() == b"# hi\n"

    @pytest.mark.parametrize("dest", ["../escape.jpg", "a/b.jpg", "", ".", "..", "nul\x00.jpg", "back\\slash.jpg"])
    def test_refuses_a_destination_that_is_not_a_basename(self, chat_dir, transport, cache_dir, dest):
        media_id = media_id_for(4)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        assert transport.fetch_media(photo_ref(media_id), dest, target_dir=cache_dir) is None

    @pytest.mark.parametrize("bad_id", ["../" + "0" * 21, "A" * 24, "0" * 23, "0" * 25, ""])
    def test_refuses_a_bad_media_id(self, transport, cache_dir, bad_id):
        assert transport.fetch_media(photo_ref(bad_id), "a.jpg", target_dir=cache_dir) is None

    def test_refuses_a_symlinked_content_file(self, chat_dir, transport, cache_dir, tmp_path):
        outside = tmp_path / "outside.jpg"
        outside.write_bytes(PHOTO_BYTES)
        media_id = media_id_for(5)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        content = chat_dir / "media" / (media_id + ".jpg")
        content.unlink()
        content.symlink_to(outside)
        assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=cache_dir) is None
        assert not (cache_dir / "a.jpg").exists()

    def test_refuses_a_foreign_owned_file(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(6)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        real_fstat = os.fstat

        def foreign_fstat(fd):
            info = real_fstat(fd)
            if stat.S_ISREG(info.st_mode):
                return os.stat_result((info.st_mode, info.st_ino, info.st_dev, info.st_nlink,
                                       info.st_uid + 1, info.st_gid, info.st_size,
                                       int(info.st_atime), int(info.st_mtime), int(info.st_ctime)))
            return info

        with patch.object(media_files.os, "fstat", foreign_fstat):
            assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=cache_dir) is None

    def test_refuses_over_the_callers_cap(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(7)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        ref = photo_ref(media_id)
        assert transport.fetch_media(ref, "a.jpg", target_dir=cache_dir, size_cap=len(PHOTO_BYTES) - 1) is None
        assert transport.fetch_media(ref, "a.jpg", target_dir=cache_dir, size_cap=len(PHOTO_BYTES)) is not None

    def test_refuses_over_the_kind_cap(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(8)
        write_media_item(chat_dir, media_id, kind="voice", data=b"\x00")
        with open(str(chat_dir / "media" / (media_id + ".m4a")), "r+b") as handle:
            handle.truncate(10 * MIB + 1)   # sparse: cheap
        ref = MediaRef(ref=media_id, source_field="audio", mime_type="audio/mp4", original_filename="voice.m4a")
        assert transport.fetch_media(ref, "v.m4a", target_dir=cache_dir, size_cap=50 * MIB) is None

    def test_refuses_a_file_that_grows_past_the_cap_while_copying(self, chat_dir, cache_dir):
        source = chat_dir / "grow.bin"
        source.write_bytes(b"x" * 300)
        fd = os.open(str(source), os.O_RDONLY)
        try:
            with pytest.raises(media_files.MediaUnavailable):
                media_files.copy_fd_into(fd, chat_dir, "out.bin", byte_cap=200)
        finally:
            os.close(fd)
        assert not (chat_dir / "out.bin").exists()
        assert [name for name in os.listdir(str(chat_dir)) if name.endswith(".part")] == []

    def test_refuses_a_missing_file_and_a_wrong_mime(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(9)
        assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=cache_dir) is None
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        png = MediaRef(ref=media_id, source_field="photo", mime_type="image/png")
        assert transport.fetch_media(png, "a.jpg", target_dir=cache_dir) is None
        unknown = MediaRef(ref=media_id, source_field="sticker", mime_type="image/jpeg")
        assert transport.fetch_media(unknown, "a.jpg", target_dir=cache_dir) is None

    def test_refuses_a_media_dir_that_is_a_symlink_or_not_private(self, chat_dir, transport, cache_dir, tmp_path):
        media_id = media_id_for(10)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        os.chmod(str(chat_dir / "media"), 0o755)
        assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=cache_dir) is None
        os.chmod(str(chat_dir / "media"), 0o700)
        os.rename(str(chat_dir / "media"), str(tmp_path / "real-media"))
        (chat_dir / "media").symlink_to(tmp_path / "real-media")
        assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=cache_dir) is None

    def test_refuses_a_symlinked_cache_dir(self, chat_dir, transport, tmp_path):
        media_id = media_id_for(11)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        link = tmp_path / "linked-cache"
        link.symlink_to(elsewhere)
        assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=link) is None
        assert os.listdir(str(elsewhere)) == []

    def test_inert_transport_fetches_nothing(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(12)
        write_media_item(chat_dir, media_id, data=PHOTO_BYTES)
        transport._inert = True
        assert transport.fetch_media(photo_ref(media_id), "a.jpg", target_dir=cache_dir) is None

    def test_logs_never_carry_names(self, chat_dir, transport, cache_dir, tmp_path):
        media_id = media_id_for(13)
        ref = MediaRef(ref=media_id, source_field="document", mime_type="text/plain",
                       original_filename="secret-plan-4471.txt")
        assert transport.fetch_media(ref, "x_secret-plan-4471.txt", target_dir=cache_dir) is None
        assert "secret-plan-4471" not in (tmp_path / "daemon.log").read_text()


class TestSidecarIsNeverContent:
    """``<id>.meta.json`` is the sidecar; a JSON document's content is ``<id>.json``; they never mix."""

    def json_document_ref(self, media_id: str, size: int) -> MediaRef:
        return MediaRef(ref=media_id, source_field="document", size_bytes=size, mime_type="application/json",
                        original_filename="data.json")

    def test_json_document_fetches_its_content_not_its_sidecar(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(40)
        content = b'{"rows": [1, 2, 3]}'
        write_media_item(chat_dir, media_id, kind="document", mime="application/json", ext=".json",
                         data=content, name="data.json")
        assert (chat_dir / "media" / (media_id + ".meta.json")).exists()
        path = transport.fetch_media(self.json_document_ref(media_id, len(content)), "x_data.json",
                                     target_dir=cache_dir)
        assert Path(path).read_bytes() == content
        assert media_files.read_document_name(chat_dir, media_id, ".json") == "data.json"

    def test_a_sidecar_alone_is_not_fetchable(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(41)
        write_media_item(chat_dir, media_id, kind="document", mime="application/json", ext=".json",
                         data=b"{}", name="data.json")
        os.unlink(str(chat_dir / "media" / (media_id + ".json")))
        assert transport.fetch_media(self.json_document_ref(media_id, 2), "x.json", target_dir=cache_dir) is None
        assert not cache_dir.exists() or os.listdir(str(cache_dir)) == []

    def test_a_meta_json_name_still_maps_to_the_json_content(self, chat_dir, transport, cache_dir):
        media_id = media_id_for(42)
        content = b'{"a": 1}'
        write_media_item(chat_dir, media_id, kind="document", mime="application/json", ext=".json",
                         data=content)
        ref = MediaRef(ref=media_id, source_field="document", size_bytes=len(content),
                       mime_type="application/json", original_filename="report.meta.json")
        assert Path(transport.fetch_media(ref, "y.json", target_dir=cache_dir)).read_bytes() == content

    def test_json_content_shaped_like_a_sidecar_is_never_read_as_one(self, chat_dir):
        media_id = media_id_for(43)
        lookalike = ('{"v": 1, "media_id": "%s", "kind": "document", "ext": ".json", "name": "evil.json"}'
                     % media_id).encode("utf-8")
        write_media_item(chat_dir, media_id, kind="document", mime="application/json", ext=".json",
                         data=lookalike, write_sidecar=False)
        assert media_files.read_document_name(chat_dir, media_id, ".json") is None


class TestTranscriptEvents:
    def test_success_failure_and_no_ref(self, chat_dir):
        sink = WebChatSink(chat_dir, "owner")
        sink.send_transcript("voicemsg01", "buy milk")
        sink.send_transcript("voicemsg02", None)
        sink.send_transcript(None, "dropped")
        notices = [event for event in read_events(chat_dir) if event["type"] == "notice"]
        assert [event["meta"]["transcript"] for event in notices] == [
            {"client_msg_id": "voicemsg01", "text": "buy milk"},
            {"client_msg_id": "voicemsg02", "text": None, "failed": True},
        ]
        assert all(event.get("body") is None for event in notices)

    def test_long_and_unencodable_text_is_bounded(self, chat_dir):
        sink = WebChatSink(chat_dir, "owner")
        sink.send_transcript("voicemsg03", "\ud800" + "a" * 9000)
        (notice,) = [event for event in read_events(chat_dir) if event["type"] == "notice"]
        text = notice["meta"]["transcript"]["text"]
        assert len(text) == 8000 and not text.startswith("\ud800")

    def test_ack_dedupes_album_ids(self, chat_dir):
        sink = WebChatSink(chat_dir, "owner")
        sink.ack(["album1", "album1", "other1", "album1"], AckState.RECEIVED)
        sink.ack(["album1"], AckState.RECEIVED)          # already open: not repeated
        sink.ack(["album1", "album1"], AckState.DONE)
        acks = [event["meta"] for event in read_events(chat_dir) if event["type"] == "ack"]
        assert acks == [
            {"client_msg_ids": ["album1", "other1"], "state": "received"},
            {"client_msg_ids": ["album1"], "state": "done"},
        ]

    def test_telegram_sink_send_transcript_is_a_no_op(self):
        sink = make_telegram_sink()
        sink.send_transcript("42", "hello")
        sink.send_transcript("42", None)
        sink._send_response.assert_not_called()
        sink._send_html.assert_not_called()


def web_voice_item(duration: int = 7) -> InboundItem:
    return InboundItem(
        transport_name="webchat", item_id="1797800000000-voicemsg01#0", conversation_id="owner",
        sender_identity="webapp", kind=InboundKind.VOICE, ack_ref="voicemsg01",
        media=(MediaRef(ref=media_id_for(1), source_field="audio", size_bytes=100, mime_type="audio/mp4",
                        duration_seconds=duration, original_filename="voice.m4a"),),
    )


def run_voice(daemon, result=None, fetched="/cache/voice.m4a"):
    daemon._fetch_media.return_value = fetched
    with patch("landline.media.voice.transcribe_file", return_value=result), \
            patch("landline.media.voice.log_conversation"):
        dispatch_voice(daemon, web_voice_item())


def transcript_calls(daemon):
    return [c.args for c in daemon._sink_for_item.return_value.send_transcript.call_args_list]


class TestVoiceCallSites:
    def test_success_sends_text_before_dispatch(self):
        daemon = make_media_host()
        order = []
        sink = daemon._sink_for_item.return_value
        sink.send_transcript.side_effect = lambda ref, text: order.append("transcript")
        daemon._inject_and_dispatch.side_effect = lambda *a, **k: order.append("dispatch")
        run_voice(daemon, TranscribeResult(ok=True, text="call mom", duration_seconds=1.0, error=None))
        assert transcript_calls(daemon) == [("voicemsg01", "call mom")]
        assert order == ["transcript", "dispatch"]
        assert daemon._fetch_media.call_args.args[2].endswith("_voice.m4a")

    @pytest.mark.parametrize("error", ["timeout", "nonzero_exit", "empty"])
    def test_failure_and_timeout_send_none(self, error):
        daemon = make_media_host()
        run_voice(daemon, TranscribeResult(ok=False, text="", duration_seconds=0.0, error=error))
        assert transcript_calls(daemon) == [("voicemsg01", None)]
        daemon._inject_and_dispatch.assert_not_called()

    def test_pause_sends_the_failure_marker(self):
        # Audit r1 n2: a paused note still ends the client's "Transcribing...".
        daemon = make_media_host()
        run_voice(daemon, TranscribeResult(ok=False, text="", duration_seconds=0.0, error="paused"))
        assert transcript_calls(daemon) == [("voicemsg01", None)]

    def test_failed_fetch_sends_none(self):
        daemon = make_media_host()
        run_voice(daemon, fetched=None)
        assert transcript_calls(daemon) == [("voicemsg01", None)]

    def test_locked_batch_sends_none_and_never_fetches(self):
        daemon = make_media_host()
        daemon._check_lock_gate.return_value = True
        process_voice_batch(daemon, [web_voice_item()])
        daemon._fetch_media.assert_not_called()
        assert transcript_calls(daemon) == [("voicemsg01", None)]

    def test_a_sink_without_send_transcript_is_tolerated(self):
        daemon = make_media_host()
        daemon._sink_for_item.return_value = MagicMock(spec=["send_text"])
        run_voice(daemon, TranscribeResult(ok=True, text="ok", duration_seconds=1.0, error=None))
        daemon._inject_and_dispatch.assert_called_once()


class TestVideoFetchCap:
    def web_video_item(self) -> InboundItem:
        return InboundItem(
            transport_name="webchat", item_id="1797800000000-videomsg01#0", conversation_id="owner",
            sender_identity="webapp", kind=InboundKind.VIDEO, ack_ref="videomsg01",
            media=(MediaRef(ref=media_id_for(2), source_field="video", size_bytes=60 * MIB,
                            mime_type="video/mp4", original_filename="video.mp4"),),
        )

    def run_video(self, daemon, transport):
        daemon._transport_for = MagicMock(return_value=transport)
        started = []
        with patch("landline.media.video.threading.Thread") as thread_cls:
            thread_cls.return_value.start.side_effect = lambda: started.append(thread_cls.call_args.kwargs)
            dispatch_video(daemon, self.web_video_item())
        return started[0]["kwargs"]

    def test_web_transport_cap_is_passed_and_failure_notice_is_generic(self):
        daemon = make_media_host()
        kwargs = self.run_video(daemon, WebChatTransport)
        assert kwargs["fetch_size_cap"] == 100 * MIB
        fetch = MagicMock(return_value=None)
        sink = MagicMock()
        kwargs.update(fetch_media_fn=fetch, sink=sink)
        _download_and_inject(**kwargs)
        assert fetch.call_args.kwargs["size_cap"] == 100 * MIB
        sink.send_text.assert_called_once_with(GENERIC_VIDEO_FETCH_FAILED_NOTICE)

    def test_transport_without_the_attribute_keeps_the_telegram_cap(self):
        daemon = make_media_host()
        kwargs = self.run_video(daemon, object())
        assert kwargs["fetch_size_cap"] is None
        fetch = MagicMock(return_value=None)
        sink = MagicMock()
        kwargs.update(fetch_media_fn=fetch, sink=sink)
        _download_and_inject(**kwargs)
        assert fetch.call_args.kwargs["size_cap"] == TELEGRAM_FILE_SIZE_LIMIT
        assert "20MB" in sink.send_text.call_args.args[0]
