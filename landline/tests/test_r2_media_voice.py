"""Audit r2: album commits survive release and restart (S3, n7), ffmpeg reads only voice containers (n11),
the voice prompt shows the decoded length (n12).

S3 drives the real ``WebChatTransport.drain`` / ``commit_item`` / ``release_items`` sequence the core uses.
"""

import os
import shutil
import subprocess
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import pytest

from landline.media.transcribe import TranscribeResult
from landline.tests.media_items import item_from_message, make_media_host
from landline.tests.webchat_helpers import make_chat_dir, media_id_for, write_media_spool_file
from landline.transport.base import TransportContext, TransportHooks
from landline.transport.webchat import media_commit_store, spool
from landline.transport.webchat.transport import WebChatTransport

FFMPEG = shutil.which("ffmpeg")
needs_ffmpeg = pytest.mark.skipif(FFMPEG is None, reason="ffmpeg not installed")


def photo_attachment(index: int):
    return {"media_id": media_id_for(index), "kind": "photo", "mime": "image/jpeg", "ext": ".jpg",
            "size": 1000, "duration_s": None}


def new_transport(chat_dir: Path) -> WebChatTransport:
    web = WebChatTransport(TransportContext(state={}, persist_state=lambda s: True), chat_dir=chat_dir, poll_ms=50)
    web._become_active()
    web._hooks = TransportHooks(wake=lambda: None, request_pause=lambda name: None)
    return web


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


@pytest.fixture
def transport(chat_dir):
    web = new_transport(chat_dir)
    yield web
    web._stop_event.set()


def indices(items):
    return [int(item.item_id.rsplit("#", 1)[1]) for item in items]


def write_album(chat_dir: Path, client_msg_id: str, count: int = 3) -> Path:
    return write_media_spool_file(chat_dir, client_msg_id, [photo_attachment(i) for i in range(count)], caption="c")


class TestR2S3CommitsSurviveRelease:
    def test_r2_s3_sequence_a_committed_part_is_never_redelivered(self, chat_dir, transport):
        write_album(chat_dir, "album00001")
        first = transport.drain()
        transport.commit_item(first[1])
        transport.release_items(first)
        second = transport.drain()
        transport.release_items(second)
        third = transport.drain()
        assert (indices(first), indices(second), indices(third)) == ([0, 1, 2], [0, 2], [0, 2])

    def test_r2_s3_sequence_b_file_kept_until_every_part_is_committed(self, chat_dir, transport):
        path = write_album(chat_dir, "album00002")
        first = transport.drain()
        transport.commit_item(first[1])
        transport.release_items(first)
        second = transport.drain()
        assert indices(second) == [0, 2]
        transport.commit_item(second[0])
        transport.release_items(second)
        third = transport.drain()
        assert indices(third) == [2]
        assert path.exists()
        transport.release_items(third)
        restarted = new_transport(chat_dir)
        try:
            again = restarted.drain()
            assert indices(again) == [2]            # restart: exactly the uncommitted part
            restarted.commit_item(again[0])
        finally:
            restarted._stop_event.set()
        assert not path.exists()
        assert not media_commit_store.has_record(chat_dir / "inbound", path.name)

    def test_r2_s3_restart_after_every_partial_commit(self, chat_dir, transport):
        write_album(chat_dir, "album00003", count=4)
        items = transport.drain()
        transport.commit_item(items[3])
        transport.commit_item(items[1])
        restarted = new_transport(chat_dir)
        try:
            assert indices(restarted.drain()) == [0, 2]
        finally:
            restarted._stop_event.set()


class TestR2N7RewriteStartsOver:
    def test_r2_n7_same_count_rewrite_delivers_the_new_file_whole(self, chat_dir, transport):
        path = write_album(chat_dir, "album00004")
        first = transport.drain()
        transport.commit_item(first[1])
        transport.release_items(first)
        os.unlink(str(path))
        write_album(chat_dir, "album00004")      # same name, same count, a new file
        assert indices(transport.drain()) == [0, 1, 2]

    def test_r2_n7_a_stale_disk_record_is_ignored_after_a_rewrite(self, chat_dir, transport):
        path = write_album(chat_dir, "album00005")
        transport.commit_item(transport.drain()[0])
        os.unlink(str(path))
        write_album(chat_dir, "album00005")
        restarted = new_transport(chat_dir)
        try:
            assert indices(restarted.drain()) == [0, 1, 2]
        finally:
            restarted._stop_event.set()

    def test_r2_n7_a_corrupt_or_foreign_record_is_ignored(self, chat_dir, transport):
        path = write_album(chat_dir, "album00006")
        commits_dir = chat_dir / "inbound" / media_commit_store.COMMITS_DIRNAME
        spool.ensure_private_subdir(commits_dir)
        (commits_dir / path.name).write_text("{not json")
        assert indices(transport.drain()) == [0, 1, 2]


class TestR2N11FfmpegReadsOnlyVoiceContainers:
    def test_r2_n11_clip_command_pins_protocol_and_demuxers(self):
        from landline.media.voice_decode import clip_command
        argv = clip_command("ffmpeg", Path("/in.m4a"), Path("/out.wav"), 185)
        before_input = argv[:argv.index("-i")]
        assert before_input[before_input.index("-protocol_whitelist") + 1] == "file"
        demuxers = before_input[before_input.index("-format_whitelist") + 1].split(",")
        assert {"mov", "ogg", "mp3", "wav", "aac"} <= set(demuxers)   # widened in audit r3 (S4)
        assert not {"concat", "hls", "dash", "sdp", "rtp", "lavfi", "image2", "ffmetadata"} & set(demuxers)

    @needs_ffmpeg
    @pytest.mark.real_voice_decode
    def test_r2_n11_concat_script_cannot_decode_a_sibling(self, tmp_path, monkeypatch):
        from landline.media import voice_decode
        voice_dir = tmp_path / "voice"
        voice_dir.mkdir()
        monkeypatch.setattr(voice_decode, "TELEGRAM_VOICE_DIR", voice_dir)
        subprocess.run([FFMPEG, "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi",
                        "-i", "sine=frequency=440:duration=3", "-c:a", "aac", "-y", str(voice_dir / "sibling.m4a")],
                       check=True, timeout=60)
        script = voice_dir / "attack.m4a"
        script.write_text("ffconcat version 1.0\nfile 'sibling.m4a'\n")
        with voice_decode.bounded_voice_clip(script, 185, 20) as clip:
            assert (clip.ok, clip.error) == (False, "decode_failed")
        with voice_decode.bounded_voice_clip(voice_dir / "sibling.m4a", 185, 20) as clip:
            assert clip.ok and 2.9 < clip.decoded_seconds < 3.2


class TestR2N12PromptShowsDecodedLength:
    def test_r2_n12_decoded_not_declared_duration(self, monkeypatch):
        from landline.media import voice, voice_decode

        @contextmanager
        def short_clip(audio_path, max_seconds, timeout_seconds, pause_flag=None):
            yield voice_decode.BoundedVoiceClip(ok=True, wav_path=Path(audio_path), decoded_seconds=2.59,
                                                elapsed_seconds=0.0, error=None)

        monkeypatch.setattr(voice, "bounded_voice_clip", short_clip)
        daemon = make_media_host()
        daemon._fetch_media.return_value = "/c/voice.m4a"
        item = item_from_message({"voice": {"file_id": "v-1", "duration": 170}}, 1)
        with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
                ok=True, text="hello", duration_seconds=1.0, error=None)), \
                patch("landline.media.voice.log_conversation"):
            voice.dispatch_voice(daemon, item)
        prompt_text, _ = daemon._inject_and_dispatch.call_args.args
        assert "[voice note, 0:03, transcribed locally with whisper]" in prompt_text
        assert "2:50" not in prompt_text
