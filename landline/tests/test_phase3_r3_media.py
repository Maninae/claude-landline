"""Phase 3 audit r3: honest Telegram audio decodes again (S4); album commit records are robust (n16),
live only inside a private ``.commits`` dir (n17), and a complete record finishes the file (n18).
"""

import json
import os
import shutil
import struct
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from landline.media.transcribe import TranscribeResult
from landline.tests.media_items import item_from_message, make_media_host
from landline.tests.webchat_helpers import make_chat_dir, media_id_for, write_media_item, write_media_spool_file
from landline.transport.base import MediaRef, TransportContext, TransportHooks
from landline.transport.webchat import media_commit_store, spool, upkeep
from landline.transport.webchat.transport import WebChatTransport

FFMPEG = shutil.which("ffmpeg")
needs_ffmpeg = pytest.mark.skipif(FFMPEG is None, reason="ffmpeg not installed")

# (file name a Telegram client might send, ffmpeg muxer, audio encoder) for honest audio outside the
# voice extensions; each is cached under a synthesized .m4a name and must still decode.
HONEST_TELEGRAM_AUDIO = [
    ("song.flac", "flac", "flac"),
    ("memo.aiff", "aiff", "pcm_s16be"),
    ("memo.caf", "caf", "pcm_s16le"),
    ("memo.mka", "matroska", "pcm_s16le"),
    ("memo.webm", "webm", "libopus"),
    ("memo.wma", "asf", "wmav2"),
    ("memo.ac3", "ac3", "ac3"),
    ("memo.w64", "w64", "pcm_s16le"),
    ("memo.tta", "tta", "tta"),
    ("memo.wv", "wv", "wavpack"),
    ("memo.mpeg", "mpeg", "mp2"),
]


def make_tone(path: Path, muxer: str, encoder: str, seconds: int = 3) -> None:
    """A short sine tone in ``muxer``/``encoder``; skips the case when this ffmpeg lacks the encoder."""
    result = subprocess.run(
        [FFMPEG, "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi",
         "-i", "sine=frequency=440:duration=%d:sample_rate=48000" % seconds, "-c:a", encoder,
         "-f", muxer, "-y", str(path)], capture_output=True, timeout=60)
    if result.returncode != 0:
        pytest.skip("this ffmpeg cannot write %s/%s" % (muxer, encoder))


@pytest.fixture
def voice_dir(tmp_path, monkeypatch):
    from landline.media import voice, voice_decode
    directory = tmp_path / "voice"
    directory.mkdir(mode=0o700)
    monkeypatch.setattr(voice, "TELEGRAM_VOICE_DIR", directory)
    monkeypatch.setattr(voice_decode, "TELEGRAM_VOICE_DIR", directory)
    return directory


class TestR3S4HonestTelegramAudioDecodes:
    @needs_ffmpeg
    @pytest.mark.real_voice_decode
    @pytest.mark.parametrize("sent_name,muxer,encoder", HONEST_TELEGRAM_AUDIO)
    def test_r3_s4_audio_cached_under_a_synthesized_name_decodes(self, voice_dir, sent_name, muxer, encoder):
        from landline.media import voice, voice_decode
        source = voice_dir.parent / sent_name
        make_tone(source, muxer, encoder)
        cached_name = voice._voice_filename(MediaRef(ref="x", source_field="audio", original_filename=sent_name))
        # A synthesized .m4a (or a kept .mpeg holding MPEG-PS): the name never names the real container.
        assert cached_name.endswith((".m4a", ".mpeg"))
        cached = voice_dir / cached_name
        shutil.copy(str(source), str(cached))
        with voice_decode.bounded_voice_clip(cached, voice.VOICE_DECODE_MAX_SECONDS, 30) as clip:
            assert (clip.ok, clip.error) == (True, None)
            assert 2.8 < clip.decoded_seconds < 3.3

    @needs_ffmpeg
    @pytest.mark.real_voice_decode
    def test_r3_s4_telegram_flac_reaches_claude_as_a_transcript(self, voice_dir):
        from landline.media import voice
        source = voice_dir.parent / "speech.flac"
        make_tone(source, "flac", "flac")
        item = item_from_message({"audio": {"file_id": "a-1", "duration": 3, "file_name": "speech.flac",
                                            "mime_type": "audio/flac", "file_size": source.stat().st_size}}, 1)
        daemon = make_media_host()

        def fetch(item_arg, media, dest_filename, target_dir):
            destination = Path(target_dir) / dest_filename
            shutil.copy(str(source), str(destination))
            return str(destination)

        daemon._fetch_media.side_effect = fetch
        whisper_inputs = []

        def fake_whisper(path, *args, **kwargs):
            whisper_inputs.append(Path(path).suffix)
            return TranscribeResult(ok=True, text="the passphrase is purple", duration_seconds=3.0, error=None)

        with patch("landline.media.voice.transcribe_file", side_effect=fake_whisper), \
                patch("landline.media.voice.log_conversation"):
            voice.dispatch_voice(daemon, item)
        assert whisper_inputs == [".wav"]
        prompt_text, _ = daemon._inject_and_dispatch.call_args.args
        assert "the passphrase is purple" in prompt_text
        assert "[voice note, 0:03," in prompt_text

    def test_r3_s4_whitelist_keeps_external_references_off(self):
        from landline.media.voice_decode import VOICE_INPUT_DEMUXERS, clip_command
        argv = clip_command("ffmpeg", Path("/in.m4a"), Path("/out.wav"), 180)
        assert "-enable_drefs" not in argv and "-use_absolute_path" not in argv   # ffmpeg default: off
        assert argv[argv.index("-protocol_whitelist") + 1] == "file"
        demuxers = set(VOICE_INPUT_DEMUXERS.split(","))
        assert {"flac", "matroska", "aiff", "caf", "asf", "w64", "ac3", "tta", "wv", "mpeg", "amr"} <= demuxers
        assert not {"concat", "hls", "dash", "sdp", "rtp", "rtsp", "lavfi", "image2", "ffmetadata", "mpegts"} & demuxers

    @needs_ffmpeg
    @pytest.mark.real_voice_decode
    def test_r3_s4_mp4_external_data_reference_is_not_followed(self, voice_dir):
        from landline.media import voice_decode
        victim = voice_dir / "victim_rel.m4a"
        make_tone(victim, "ipod", "aac")
        attacker = voice_dir / "attack.m4a"
        attacker.write_bytes(mp4_with_alias_reference(victim.read_bytes(), victim.name))
        with voice_decode.bounded_voice_clip(attacker, 180, 30) as clip:
            assert not clip.ok   # the zeroed sample data never turns into the sibling's audio
        with voice_decode.bounded_voice_clip(victim, 180, 30) as clip:
            assert clip.ok


def mp4_boxes(buffer: bytes, start: int, end: int):
    position = start
    while position + 8 <= end:
        size, kind = struct.unpack(">I4s", buffer[position:position + 8])
        if size < 8:
            return
        yield position, size, kind
        position += size


def alias_data_reference(target_name: str) -> bytes:
    """A QuickTime ``alis`` dref entry naming a sibling file (the r3 auditor's construction)."""
    name = target_name.encode()[:63]
    body = b"\0" * 4 + b"\0" * 10 + b"\0" * 28 + b"\0" * 12
    body += bytes([len(name)]) + name.ljust(63, b"\0") + b"\0" * 16 + struct.pack(">hh", 1, 1) + b"\0" * 16
    path = ("/" + target_name).encode()
    path += b"\0" * (len(path) & 1)
    body += struct.pack(">hh", 2, len(path)) + path + struct.pack(">hh", -1, 0)
    return struct.pack(">I4s", 8 + len(body), b"alis") + body


def mp4_with_alias_reference(victim: bytes, target_name: str) -> bytes:
    """``victim`` with its sample data zeroed and its audio dref pointing at ``target_name``."""
    def patch_boxes(start, end, path_kinds):
        out = b""
        for position, size, kind in mp4_boxes(victim, start, end):
            if path_kinds and kind == path_kinds[0]:
                if len(path_kinds) == 1:
                    payload = b"\0\0\0\0" + struct.pack(">I", 1) + alias_data_reference(target_name)
                else:
                    payload = patch_boxes(position + 8, position + size, path_kinds[1:])
                out += struct.pack(">I4s", 8 + len(payload), kind) + payload
            else:
                out += victim[position:position + size]
        return out

    result = b""
    for position, size, kind in mp4_boxes(victim, 0, len(victim)):
        if kind == b"mdat":
            result += victim[position:position + 8] + b"\0" * (size - 8)
        elif kind == b"moov":
            result += patch_boxes(position, position + size, [b"moov", b"trak", b"mdia", b"minf", b"dinf", b"dref"])
        else:
            result += victim[position:position + size]
    return result


# --- album commit records -------------------------------------------------------------------------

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
    attachments = [write_media_item(chat_dir, media_id_for(index)) for index in range(count)]
    return write_media_spool_file(chat_dir, client_msg_id, attachments, caption="c")


def write_record(chat_dir: Path, spool_path: Path, raw: bytes) -> Path:
    commits = chat_dir / "inbound" / media_commit_store.COMMITS_DIRNAME
    spool.ensure_private_subdir(commits)
    record = commits / spool_path.name
    fd = os.open(str(record), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, raw)
    finally:
        os.close(fd)
    return record


def record_for(spool_path: Path, committed, total: int = 3, **overrides) -> bytes:
    info = os.stat(str(spool_path))
    record = {"v": 1, "ino": info.st_ino, "mtime_ns": info.st_mtime_ns, "size": info.st_size,
              "total": total, "committed": committed}
    record.update(overrides)
    return json.dumps(record).encode()


class TestR3N16MalformedRecordNeverRaises:
    @pytest.mark.parametrize("raw", [
        b"[" * 3000,                      # RecursionError inside json
        b"{" * 2000,
        b'{"v":1,"ino":' + b"9" * 4000 + b"}",
        b" " * 5000,
    ])
    def test_r3_n16_malformed_record_is_treated_as_absent(self, chat_dir, transport, raw):
        path = write_album(chat_dir, "album00n16")
        write_record(chat_dir, path, raw)
        assert indices(transport.drain()) == [0, 1, 2]

    @pytest.mark.parametrize("overrides", [
        {"v": True},
        {"ino": "float"},
        {"total": 3.0},
        {"committed": [1, 1]},
        {"committed": [True]},
        {"committed": "1"},
    ])
    def test_r3_n16_wrong_types_are_treated_as_absent(self, chat_dir, transport, overrides):
        path = write_album(chat_dir, "album01n16")
        if overrides.get("ino") == "float":
            overrides = {"ino": float(os.stat(str(path)).st_ino)}
        committed = overrides.pop("committed", [1])
        write_record(chat_dir, path, record_for(path, committed, **overrides))
        assert indices(transport.drain()) == [0, 1, 2]

    def test_r3_n16_an_exploding_lookup_is_contained_in_drain(self, chat_dir, transport):
        write_album(chat_dir, "album02n16")
        with patch.object(transport._multi_item_commits, "register", side_effect=RecursionError):
            assert indices(transport.drain()) == [0, 1, 2]

    def test_r3_n16_the_failure_is_logged_by_class_name(self, chat_dir, transport):
        path = write_album(chat_dir, "album03n16")
        write_record(chat_dir, path, b"[" * 3000)
        lines = []
        with patch.object(media_commit_store, "log", side_effect=lines.append):
            transport.drain()
        assert lines == ["webchat: ignoring an album commit record: RecursionError"]


class TestR3N17CommitsDirIsPrivate:
    def test_r3_n17_spool_setup_creates_commits_dir_private(self, chat_dir):
        info = os.lstat(str(chat_dir / "inbound" / media_commit_store.COMMITS_DIRNAME))
        assert info.st_mode & 0o777 == 0o700

    def test_r3_n17_symlinked_commits_dir_makes_the_transport_inert(self, tmp_path, chat_dir, transport):
        victim = tmp_path / "victim"
        victim.mkdir(mode=0o700)
        for name in ("id_ed25519", "notes.txt"):
            (victim / name).write_text("precious")
        commits = chat_dir / "inbound" / media_commit_store.COMMITS_DIRNAME
        os.rmdir(str(commits))
        os.symlink(str(victim), str(commits))
        write_album(chat_dir, "album00n17")
        assert upkeep.check_privacy(chat_dir) == upkeep.PRIVACY_REFUSED
        assert transport.drain() == []
        assert sorted(os.listdir(str(victim))) == ["id_ed25519", "notes.txt"]

    def test_r3_n17_store_never_follows_a_symlinked_dir(self, tmp_path, chat_dir):
        victim = tmp_path / "victim"
        victim.mkdir(mode=0o700)
        (victim / "id_ed25519").write_text("precious")
        path = write_album(chat_dir, "album01n17")
        (victim / path.name).write_bytes(record_for(path, [0, 2]))
        os.chmod(str(victim / path.name), 0o600)
        inbound = chat_dir / "inbound"
        commits = inbound / media_commit_store.COMMITS_DIRNAME
        os.rmdir(str(commits))
        os.symlink(str(victim), str(commits))
        info = os.stat(str(path))
        identity = (info.st_ino, info.st_mtime_ns, info.st_size)
        assert media_commit_store.load_committed_indices(inbound, path.name, identity, 3) == frozenset()
        media_commit_store.delete_records_except(inbound, [])
        media_commit_store.save_committed_indices(inbound, path.name, identity, 3, [1])
        assert sorted(os.listdir(str(victim))) == sorted(["id_ed25519", path.name])
        assert json.loads((victim / path.name).read_text())["committed"] == [0, 2]

    def test_r3_n17_foreign_mode_commits_dir_is_refused(self, chat_dir):
        commits = chat_dir / "inbound" / media_commit_store.COMMITS_DIRNAME
        os.chmod(str(commits), 0o755)
        assert upkeep.check_privacy(chat_dir) == upkeep.PRIVACY_REFUSED


class TestR3N18CompleteRecordFinishesTheFile:
    def test_r3_n18_complete_record_unlinks_the_spool_file_and_record(self, chat_dir, transport):
        path = write_album(chat_dir, "album00n18")
        write_record(chat_dir, path, record_for(path, [0, 1, 2]))
        assert transport.drain() == []
        assert not path.exists()
        assert not media_commit_store.has_record(chat_dir / "inbound", path.name)
        assert not transport.has_pending()

    def test_r3_n18_complete_one_item_voice_record_finishes_too(self, chat_dir, transport):
        attachment = write_media_item(chat_dir, media_id_for(9), kind="voice", duration_s=3.0)
        path = write_media_spool_file(chat_dir, "voice00n18", [attachment])
        write_record(chat_dir, path, record_for(path, [0], total=1))
        assert transport.drain() == []
        assert not path.exists() and not transport.has_pending()

    def test_r3_n18_record_for_another_file_version_starts_over(self, chat_dir, transport):
        path = write_album(chat_dir, "album01n18")
        info = os.stat(str(path))
        write_record(chat_dir, path, record_for(path, [0, 1, 2], mtime_ns=info.st_mtime_ns + 1))
        assert indices(transport.drain()) == [0, 1, 2]
        assert path.exists()

    def test_r3_n18_record_with_another_item_count_starts_over(self, chat_dir, transport):
        path = write_album(chat_dir, "album02n18")
        write_record(chat_dir, path, record_for(path, [0, 1], total=2))
        assert indices(transport.drain()) == [0, 1, 2]

    def test_r3_n18_failed_last_unlink_is_finished_on_the_next_drain(self, chat_dir, transport):
        path = write_album(chat_dir, "album03n18")
        items = transport.drain()
        transport.commit_item(items[0])
        transport.commit_item(items[1])
        with patch("landline.transport.webchat.spool_disposal.unlink_spool_file", side_effect=OSError):
            with pytest.raises(OSError):
                transport.commit_item(items[2])
        transport.release_items(items)
        assert transport.drain() == []
        assert not path.exists()
        assert not media_commit_store.has_record(chat_dir / "inbound", path.name)
