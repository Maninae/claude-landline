"""End to end: web chat ``media`` spool files through the real daemon loop and the core media handlers.

Reuses the ``web_daemon`` fixture (real ``WebChatTransport``, real pump and
sender, a scripted Claude process). The core media caches are pointed at the
test's tmp dir, and whisper is replaced by a fixed result.
"""

import contextlib
import os
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from landline.media.transcribe import TranscribeResult
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE
from landline.tests.test_webchat_daemon_e2e import spool_names, wait_until, web_daemon  # noqa: F401
from landline.tests.webchat_helpers import (
    media_id_for,
    read_events,
    write_media_item,
    write_media_spool_file,
    write_spool_file,
)

PHOTO_BYTES = [b"\xff\xd8\xff\xe0photo-%d" % index for index in range(2)]


@pytest.fixture
def media_caches(tmp_path):
    caches = {name: tmp_path / "media-cache" / name for name in ("images", "files", "voice", "videos")}
    with contextlib.ExitStack() as stack:
        for target, key in (
            ("landline.transport.webchat.transport.TELEGRAM_IMAGE_DIR", "images"),
            ("landline.media.document.TELEGRAM_FILE_DIR", "files"),
            ("landline.media.voice.TELEGRAM_VOICE_DIR", "voice"),
            ("landline.media.video.TELEGRAM_VIDEO_DIR", "videos"),
        ):
            stack.enter_context(patch(target, caches[key]))
        yield caches


def unlock(daemon, chat_dir: Path) -> None:
    write_spool_file(chat_dir, "unlock0001", kind="unlock", text=FAKE_UNLOCK_PASSPHRASE, epoch_ms=1797800000001)
    wait_until(lambda: not daemon._lock_manager.is_locked, "unlock")
    wait_until(lambda: spool_names(chat_dir) == [], "unlock commit")


def acks(chat_dir: Path):
    return [event["meta"] for event in read_events(chat_dir) if event["type"] == "ack"]


def test_album_document_and_voice_reach_claude(web_daemon, media_caches):   # noqa: F811
    daemon, chat_dir, processes, _ = web_daemon
    unlock(daemon, chat_dir)

    # 1. A two-photo album with a caption: ONE Claude turn listing both copied files.
    attachments = [write_media_item(chat_dir, media_id_for(i), data=PHOTO_BYTES[i]) for i in range(2)]
    write_media_spool_file(chat_dir, "albummsg01", attachments, caption="Which one is sharper?",
                           epoch_ms=1797800000002)
    wait_until(lambda: processes and len(processes[0].user_turns) >= 1, "album turn")
    wait_until(lambda: spool_names(chat_dir) == [], "album commit")
    album_turn = processes[0].user_turns[0]
    assert "Which one is sharper?" in album_turn
    # Turns are JSON stream lines, so a prompt newline shows as the two characters backslash-n.
    assert "[via web]\\nWhich one is sharper?" in album_turn and "[via telegram]" not in album_turn
    copied = sorted(os.listdir(str(media_caches["images"])))
    assert len(copied) == 2
    for name in copied:
        assert str(media_caches["images"] / name) in album_turn
    assert sorted((media_caches["images"] / name).read_bytes() for name in copied) == sorted(PHOTO_BYTES)
    assert all((chat_dir / "media" / (media_id_for(i) + ".jpg")).exists() for i in range(2))  # copied, not moved
    wait_until(lambda: {"client_msg_ids": ["albummsg01"], "state": "done"} in acks(chat_dir), "album done")
    assert acks(chat_dir).count({"client_msg_ids": ["albummsg01"], "state": "received"}) == 1

    # 2. A document: its sidecar name reaches Claude in the document frame.
    document = write_media_item(chat_dir, media_id_for(5), kind="document", mime="text/plain", ext=".csv",
                                data=b"a,b\n1,2\n", name="Budget 2027.csv")
    write_media_spool_file(chat_dir, "docmsg0001", [document], epoch_ms=1797800000003)
    wait_until(lambda: len(processes[0].user_turns) >= 2, "document turn")
    document_turn = processes[0].user_turns[1]
    assert "<document_filename>Budget 2027.csv</document_filename>" in document_turn
    assert "[via web]\\n" in document_turn
    (copied_doc,) = os.listdir(str(media_caches["files"]))
    assert (media_caches["files"] / copied_doc).read_bytes() == b"a,b\n1,2\n"

    # 3. A voice note: the transcript event lands under the owner bubble before Claude's reply.
    voice = write_media_item(chat_dir, media_id_for(6), kind="voice", data=b"\x00\x00\x00\x18ftypM4A ",
                             duration_s=4.2)
    with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
            ok=True, text="remind me about the dentist", duration_seconds=1.0, error=None)):
        write_media_spool_file(chat_dir, "voicemsg01", [voice], epoch_ms=1797800000004)
        wait_until(lambda: len(processes[0].user_turns) >= 3, "voice turn")
    assert "remind me about the dentist" in processes[0].user_turns[2]
    assert "[via web]\\n[voice note" in processes[0].user_turns[2]
    wait_until(lambda: spool_names(chat_dir) == [], "voice commit")
    events = read_events(chat_dir)
    transcript_index = next(index for index, event in enumerate(events)
                            if (event.get("meta") or {}).get("transcript"))
    assert events[transcript_index]["meta"]["transcript"] == {
        "client_msg_id": "voicemsg01", "text": "remind me about the dentist"}
    last_turn_start = max(index for index, event in enumerate(events) if event["type"] == "turn_start")
    assert transcript_index < last_turn_start


def test_locked_media_is_never_fetched(web_daemon, media_caches):   # noqa: F811
    daemon, chat_dir, processes, _ = web_daemon
    wait_until(lambda: any((e.get("meta") or {}).get("lock") == "locked" for e in read_events(chat_dir)),
               "locked notice")
    attachment = write_media_item(chat_dir, media_id_for(9), data=PHOTO_BYTES[0])
    write_media_spool_file(chat_dir, "lockedpic1", [attachment], epoch_ms=1797800000005)
    wait_until(lambda: spool_names(chat_dir) == [], "locked commit")
    time.sleep(0.2)
    assert not media_caches["images"].exists() or os.listdir(str(media_caches["images"])) == []
    assert not processes or processes[0].user_turns == []
