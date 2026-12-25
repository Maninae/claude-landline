"""Audit r1 n6 (a copy that ends short is refused) and n8 (the video size shown comes from the copied file)."""

import os
from unittest.mock import MagicMock, patch

import pytest

from landline.media.video import _download_and_inject
from landline.tests.webchat_helpers import make_chat_dir, media_id_for, write_media_item
from landline.transport.base import InboundItem, InboundKind, MediaRef, TransportContext
from landline.transport.webchat import media_files
from landline.transport.webchat.transport import WebChatTransport

MIB = 1024 * 1024


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


@pytest.fixture
def transport(chat_dir):
    web = WebChatTransport(TransportContext(state={}, persist_state=lambda s: True), chat_dir=chat_dir, poll_ms=50)
    web._become_active()
    yield web
    web._stop_event.set()


class TestR1N6ShortCopy:
    def test_r1_n6_source_truncated_mid_copy_returns_none(self, chat_dir, transport, tmp_path):
        media_id = media_id_for(1)
        write_media_item(chat_dir, media_id, data=b"\xff\xd8\xff\xe0" + b"j" * (5 * MIB))
        source_path = chat_dir / "media" / (media_id + ".jpg")
        cache_dir = tmp_path / "cache" / "images"
        real_prepare = media_files.prepare_cache_dir

        def truncate_then_prepare(target_dir):
            # Runs after the open-time fstat, before the copy loop.
            os.truncate(str(source_path), 131072)
            real_prepare(target_dir)

        ref = MediaRef(ref=media_id, source_field="photo", size_bytes=5 * MIB, mime_type="image/jpeg",
                       original_filename="photo.jpg")
        with patch("landline.transport.webchat.media_files.prepare_cache_dir", side_effect=truncate_then_prepare):
            assert transport.fetch_media(ref, "out.jpg", target_dir=cache_dir) is None
        assert os.listdir(str(cache_dir)) == []

    def test_r1_n6_copy_fd_into_refuses_a_size_mismatch(self, chat_dir):
        source = chat_dir / "short.bin"
        source.write_bytes(b"x" * 100)
        fd = os.open(str(source), os.O_RDONLY)
        try:
            with pytest.raises(media_files.MediaUnavailable):
                media_files.copy_fd_into(fd, chat_dir, "out.bin", byte_cap=1000, expected_size=200)
        finally:
            os.close(fd)
        assert not (chat_dir / "out.bin").exists()
        assert [name for name in os.listdir(str(chat_dir)) if name.endswith(".part")] == []


class TestR1N8VideoSizeFromTheCopiedFile:
    def test_r1_n8_notice_and_prompt_use_the_real_size(self, tmp_path):
        local_file = tmp_path / "video.mp4"
        local_file.write_bytes(b"\x00" * 3072)
        media = MediaRef(ref=media_id_for(2), source_field="video", size_bytes=1, mime_type="video/mp4",
                         original_filename="video.mp4")
        item = InboundItem(transport_name="webchat", conversation_id="web", item_id="m#0", ack_ref="m", sender_identity="owner",
                           kind=InboundKind.VIDEO, media=[media])
        sink = MagicMock()
        with patch("landline.media.video._write_inject_file", return_value="/q/x.json") as write_inject, \
                patch("landline.media.video.log_conversation"):
            _download_and_inject(item=item, media=media, fetch_media_fn=MagicMock(return_value=str(local_file)),
                                 sink=sink, filename="video.mp4", file_size=1, caption=None,
                                 uid_token="abcd1234", fetch_size_cap=100 * MIB)
        assert "[video: 3.0 KB]" in write_inject.call_args.kwargs["content"]
        assert "(Video downloaded (3.0 KB)" in sink.send_text.call_args.args[0]


class TestR1N5FreeSpaceFloor:
    def test_r1_n5_copy_refused_when_the_cache_disk_is_nearly_full(self, chat_dir, transport, tmp_path):
        media_id = media_id_for(3)
        write_media_item(chat_dir, media_id, data=b"\xff\xd8\xff\xe0" + b"j" * 4096)
        cache_dir = tmp_path / "cache" / "images"
        ref = MediaRef(ref=media_id, source_field="photo", size_bytes=4100, mime_type="image/jpeg",
                       original_filename="photo.jpg")
        with patch("landline.transport.webchat.media_files.free_bytes_at",
                   return_value=media_files.CACHE_MIN_FREE_BYTES + 100):
            assert transport.fetch_media(ref, "out.jpg", target_dir=cache_dir) is None
        assert os.listdir(str(cache_dir)) == []
        with patch("landline.transport.webchat.media_files.free_bytes_at",
                   return_value=media_files.CACHE_MIN_FREE_BYTES + 10 * MIB):
            assert transport.fetch_media(ref, "out.jpg", target_dir=cache_dir) is not None


class TestR1N7RewrittenSpoolFile:
    def test_r1_n7_a_record_with_a_different_count_starts_over(self):
        from landline.transport.webchat.media_commits import MultiItemCommits
        commits = MultiItemCommits()
        commits.register("albummsg01.json", 3)
        assert commits.record_commit("albummsg01#1") is False
        commits.register("albummsg01.json", 1)       # same name, rewritten with one item
        assert commits.is_committed("albummsg01#1") is False
        assert commits.record_commit("albummsg01#0") is True

    def test_r1_n7_redrain_after_release_keeps_the_record(self):
        from landline.transport.webchat.media_commits import MultiItemCommits
        commits = MultiItemCommits()
        commits.register("albummsg01.json", 3)
        commits.record_commit("albummsg01#0")
        commits.register("albummsg01.json", 3)
        assert commits.is_committed("albummsg01#0") is True
