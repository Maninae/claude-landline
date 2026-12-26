"""Mirrored photos: the bounded JPEG header walk and the copy into the web media store.

The sidecar Landline writes must have exactly the shape of the synthetic
cross-repo fixture ``fixtures/mirror_sidecar_v1.json`` (the engine carries the
same file and checks that its ``read_sidecar`` accepts it).
"""

import json
import os
import struct
from pathlib import Path
from unittest.mock import patch

import pytest

from landline.tests.webchat_helpers import make_chat_dir
from landline.transport.webchat import jpeg_dimensions, mirror_media

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "mirror_sidecar_v1.json"


def segment(marker: int, payload: bytes) -> bytes:
    return b"\xff" + bytes([marker]) + struct.pack(">H", len(payload) + 2) + payload


def synthetic_jpeg(width: int = 640, height: int = 480, sof: int = 0xC0, padding: int = 200) -> bytes:
    """SOI, APP0, SOF, SOS, fake scan bytes, EOI: enough structure for the header walk."""
    app0 = segment(0xE0, b"JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00")
    sof_segment = segment(sof, b"\x08" + struct.pack(">HH", height, width) + b"\x03\x01\x22\x00\x02\x11\x01\x03\x11\x01")
    sos = segment(0xDA, b"\x03\x01\x00\x02\x11\x03\x11\x00\x3f\x00")
    return b"\xff\xd8" + app0 + sof_segment + sos + b"\x12\x34" * padding + b"\xff\xd9"


class TestJpegDimensions:
    def test_baseline_and_progressive_sof(self):
        assert jpeg_dimensions.jpeg_dimensions(synthetic_jpeg(640, 480)) == (640, 480)
        assert jpeg_dimensions.jpeg_dimensions(synthetic_jpeg(3, 4000, sof=0xC2)) == (3, 4000)

    @pytest.mark.parametrize("data", [
        b"", b"\xff\xd8", b"\xff\xd8\xffJUNK", b"<html>" + b"\x00" * 10,
        b"\xff\xd8" + segment(0xE0, b"x") + b"\xff\xd9",                 # EOI with no SOF
        synthetic_jpeg(0, 480), synthetic_jpeg(640, 0),                   # zero size
        synthetic_jpeg()[:20],                                            # truncated SOF
    ])
    def test_malformed_headers_give_none(self, data):
        assert jpeg_dimensions.jpeg_dimensions(data) is None

    def test_dht_is_not_mistaken_for_a_sof(self):
        dht = segment(0xC4, b"\x00" + b"\x01" * 20)
        data = b"\xff\xd8" + dht + synthetic_jpeg(10, 20)[2:]
        assert jpeg_dimensions.jpeg_dimensions(data) == (10, 20)

    def test_the_walk_is_bounded_in_markers(self):
        # 2000 standalone RST markers before any SOF: more than MAX_SEGMENTS, refused fast.
        data = b"\xff\xd8" + b"\xff\xd0" * 2000 + synthetic_jpeg()[2:]
        assert jpeg_dimensions.jpeg_dimensions(data) is None

    def test_fill_bytes_are_skipped_in_one_step(self):
        data = b"\xff\xd8" + b"\xff" * (1024 * 1024) + synthetic_jpeg()[2:]
        assert jpeg_dimensions.jpeg_dimensions(data) == (640, 480)


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


def write_source(tmp_path: Path, data: bytes, name: str = "cached.jpg") -> Path:
    source = tmp_path / name
    source.write_bytes(data)
    os.chmod(str(source), 0o600)
    return source


class TestCopyIntoStore:
    def test_copy_writes_content_and_an_engine_shaped_sidecar(self, tmp_path, chat_dir):
        data = synthetic_jpeg(800, 600)
        record = mirror_media.copy_photo_into_store(chat_dir, str(write_source(tmp_path, data)))
        media_dir = chat_dir / "media"
        content = media_dir / (record["media_id"] + ".jpg")
        sidecar_path = media_dir / (record["media_id"] + ".meta.json")
        assert content.read_bytes() == data
        assert oct(content.stat().st_mode & 0o777) == "0o600" and oct(sidecar_path.stat().st_mode & 0o777) == "0o600"
        assert oct(media_dir.stat().st_mode & 0o777) == "0o700"
        assert oct((media_dir / ".tmp").stat().st_mode & 0o777) == "0o700"
        assert os.listdir(str(media_dir / ".tmp")) == []
        sidecar = json.loads(sidecar_path.read_text())
        assert sidecar == record
        assert (sidecar["width"], sidecar["height"], sidecar["size"]) == (800, 600, len(data))
        assert sidecar["origin"] == "mirror" and sidecar["state"] == "sent"
        assert len(sidecar["media_id"]) == 24 and set(sidecar["media_id"]) <= set("0123456789abcdef")
        assert sidecar["created"] == round(sidecar["created"], 3)

    def test_sidecar_matches_the_cross_repo_fixture_in_keys_and_types(self, tmp_path, chat_dir):
        fixture = json.loads(FIXTURE_PATH.read_text())
        record = mirror_media.copy_photo_into_store(chat_dir, str(write_source(tmp_path, synthetic_jpeg())))
        written = json.loads((chat_dir / "media" / (record["media_id"] + ".meta.json")).read_text())
        assert set(written) == set(fixture)
        for key in fixture:
            assert type(written[key]) is type(fixture[key]), key
        for fixed_key in ("v", "kind", "mime", "ext", "origin", "state", "client_msg_id",
                          "duration_s", "name"):
            assert written[fixed_key] == fixture[fixed_key], fixed_key

    @pytest.mark.parametrize("data, reason", [
        (b"", "bad_size"),
        (b"\x89PNG\r\n\x1a\n" + b"\x00" * 100, "not_jpeg"),
        (b"\xff\xd8\xff<html>" + b"\x00" * 100, "no_dimensions"),
        (synthetic_jpeg(16385, 10), "too_many_pixels"),
        (synthetic_jpeg(9000, 9000), "too_many_pixels"),
    ])
    def test_refused_sources_leave_nothing_behind(self, tmp_path, chat_dir, data, reason):
        source = write_source(tmp_path, data)
        with pytest.raises(mirror_media.MirrorCopyRefused) as refusal:
            mirror_media.copy_photo_into_store(chat_dir, str(source))
        assert refusal.value.args[0] == reason
        media_dir = chat_dir / "media"
        assert not media_dir.exists() or [n for n in os.listdir(str(media_dir)) if n != ".tmp"] == []

    def test_oversize_source_is_refused(self, tmp_path, chat_dir):
        source = write_source(tmp_path, synthetic_jpeg())
        with patch.object(mirror_media, "PHOTO_MAX_BYTES", 100):
            with pytest.raises(mirror_media.MirrorCopyRefused, match="bad_size"):
                mirror_media.copy_photo_into_store(chat_dir, str(source))

    def test_a_symlinked_source_is_refused(self, tmp_path, chat_dir):
        real = write_source(tmp_path, synthetic_jpeg())
        link = tmp_path / "link.jpg"
        link.symlink_to(real)
        with pytest.raises(mirror_media.MirrorCopyRefused, match="source_unreadable"):
            mirror_media.copy_photo_into_store(chat_dir, str(link))

    def test_low_disk_is_refused(self, tmp_path, chat_dir):
        source = write_source(tmp_path, synthetic_jpeg())
        with patch.object(mirror_media, "free_bytes_at", return_value=mirror_media.MIN_FREE_BYTES):
            with pytest.raises(mirror_media.MirrorCopyRefused, match="low_disk"):
                mirror_media.copy_photo_into_store(chat_dir, str(source))

    def test_a_loose_or_symlinked_media_dir_is_refused(self, tmp_path, chat_dir):
        source = write_source(tmp_path, synthetic_jpeg())
        media_dir = chat_dir / "media"
        media_dir.mkdir(mode=0o700)
        os.chmod(str(media_dir), 0o755)
        with pytest.raises(mirror_media.MirrorCopyRefused, match="dir_not_private"):
            mirror_media.copy_photo_into_store(chat_dir, str(source))
        media_dir.rmdir()
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir(mode=0o700)
        media_dir.symlink_to(elsewhere)
        with pytest.raises(mirror_media.MirrorCopyRefused, match="dir_not_dir"):
            mirror_media.copy_photo_into_store(chat_dir, str(source))
        assert os.listdir(str(elsewhere)) == []

    def test_a_chat_dir_that_is_not_private_is_never_written(self, tmp_path, chat_dir):
        source = write_source(tmp_path, synthetic_jpeg())
        os.chmod(str(chat_dir), 0o750)
        try:
            with pytest.raises(mirror_media.MirrorCopyRefused, match="dir_not_private"):
                mirror_media.copy_photo_into_store(chat_dir, str(source))
        finally:
            os.chmod(str(chat_dir), 0o700)
        assert not (chat_dir / "media").exists()

    def test_a_failed_sidecar_write_removes_the_content(self, tmp_path, chat_dir):
        source = write_source(tmp_path, synthetic_jpeg())
        real_write = mirror_media.write_atomically
        calls = []

        def fail_second(temp_dir, final_path, write_body):
            calls.append(final_path)
            if len(calls) == 2:
                raise OSError("disk full")
            real_write(temp_dir, final_path, write_body)

        with patch.object(mirror_media, "write_atomically", side_effect=fail_second):
            assert mirror_media.try_copy_photo(chat_dir, str(source)) is None
        assert [n for n in os.listdir(str(chat_dir / "media")) if n != ".tmp"] == []
        assert os.listdir(str(chat_dir / "media" / ".tmp")) == []

    def test_try_copy_never_raises_and_logs_no_path(self, tmp_path, chat_dir):
        with patch("landline.transport.webchat.mirror_media.log") as fake_log:
            assert mirror_media.try_copy_photo(chat_dir, str(tmp_path / "missing-secret-name.jpg")) is None
            assert mirror_media.try_copy_photo(chat_dir, None) is None
        logged = " ".join(str(call) for call in fake_log.call_args_list)
        assert "missing-secret-name" not in logged and str(tmp_path) not in logged
