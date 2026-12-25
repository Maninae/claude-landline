"""Web chat ``media`` spool files: mapping to InboundItems, validation rejects, multi-item commit/release."""

import copy
import json
import os
from pathlib import Path

import pytest

from landline.tests.webchat_helpers import (
    make_chat_dir,
    media_id_for,
    spool_filename,
    write_media_item,
    write_media_spool_file,
    write_spool_file,
)
from landline.transport.base import InboundKind, TransportContext, TransportHooks
from landline.transport.webchat import spool
from landline.transport.webchat.transport import WebChatTransport

MIB = 1024 * 1024


def photo_attachment(index: int, size: int = 1000):
    return {"media_id": media_id_for(index), "kind": "photo", "mime": "image/jpeg", "ext": ".jpg",
            "size": size, "duration_s": None}


VOICE = {"media_id": media_id_for(50), "kind": "voice", "mime": "audio/mp4", "ext": ".m4a",
         "size": 4000, "duration_s": 12.7}
VIDEO_MOV = {"media_id": media_id_for(60), "kind": "video", "mime": "video/quicktime", "ext": ".mov",
             "size": 40 * MIB, "duration_s": 9.2}
DOCUMENT = {"media_id": media_id_for(70), "kind": "document", "mime": "text/plain", "ext": ".csv",
            "size": 300, "duration_s": None}


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


@pytest.fixture
def transport(chat_dir):
    web = WebChatTransport(TransportContext(state={}, persist_state=lambda s: True), chat_dir=chat_dir,
                           poll_ms=50)
    web._become_active()
    web._hooks = TransportHooks(wake=lambda: None, request_pause=lambda name: None)
    yield web
    web._stop_event.set()


def remaining_spool(chat_dir: Path):
    return sorted(spool.list_spool_names(chat_dir / "inbound"))


def rejection_reasons(chat_dir: Path):
    rejected_dir = chat_dir / "inbound" / "rejected"
    return sorted(json.loads(path.read_text())["reason"] for path in rejected_dir.iterdir())


class TestMapping:
    def test_photo_album_becomes_one_item_per_photo(self, chat_dir, transport):
        attachments = [photo_attachment(i) for i in range(3)]
        write_media_spool_file(chat_dir, "album00001", attachments, caption="Look at these")
        items = transport.drain()
        stem = spool_filename("album00001")[:-5]
        assert [item.item_id for item in items] == [stem + "#0", stem + "#1", stem + "#2"]
        assert {item.kind for item in items} == {InboundKind.PHOTO}
        assert {item.media_group_id for item in items} == {"album00001"}
        assert {item.ack_ref for item in items} == {"album00001"}
        assert [item.text for item in items] == ["Look at these", None, None]
        refs = [item.media[0] for item in items]
        assert [ref.ref for ref in refs] == [media_id_for(i) for i in range(3)]
        assert {ref.source_field for ref in refs} == {"photo"}
        assert refs[0].mime_type == "image/jpeg" and refs[0].size_bytes == 1000

    def test_empty_caption_is_none(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "album00002", [photo_attachment(0)], caption="")
        assert transport.drain()[0].text is None

    def test_voice_maps_to_audio_source_with_floored_duration(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "voice00001", [VOICE])
        (item,) = transport.drain()
        ref = item.media[0]
        assert item.kind is InboundKind.VOICE and item.media_group_id is None
        assert (ref.source_field, ref.duration_seconds, ref.original_filename) == ("audio", 12, "voice.m4a")

    def test_sub_second_voice_counts_as_one_second(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "voice00002", [dict(VOICE, duration_s=0.4)])
        assert transport.drain()[0].media[0].duration_seconds == 1

    def test_video_mov(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "video00001", [VIDEO_MOV], caption="clip")
        (item,) = transport.drain()
        ref = item.media[0]
        assert item.kind is InboundKind.VIDEO and item.text == "clip"
        assert (ref.source_field, ref.original_filename, ref.duration_seconds) == ("video", "video.mov", 9)

    def test_document_name_comes_from_the_sidecar(self, chat_dir, transport):
        write_media_item(chat_dir, DOCUMENT["media_id"], kind="document", mime="text/plain", ext=".csv",
                         data=b"a,b\n", name="Budget (final).csv")
        write_media_spool_file(chat_dir, "docmsg0001", [DOCUMENT])
        (item,) = transport.drain()
        assert item.kind is InboundKind.DOCUMENT
        assert item.media[0].original_filename == "Budget (final).csv"
        assert item.media[0].source_field == "document"

    @pytest.mark.parametrize("sidecar_name, sidecar_ext", [
        (None, ".csv"),                 # no name
        ("../../etc/passwd.csv", ".csv"),  # separators are outside the store's charset
        (".hidden.csv", ".csv"),        # leading dot
        ("report.pdf", ".csv"),         # name ext differs from the stored ext
        ("report.csv", ".txt"),         # sidecar ext differs from the spool ext
        ("x" * 121 + ".csv", ".csv"),   # too long
    ])
    def test_document_name_falls_back(self, chat_dir, transport, sidecar_name, sidecar_ext):
        write_media_item(chat_dir, DOCUMENT["media_id"], kind="document", mime="text/plain", ext=sidecar_ext,
                         data=b"a,b\n", name=sidecar_name)
        write_media_spool_file(chat_dir, "docmsg0002", [DOCUMENT])
        assert transport.drain()[0].media[0].original_filename == "document.csv"

    def test_document_without_sidecar_falls_back(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "docmsg0003", [DOCUMENT])
        assert transport.drain()[0].media[0].original_filename == "document.csv"


def bad(**changes):
    attachment = dict(photo_attachment(0))
    attachment.update(changes)
    return [attachment]


REJECT_CASES = [
    ("not_list", {"x": 1}, "bad_attachments"),
    ("empty", [], "bad_attachments"),
    ("eleven_photos", [photo_attachment(i) for i in range(11)], "too_many_attachments"),
    ("two_voices", [VOICE, dict(VOICE, media_id=media_id_for(51))], "too_many_attachments"),
    ("mixed", [photo_attachment(0), VIDEO_MOV], "mixed_attachment_kinds"),
    ("dup_id", [photo_attachment(0), photo_attachment(0)], "duplicate_media_id"),
    ("entry_not_object", ["abc"], "bad_attachment"),
    ("upper_id", bad(media_id="ABC" + "0" * 21), "bad_media_id"),
    ("short_id", bad(media_id="0" * 23), "bad_media_id"),
    ("path_id", bad(media_id="../" + "0" * 21), "bad_media_id"),
    ("bad_kind", bad(kind="sticker"), "bad_attachment_kind"),
    ("png_photo", bad(mime="image/png", ext=".png"), "bad_attachment_type"),
    ("mismatched_pair", [dict(VIDEO_MOV, ext=".mp4")], "bad_attachment_type"),
    ("zip_document", [dict(DOCUMENT, mime="application/zip", ext=".zip")], "bad_attachment_type"),
    ("photo_over_cap", bad(size=20 * MIB + 1), "attachment_oversize"),
    ("voice_over_cap", [dict(VOICE, size=10 * MIB + 1)], "attachment_oversize"),
    ("video_over_cap", [dict(VIDEO_MOV, size=100 * MIB + 1)], "attachment_oversize"),
    ("negative_size", bad(size=-1), "bad_attachment_size"),
    ("bool_size", bad(size=True), "bad_attachment_size"),
    ("float_size", bad(size=1.5), "bad_attachment_size"),
    ("voice_too_long", [dict(VOICE, duration_s=181.0)], "bad_voice_duration"),
    ("voice_no_duration", [dict(VOICE, duration_s=None)], "bad_voice_duration"),
    ("voice_zero", [dict(VOICE, duration_s=0)], "bad_voice_duration"),
    ("string_duration", [dict(VIDEO_MOV, duration_s="9")], "bad_duration"),
    ("negative_duration", [dict(VIDEO_MOV, duration_s=-1)], "bad_duration"),
]


class TestValidationRejects:
    @pytest.mark.parametrize("label, attachments, reason", REJECT_CASES, ids=[c[0] for c in REJECT_CASES])
    def test_rejected_like_phase2(self, chat_dir, transport, label, attachments, reason):
        write_media_spool_file(chat_dir, "badmedia01", attachments)
        assert transport.drain() == []
        assert remaining_spool(chat_dir) == []
        assert rejection_reasons(chat_dir) == [reason]

    def test_missing_attachments_key(self, chat_dir, transport):
        write_spool_file(chat_dir, "badmedia02", kind="media", text="")
        assert transport.drain() == []
        assert rejection_reasons(chat_dir) == ["bad_attachments"]

    def test_caption_must_be_a_string(self, chat_dir, transport):
        write_spool_file(chat_dir, "badmedia03", kind="media", text=None,
                         payload_overrides={"attachments": [photo_attachment(0)]})
        assert transport.drain() == []
        assert rejection_reasons(chat_dir) == ["bad_text"]

    def test_just_under_181_seconds_and_ten_photos_are_accepted(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "okmedia001", [dict(VOICE, duration_s=180.9)], epoch_ms=1797800000001)
        write_media_spool_file(chat_dir, "okmedia002", [photo_attachment(i) for i in range(10)],
                               epoch_ms=1797800000002)
        assert len(transport.drain()) == 11

    def test_a_bad_file_does_not_block_a_good_one(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "badmedia04", [], epoch_ms=1797800000001)
        write_media_spool_file(chat_dir, "goodmedia1", [VOICE], epoch_ms=1797800000002)
        assert [item.ack_ref for item in transport.drain()] == ["goodmedia1"]


class TestMultiItemCommit:
    def test_file_unlinked_only_after_the_last_item(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "album00010", [photo_attachment(i) for i in range(3)])
        items = transport.drain()
        transport.commit_item(items[0])
        transport.commit_item(items[2])
        assert remaining_spool(chat_dir) == [spool_filename("album00010")]
        assert transport.drain() == []            # still in flight
        transport.commit_item(items[1])
        assert remaining_spool(chat_dir) == []
        assert not transport.has_pending()

    def test_release_redelivers_only_uncommitted_items(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "album00011", [photo_attachment(i) for i in range(3)])
        items = transport.drain()
        transport.commit_item(items[0])
        transport.release_items([items[1]])
        assert transport.has_pending()
        again = transport.drain()
        assert [item.item_id for item in again] == [items[1].item_id, items[2].item_id]
        for item in again:
            transport.commit_item(item)
        assert remaining_spool(chat_dir) == []

    def test_failed_unlink_is_retried_on_the_next_commit(self, chat_dir, transport, monkeypatch):
        write_media_spool_file(chat_dir, "album00012", [photo_attachment(i) for i in range(2)])
        items = transport.drain()
        transport.commit_item(items[0])
        from landline.transport.webchat import spool_disposal
        real_unlink = spool_disposal.unlink_spool_file

        def failing_unlink(inbound_dir, filename):
            raise PermissionError("busy")

        monkeypatch.setattr(spool_disposal, "unlink_spool_file", failing_unlink)
        with pytest.raises(PermissionError):
            transport.commit_item(items[1])
        assert remaining_spool(chat_dir) == [spool_filename("album00012")]
        monkeypatch.setattr(spool_disposal, "unlink_spool_file", real_unlink)
        transport.commit_item(items[1])            # the core's commit retry
        assert remaining_spool(chat_dir) == []

    def test_restart_redelivers_only_the_uncommitted_items(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "album00013", [photo_attachment(i) for i in range(3)])
        items = transport.drain()
        transport.commit_item(items[0])
        restarted = WebChatTransport(TransportContext(state={}, persist_state=lambda s: True),
                                     chat_dir=chat_dir, poll_ms=50)
        restarted._become_active()
        try:
            assert [item.item_id for item in restarted.drain()] == [item.item_id for item in items[1:]]
        finally:
            restarted._stop_event.set()

    def test_single_item_media_file_commits_at_once(self, chat_dir, transport):
        write_media_spool_file(chat_dir, "voice00010", [VOICE])
        (item,) = transport.drain()
        transport.commit_item(item)
        assert remaining_spool(chat_dir) == []

    def test_text_files_are_unchanged(self, chat_dir, transport):
        write_spool_file(chat_dir, "plaintext1", text="hi")
        (item,) = transport.drain()
        assert item.item_id == spool_filename("plaintext1")[:-5]
        transport.commit_item(item)
        assert remaining_spool(chat_dir) == []


def test_media_spool_never_logs_captions(chat_dir, transport, tmp_path):
    secret_caption = "caption-secret-7731"
    write_media_spool_file(chat_dir, "album00020", [photo_attachment(0)], caption=secret_caption)
    write_media_spool_file(chat_dir, "badmedia20", [], caption=secret_caption, epoch_ms=1797800000009)
    transport.drain()
    assert secret_caption not in (tmp_path / "daemon.log").read_text()
