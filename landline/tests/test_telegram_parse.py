"""Tests for ``landline.transport.telegram.parse``: raw update -> ParseResult."""

from unittest.mock import patch

import pytest

from landline.tests.conftest import FAKE_CHAT_ID, make_telegram_update
from landline.transport.base import InboundKind
from landline.transport.telegram import parse as parse_mod
from landline.transport.telegram.parse import (
    ParseSkip,
    extract_user_id,
    is_pause_text,
    parse_update,
)


def _update(uid=1, **message_fields):
    message = {"message_id": uid * 10, "chat": {"id": 12345}, "from": {"id": 12345}, "date": 1700000000}
    message.update(message_fields)
    return {"update_id": uid, "message": message}


def _item(update):
    result = parse_update(update)
    assert result.skip is None, result
    return result.item


class TestSkips:
    def test_no_message(self):
        result = parse_update({"update_id": 5, "callback_query": {"id": "x"}})
        assert result.skip is ParseSkip.NO_MESSAGE
        assert result.update_id == 5
        assert result.item is None

    def test_empty_message(self):
        assert parse_update({"update_id": 5, "message": {}}).skip is ParseSkip.NO_MESSAGE

    def test_edit(self):
        result = parse_update(make_telegram_update(7, "hi", is_edit=True))
        assert result.skip is ParseSkip.NO_MESSAGE

    def test_missing_update_id_defaults_zero(self):
        assert parse_update({"message": None}).update_id == 0

    def test_missing_chat(self):
        result = parse_update({"update_id": 3, "message": {"text": "hi", "from": {"id": 1}}})
        assert result.skip is ParseSkip.MISSING_CHAT_ID
        assert set(result.message_keys) == {"text", "from"}

    def test_missing_chat_id_field(self):
        result = parse_update({"update_id": 3, "message": {"text": "hi", "chat": {}}})
        assert result.skip is ParseSkip.MISSING_CHAT_ID

    def test_missing_from(self):
        result = parse_update({"update_id": 4, "message": {"text": "hi", "chat": {"id": 9}}})
        assert result.skip is ParseSkip.MISSING_FROM_ID
        assert result.chat_id == "9"

    def test_non_numeric_from_id(self):
        result = parse_update(_update(**{"from": {"id": "abc"}, "text": "hi"}))
        assert result.skip is ParseSkip.MISSING_FROM_ID

    def test_chat_id_checked_before_from_id(self):
        result = parse_update({"update_id": 4, "message": {"text": "hi"}})
        assert result.skip is ParseSkip.MISSING_CHAT_ID


class TestExtractUserId:
    def test_int(self):
        assert extract_user_id({"from": {"id": 42}}) == 42

    @pytest.mark.parametrize("bad_id", ["42", 42.0, 42.9, True, None])
    def test_r1_n8_only_real_ints_accepted(self, bad_id):
        assert extract_user_id({"from": {"id": bad_id}}) is None

    @pytest.mark.parametrize("message", [{}, {"from": {}}, {"from": "x"}, {"from": {"id": "nope"}}])
    def test_missing_or_invalid(self, message):
        assert extract_user_id(message) is None


class TestItemFields:
    def test_text_item_mapping(self):
        update = make_telegram_update(11, "hello there")
        result = parse_update(update)
        item = result.item
        assert item.transport_name == "telegram"
        assert item.item_id == "11"
        assert item.conversation_id == FAKE_CHAT_ID
        assert item.sender_identity == FAKE_CHAT_ID
        assert item.kind is InboundKind.TEXT
        assert item.text == "hello there"
        assert item.ack_ref == "110"
        assert item.received_at_epoch == update["message"]["date"]
        assert item.native is update["message"]
        assert result.user_id == int(FAKE_CHAT_ID)
        assert result.chat_id == FAKE_CHAT_ID

    def test_group_sender_identity_is_from_id(self):
        item = _item(make_telegram_update(1, "hi", chat_id="-1001", from_id=777))
        assert item.conversation_id == "-1001"
        assert item.sender_identity == "777"

    def test_r1_n8_string_from_id_is_a_missing_from_id_skip(self):
        result = parse_update(_update(**{"from": {"id": "42"}, "text": "hi"}))
        assert result.item is None

    def test_missing_date_is_none(self):
        update = _update(text="hi")
        del update["message"]["date"]
        assert _item(update).received_at_epoch is None

    def test_zero_date_is_none(self):
        assert _item(_update(text="hi", date=0)).received_at_epoch is None

    @pytest.mark.parametrize("message_id", [None, "10", "x"])
    def test_non_int_message_id_has_no_ack_ref(self, message_id):
        update = _update(text="hi")
        update["message"]["message_id"] = message_id
        assert _item(update).ack_ref is None

    def test_missing_message_id(self):
        update = _update(text="hi")
        del update["message"]["message_id"]
        assert _item(update).ack_ref is None

    def test_media_group_id(self):
        item = _item(_update(photo=[{"file_id": "a"}], media_group_id="grp-1"))
        assert item.media_group_id == "grp-1"


class TestTextRouting:
    def test_text_kept_verbatim(self):
        assert _item(_update(text="  spaced  ")).text == "  spaced  "

    @pytest.mark.parametrize("text", ["/pause", "/PAUSE", "  /pause  ", "/pause now", "/Pause please"])
    def test_pause_variants(self, text):
        item = _item(_update(text=text))
        assert item.kind is InboundKind.PAUSE
        assert item.text == text

    @pytest.mark.parametrize("text", ["/paused", "/pausenow", "pause", "/pause\tnow"])
    def test_not_pause(self, text):
        assert _item(_update(text=text)).kind is not InboundKind.PAUSE

    @pytest.mark.parametrize("text", ["/new", "/status", " /new foo", "/pausenow"])
    def test_commands(self, text):
        item = _item(_update(text=text))
        assert item.kind is InboundKind.COMMAND
        assert item.text == text

    def test_long_text_is_still_text(self):
        """The length gate belongs to the core."""
        assert _item(_update(text="x" * 50000)).kind is InboundKind.TEXT

    @pytest.mark.parametrize("fields,has_media", [
        ({}, False),
        ({"text": ""}, False),
        ({"sticker": {"file_id": "s"}}, True),
        ({"animation": {"file_id": "a"}}, True),
        ({"location": {"latitude": 1}}, False),
    ])
    def test_unsupported(self, fields, has_media):
        item = _item(_update(**fields))
        assert item.kind is InboundKind.UNSUPPORTED
        assert item.has_unsupported_media is has_media
        assert item.media == ()


class TestIsPauseText:
    @pytest.mark.parametrize("text,expected", [
        ("/pause", True),
        ("/pause now", True),
        ("/pauses", False),
        ("", False),
        ("/PAUSE", False),  # caller lowercases
    ])
    def test_cases(self, text, expected):
        assert is_pause_text(text) is expected


class TestPhoto:
    def test_largest_size_is_last(self):
        item = _item(_update(photo=[
            {"file_id": "small", "file_size": 10},
            {"file_id": "big", "file_size": 999},
        ], caption="look"))
        assert item.kind is InboundKind.PHOTO
        assert len(item.media) == 1
        media = item.media[0]
        assert media.ref == "big"
        assert media.source_field == "photo"
        assert media.size_bytes == 999
        assert item.text == "look"

    def test_photo_wins_over_voice_and_video(self):
        item = _item(_update(photo=[{"file_id": "p"}], voice={"file_id": "v"}, video={"file_id": "x"}))
        assert item.kind is InboundKind.PHOTO

    def test_empty_photo_list_has_no_media(self):
        item = _item(_update(photo=[]))
        assert item.kind is InboundKind.PHOTO
        assert item.media == ()


class TestVoice:
    @pytest.mark.parametrize("key", ["voice", "audio", "video_note"])
    def test_voice_kinds(self, key):
        item = _item(_update(**{key: {"file_id": "f", "duration": 4, "mime_type": "audio/ogg", "file_size": 55}}))
        assert item.kind is InboundKind.VOICE
        media = item.media[0]
        assert media.source_field == key
        assert media.duration_seconds == 4
        assert media.mime_type == "audio/ogg"
        assert media.size_bytes == 55

    def test_first_voice_key_wins(self):
        item = _item(_update(audio={"file_id": "a"}, voice={"file_id": "v"}))
        assert item.media[0].source_field == "voice"

    def test_caption_is_text(self):
        assert _item(_update(voice={"file_id": "v"}, caption="c")).text == "c"

    def test_not_accepted_type_falls_through(self):
        with patch.object(parse_mod, "VOICE_ACCEPT_TYPES", frozenset({"voice"})):
            item = _item(_update(audio={"file_id": "a"}))
        assert item.kind is InboundKind.UNSUPPORTED
        assert item.has_unsupported_media is True

    def test_video_note_not_routed_to_video(self):
        assert _item(_update(video_note={"file_id": "n"})).kind is InboundKind.VOICE

    def test_long_duration_still_voice(self):
        """The duration cap belongs to the voice handler."""
        assert _item(_update(voice={"file_id": "v", "duration": 99999})).kind is InboundKind.VOICE


class TestVideoAndDocument:
    def test_bare_video(self):
        item = _item(_update(video={"file_id": "vid", "file_size": 1024, "mime_type": "video/mp4", "duration": 5}))
        assert item.kind is InboundKind.VIDEO
        assert item.media[0].source_field == "video"
        assert item.media[0].ref == "vid"

    def test_video_mime_document_routes_to_video(self):
        item = _item(_update(document={"file_id": "d", "file_name": "clip.mp4", "mime_type": "Video/MP4"}))
        assert item.kind is InboundKind.VIDEO
        media = item.media[0]
        assert media.source_field == "document"
        assert media.original_filename == "clip.mp4"

    def test_over_cap_video_still_video(self):
        item = _item(_update(video={"file_id": "v", "file_size": 10 ** 12}))
        assert item.kind is InboundKind.VIDEO

    def test_non_dict_video_is_not_video(self):
        assert _item(_update(video="x")).kind is InboundKind.UNSUPPORTED

    def test_document(self):
        item = _item(_update(document={
            "file_id": "doc", "file_name": "notes.pdf", "file_size": 2048, "mime_type": "application/pdf",
        }, caption="read"))
        assert item.kind is InboundKind.DOCUMENT
        media = item.media[0]
        assert (media.ref, media.source_field, media.original_filename, media.size_bytes, media.mime_type) == (
            "doc", "document", "notes.pdf", 2048, "application/pdf",
        )
        assert item.text == "read"

    def test_disallowed_document_still_document(self):
        """Allowlist and size gates belong to the core classifier."""
        item = _item(_update(document={"file_id": "d", "file_name": "evil.exe", "file_size": 10 ** 12}))
        assert item.kind is InboundKind.DOCUMENT

    def test_values_passed_through_uncoerced(self):
        item = _item(_update(document={"file_id": "d", "file_name": "a.pdf", "file_size": "lots"}))
        assert item.media[0].size_bytes == "lots"

    def test_non_dict_document_has_no_media(self):
        item = _item(_update(document=None))
        assert item.kind is InboundKind.DOCUMENT
        assert item.media == ()

    def test_missing_file_id_defaults_empty(self):
        assert _item(_update(document={"file_name": "a.pdf"})).media[0].ref == ""
