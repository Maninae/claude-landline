"""Tests for ``landline.runtime.batch_classifier.classify_items``.

The classifier is transport-neutral: items here come from ``FakeTransport``.
Telegram-shaped parsing (kinds, skips, from.id auth) is covered in
``test_telegram_parse.py`` / ``test_telegram_adapter.py``.
"""

from unittest.mock import MagicMock, patch

import pytest

from landline.config import DOCUMENT_MAX_SIZE_BYTES, MAX_MESSAGE_LENGTH
from landline.runtime.batch_classifier import (
    UNSUPPORTED_NOTICE,
    UNSUPPORTED_WITH_MEDIA_NOTICE,
    classify_items,
    is_acceptable_document,
)
from landline.tests.fake_transport import FakeTransport, make_item
from landline.transport.base import AckState, InboundKind, MediaRef


def _make_daemon(running=True, with_tracker=True):
    """Daemon stub exposing only the host API the classifier touches."""
    transport = FakeTransport()
    daemon = MagicMock()
    daemon.running = running
    daemon._sink_for_item = lambda item: transport.sink_for(item.conversation_id)
    daemon._commit_item = lambda item: transport.commit_item(item)
    if with_tracker:
        daemon._batch_acked_items = []
    else:
        del daemon._batch_acked_items
    return daemon, transport


def _doc(file_name="report.pdf", size=1024, mime=None):
    return MediaRef(
        ref="doc-1", source_field="document", size_bytes=size,
        mime_type=mime, original_filename=file_name,
    )


def _media(field="photo"):
    return (MediaRef(ref="f-1", source_field=field),)


class TestBuckets:
    @pytest.mark.parametrize("kind, bucket, media", [
        (InboundKind.TEXT, "texts", ()),
        (InboundKind.COMMAND, "commands", ()),
        (InboundKind.PAUSE, "pauses", ()),
        (InboundKind.PHOTO, "photos", _media("photo")),
        (InboundKind.VOICE, "voices", _media("voice")),
        (InboundKind.VIDEO, "videos", _media("video")),
        (InboundKind.DOCUMENT, "documents", (_doc(),)),
        (InboundKind.UNLOCK_ATTEMPT, "unlock_attempts", ()),
    ])
    def test_each_kind_lands_in_its_bucket(self, kind, bucket, media):
        daemon, transport = _make_daemon()
        item = make_item(1, kind=kind, text="x", media=media)
        buckets = classify_items(daemon, [item])
        for name in ("texts", "commands", "pauses", "photos", "voices", "videos",
                     "documents", "unlock_attempts"):
            assert getattr(buckets, name) == ([item] if name == bucket else [])
        assert transport.committed_ids() == []

    def test_arrival_order_preserved_within_bucket(self):
        daemon, _ = _make_daemon()
        items = [make_item(i, text="t%d" % i) for i in range(3)]
        assert classify_items(daemon, items).texts == items

    def test_stops_once_not_running(self):
        daemon, transport = _make_daemon(running=False)
        buckets = classify_items(daemon, [make_item(1, text="hi")])
        assert buckets.texts == []
        assert transport.events == []


class TestDocumentGate:
    @pytest.mark.parametrize("media", [
        _doc("report.pdf"),
        _doc("notes.TXT"),
        _doc("data.csv", mime=None),
        _doc("report.pdf", mime="application/pdf"),
        _doc("report.pdf", size=None),
    ])
    def test_accepted(self, media):
        assert is_acceptable_document(media) is True

    @pytest.mark.parametrize("media", [
        None,
        _doc(None),
        _doc(""),
        _doc("malware.exe"),
        _doc("../../../../etc/passwd"),
        _doc("big.pdf", size=DOCUMENT_MAX_SIZE_BYTES + 1),
        _doc("big.pdf", size="not-a-number"),
        _doc("report.pdf", mime="application/x-msdownload"),
    ])
    def test_rejected(self, media):
        assert is_acceptable_document(media) is False

    def test_rejected_document_gets_media_notice_then_commit(self):
        daemon, transport = _make_daemon()
        item = make_item(7, kind=InboundKind.DOCUMENT, media=(_doc("malware.exe"),))
        buckets = classify_items(daemon, [item])
        assert buckets.documents == []
        assert transport.events == [
            ("send_text", item.conversation_id, UNSUPPORTED_WITH_MEDIA_NOTICE),
            ("commit", "7", "7"),
        ]

    def test_document_without_media_is_rejected(self):
        daemon, transport = _make_daemon()
        item = make_item(8, kind=InboundKind.DOCUMENT)
        with patch("landline.runtime.batch_classifier.log") as mock_log:
            classify_items(daemon, [item])
        mock_log.assert_any_call("Rejecting document from chat owner-conv: size=None mime=None")
        assert transport.committed_ids() == ["8"]

    def test_reject_log_does_not_leak_filename(self):
        """The filename is sender-controlled: only conversation, size and mime are logged."""
        daemon, _ = _make_daemon()
        sensitive = "private_medical_records_XSensitiveMarker.exe"
        item = make_item(9, kind=InboundKind.DOCUMENT, media=(_doc(sensitive, mime="x/y"),))
        with patch("landline.runtime.batch_classifier.log") as mock_log:
            classify_items(daemon, [item])
        logged = [str(arg) for c in mock_log.call_args_list for arg in c.args]
        assert logged == ["Rejecting document from chat owner-conv: size=1024 mime='x/y'"]
        assert not any("XSensitiveMarker" in line for line in logged)


class TestInlineNotices:
    @pytest.mark.parametrize("has_media, notice", [
        (True, UNSUPPORTED_WITH_MEDIA_NOTICE),
        (False, UNSUPPORTED_NOTICE),
    ])
    def test_unsupported_notice_wording_then_commit(self, has_media, notice):
        daemon, transport = _make_daemon()
        item = make_item(3, kind=InboundKind.UNSUPPORTED, has_unsupported_media=has_media)
        classify_items(daemon, [item])
        assert transport.events == [
            ("send_text", item.conversation_id, notice),
            ("commit", "3", "3"),
        ]

    def test_unsupported_notice_failure_raises_and_leaves_item_uncommitted(self):
        # r3 S9: raised into item isolation (retry, then dead-letter), never stranded.
        daemon, transport = _make_daemon()
        transport.sink_for("owner-conv").fail_send_text = True
        with patch("landline.runtime.batch_classifier.log") as mock_log:
            with pytest.raises(RuntimeError):
                classify_items(daemon, [make_item(4, kind=InboundKind.UNSUPPORTED)])
        assert transport.committed_ids() == []
        assert "Failed to send the unsupported notice for item 4: RuntimeError" in mock_log.call_args[0][0]

    def test_too_long_text_notice_then_commit(self):
        daemon, transport = _make_daemon()
        long_text = "x" * (MAX_MESSAGE_LENGTH + 1)
        buckets = classify_items(daemon, [make_item(5, text=long_text)])
        assert buckets.texts == []
        assert transport.events == [
            ("send_text", "owner-conv",
             f"(Message too long — {len(long_text):,} chars, max {MAX_MESSAGE_LENGTH:,}. "
             f"Please split into smaller messages.)"),
            ("commit", "5", "5"),
        ]

    def test_text_at_the_cap_is_accepted(self):
        daemon, _ = _make_daemon()
        assert len(classify_items(daemon, [make_item(6, text="x" * MAX_MESSAGE_LENGTH)]).texts) == 1


class TestReceivedAcks:
    @pytest.mark.parametrize("kind, media", [
        (InboundKind.TEXT, ()),
        (InboundKind.PHOTO, _media("photo")),
        (InboundKind.VOICE, _media("voice")),
        (InboundKind.VIDEO, _media("video")),
        (InboundKind.DOCUMENT, (_doc(),)),
    ])
    def test_accepted_content_is_acked_and_recorded(self, kind, media):
        daemon, transport = _make_daemon()
        item = make_item(10, kind=kind, text="hi", media=media)
        classify_items(daemon, [item])
        assert transport.acks() == [(["ack-10"], AckState.RECEIVED)]
        assert daemon._batch_acked_items == [item]

    @pytest.mark.parametrize("item", [
        make_item(11, kind=InboundKind.PAUSE, text="/pause"),
        make_item(12, kind=InboundKind.COMMAND, text="/status"),
        make_item(13, kind=InboundKind.UNLOCK_ATTEMPT, text="secret"),
        make_item(14, kind=InboundKind.UNSUPPORTED),
        make_item(15, kind=InboundKind.DOCUMENT, media=(_doc("x.exe"),)),
        make_item(16, text="x" * (MAX_MESSAGE_LENGTH + 1)),
        make_item(17, text="no receipt", ack_ref=None),
    ])
    def test_control_and_rejected_items_get_no_receipt(self, item):
        daemon, transport = _make_daemon()
        classify_items(daemon, [item])
        assert transport.acks() == []
        assert daemon._batch_acked_items == []

    def test_tracker_records_in_order(self):
        daemon, _ = _make_daemon()
        items = [make_item(i, text="m") for i in (1, 2, 3)]
        classify_items(daemon, items)
        assert daemon._batch_acked_items == items

    def test_missing_tracker_still_acks(self):
        daemon, transport = _make_daemon(with_tracker=False)
        classify_items(daemon, [make_item(1, text="hi")])
        assert transport.acks() == [(["ack-1"], AckState.RECEIVED)]


class TestUnlockAttemptPrivacy:
    def test_unlock_attempt_is_never_logged(self):
        daemon, _ = _make_daemon()
        with patch("landline.runtime.batch_classifier.log") as mock_log:
            classify_items(daemon, [make_item(1, kind=InboundKind.UNLOCK_ATTEMPT, text="hunter2")])
        mock_log.assert_not_called()


class TestReactionNetworkIsolation:
    """Pin: the general suite never fires a real ``setMessageReaction``."""

    def test_default_config_kill_switch_is_flipped_off_in_tests(self):
        from landline import config
        assert config.REACTION_ACKS_ENABLED is False
