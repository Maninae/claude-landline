"""Source tags on media prompts: web chat media reaches Claude as ``[via web]``, Telegram media as ``[via telegram]``.

Web items come from the real web parser (``items_from_message`` over a
validated ``media`` spool message), Telegram items from the real Telegram
parser; both go through the real core handlers (photo album, document, voice,
video) with only the fetch, whisper and inject-queue write stubbed. Each test
pins the tag as the prompt's own first line.
"""

from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from landline.media.document import dispatch_document
from landline.media.photo import dispatch_photo_group
from landline.media.transcribe import TranscribeResult
from landline.media.video import _download_and_inject, dispatch_video
from landline.media.voice import dispatch_voice
from landline.tests.media_items import item_from_message, make_media_host
from landline.tests.webchat_helpers import media_id_for, spool_filename
from landline.transport.base import InboundItem
from landline.transport.webchat import spool
from landline.transport.webchat.inbound_items import items_from_message
from landline.transport.webchat.spool_media import validate_attachments

WEB_TAG_LINE = "[via web]\n"
TELEGRAM_TAG_LINE = "[via telegram]\n"
WEB_RECEIVED_AT = 1797800000.0


def web_media_items(
    client_msg_id: str, attachments: List[Dict], caption: str = "",
    document_name: Optional[str] = None,
) -> List[InboundItem]:
    """The items the web transport's drain makes from one ``media`` spool file."""
    message = spool.SpoolMessage(
        filename=spool_filename(client_msg_id), kind=spool.KIND_MEDIA, client_msg_id=client_msg_id,
        text=caption, received_at=WEB_RECEIVED_AT, user_msg_seq=None,
        attachments=validate_attachments(attachments),
    )
    return items_from_message(message, lambda media_id, ext: document_name)


def attachment(index: int, kind: str, mime: str, ext: str, duration_s: Optional[float] = None) -> Dict:
    return {"media_id": media_id_for(index), "kind": kind, "mime": mime, "ext": ext,
            "size": 2048, "duration_s": duration_s}


def dispatched_prompt(daemon) -> str:
    prompt_text, _ = daemon._inject_and_dispatch.call_args.args
    return prompt_text


def run_video_to_inject(daemon, item: InboundItem, transport: object) -> str:
    """Run ``dispatch_video`` then its background body inline; the inject-queue content."""
    daemon._transport_for = MagicMock(return_value=transport)
    started = []
    with patch("landline.media.video.threading.Thread") as thread_cls:
        thread_cls.return_value.start.side_effect = lambda: started.append(thread_cls.call_args.kwargs)
        dispatch_video(daemon, item)
    thread_kwargs = dict(started[0]["kwargs"])
    thread_kwargs.update(fetch_media_fn=MagicMock(return_value="/c/video.mp4"), sink=MagicMock())
    with patch("landline.media.video._write_inject_file", return_value="/q/x.json") as write_inject, \
            patch("landline.media.video.log_conversation"):
        _download_and_inject(**thread_kwargs)
    return write_inject.call_args.kwargs["content"]


class TestWebMediaPrompts:
    def test_photo_album_is_tagged_once(self):
        items = web_media_items(
            "albummsg01", [attachment(i, "photo", "image/jpeg", ".jpg") for i in range(3)],
            caption="which is sharpest")
        daemon = make_media_host()
        daemon._fetch_media.side_effect = ["/c/a.jpg", "/c/b.jpg", "/c/c.jpg"]
        with patch("landline.media.photo.log_conversation"):
            dispatch_photo_group(daemon, items)
        prompt_text = dispatched_prompt(daemon)
        assert prompt_text.startswith(WEB_TAG_LINE + "which is sharpest\n")
        assert prompt_text.count("[via web]") == 1
        assert "[via telegram]" not in prompt_text

    def test_document_is_tagged(self, tmp_path):
        (item,) = web_media_items("docmsg0001", [attachment(5, "document", "text/plain", ".csv")],
                                  document_name="Budget.csv")
        local_file = tmp_path / "Budget.csv"
        local_file.write_bytes(b"a,b\n1,2\n")
        daemon = make_media_host()
        daemon._fetch_media.return_value = str(local_file)
        with patch("landline.media.document.log_conversation"):
            dispatch_document(daemon, item)
        prompt_text = dispatched_prompt(daemon)
        assert prompt_text.startswith(WEB_TAG_LINE)
        assert "<document_filename>Budget.csv</document_filename>" in prompt_text

    def test_voice_note_is_tagged(self):
        (item,) = web_media_items("voicemsg01", [attachment(6, "voice", "audio/mp4", ".m4a", 12.4)])
        daemon = make_media_host()
        daemon._fetch_media.return_value = "/c/voice.m4a"
        with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
                ok=True, text="call the plumber", duration_seconds=1.0, error=None)), \
                patch("landline.media.voice.log_conversation"):
            dispatch_voice(daemon, item)
        assert dispatched_prompt(daemon) == (
            "[via web]\n[voice note, 0:12, transcribed locally with whisper]\n"
            "<voice_note>\ncall the plumber\n</voice_note>"
        )

    def test_video_inject_is_tagged(self):
        (item,) = web_media_items("videomsg01", [attachment(7, "video", "video/mp4", ".mp4", 9.0)],
                                  caption="the leak")
        content = run_video_to_inject(make_media_host(), item, object())
        assert content.startswith(WEB_TAG_LINE)
        assert "the leak" in content


class TestTelegramMediaPromptsStayTelegram:
    def test_document_is_tagged_telegram(self, tmp_path):
        item = item_from_message({"document": {"file_id": "d-1", "file_name": "notes.txt", "file_size": 9,
                                                "mime_type": "text/plain"}}, 11)
        local_file = tmp_path / "notes.txt"
        local_file.write_bytes(b"some note")
        daemon = make_media_host()
        daemon._fetch_media.return_value = str(local_file)
        with patch("landline.media.document.log_conversation"):
            dispatch_document(daemon, item)
        assert dispatched_prompt(daemon).startswith(TELEGRAM_TAG_LINE)

    def test_video_inject_is_tagged_telegram(self):
        item = item_from_message({"video": {"file_id": "v-9", "file_size": 4096, "duration": 3}}, 12)
        content = run_video_to_inject(make_media_host(), item, object())
        assert content.startswith(TELEGRAM_TAG_LINE)


@pytest.mark.parametrize("kind,mime,ext", [
    ("photo", "image/jpeg", ".jpg"),
    ("document", "application/pdf", ".pdf"),
    ("voice", "audio/mp4", ".m4a"),
    ("video", "video/quicktime", ".mov"),
])
def test_every_web_media_item_names_the_web_transport(kind, mime, ext):
    duration = 5.0 if kind in ("voice", "video") else None
    items = web_media_items("anymsg0001", [attachment(1, kind, mime, ext, duration)])
    assert [item.transport_name for item in items] == ["webchat"]
