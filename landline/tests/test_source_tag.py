"""Source tags: every owner message reaches Claude as ``[via telegram]`` or ``[via web]``.

Items are built by each transport's real parser (Telegram ``parse_update``, the
web chat's ``item_from_message``) so the tag follows the real transport name.
Covers single texts, a merged multi-message turn, Telegram voice and photo,
the transcript staying untagged, and inject reports / restart continuation
staying untagged.
"""

import time
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

import pytest

from landline.claude.dispatch import ClaudeStreamResult
from landline.config import USER_NAME
from landline.media.photo import dispatch_photo_group
from landline.media.transcribe import TranscribeResult
from landline.media.voice import dispatch_voice
from landline.orchestrator import LandlineDaemon
from landline.orchestrator.batch import coalesce_messages, format_received_at
from landline.runtime.source_tag import (
    SOURCE_LABEL_BY_TRANSPORT_NAME,
    prefix_source_tag,
    source_tag_for_items,
    source_tag_for_transport,
)
from landline.tests.conftest import make_quiet_failure_tracker
from landline.tests.fake_transport import FakeTransport, make_item
from landline.tests.media_items import item_from_message, make_media_host, make_photo_item
from landline.transport.registry import KNOWN_TRANSPORT_NAMES
from landline.transport.webchat import spool
from landline.transport.webchat.inbound_items import item_from_message as web_item_from_message

TELEGRAM_EPOCH = 1797800000
WEB_EPOCH = 1797800060.5


def telegram_text_item(update_id, text, date=TELEGRAM_EPOCH):
    return item_from_message({"text": text, "date": date, "message_id": update_id}, update_id)


def web_text_item(client_msg_id, text, received_at=WEB_EPOCH):
    message = spool.SpoolMessage(
        filename="%d-%s.json" % (int(received_at * 1000), client_msg_id),
        kind="text", client_msg_id=client_msg_id, text=text,
        received_at=received_at, user_msg_seq=None,
    )
    return web_item_from_message(message)


class TestTagHelpers:
    def test_known_transports_map_to_short_labels(self):
        assert source_tag_for_transport("telegram") == "[via telegram]"
        assert source_tag_for_transport("webchat") == "[via web]"

    def test_label_map_covers_every_registered_transport(self):
        """A renamed or added backend must get a deliberate label, not the fallback."""
        assert set(SOURCE_LABEL_BY_TRANSPORT_NAME) == set(KNOWN_TRANSPORT_NAMES)

    def test_unknown_transport_shows_its_own_name(self):
        assert source_tag_for_transport("signal") == "[via signal]"

    def test_items_tag_lists_each_transport_once(self):
        items = [telegram_text_item(1, "a"), telegram_text_item(2, "b"), web_text_item("w1", "c")]
        assert source_tag_for_items(items) == "[via telegram] [via web]"

    def test_no_items_means_no_tag(self):
        assert source_tag_for_items([]) == ""
        assert prefix_source_tag("report body", []) == "report body"


class TestTextPrompt:
    def test_telegram_text_exact(self):
        item = telegram_text_item(1, "Is the build green?")
        timestamp = format_received_at(item)
        assert item.transport_name == "telegram"
        assert coalesce_messages([item]) == "[via telegram] [%s]\nIs the build green?" % timestamp

    def test_web_text_exact(self):
        item = web_text_item("abc123", "Is the build green?")
        timestamp = format_received_at(item)
        assert item.transport_name == "webchat"
        assert coalesce_messages([item]) == "[via web] [%s]\nIs the build green?" % timestamp

    def test_merged_turn_tags_every_message(self):
        items = [telegram_text_item(1, "first"), telegram_text_item(2, "second", date=TELEGRAM_EPOCH + 5)]
        expected = "\n---\n".join([
            "[message 1] [via telegram] [%s]\nfirst" % format_received_at(items[0]),
            "[message 2] [via telegram] [%s]\nsecond" % format_received_at(items[1]),
        ])
        assert coalesce_messages(items) == expected

    def test_merged_web_turn_tags_every_message(self):
        items = [web_text_item("w1", "one"), web_text_item("w2", "two", received_at=WEB_EPOCH + 1)]
        result = coalesce_messages(items)
        assert result.startswith("[message 1] [via web] [")
        assert "\n---\n[message 2] [via web] [" in result
        assert result.count("[via web]") == 2


class TestTelegramMediaPrompt:
    def test_voice_note_tag_heads_the_voice_frame(self):
        daemon = make_media_host()
        item = item_from_message({"voice": {"file_id": "v-1", "duration": 42}}, 42)
        with patch.object(daemon, "_fetch_media", return_value="/c/voice.ogg"), patch(
            "landline.media.voice.transcribe_file",
            return_value=TranscribeResult(ok=True, text="call the plumber",
                                          duration_seconds=1.0, error=None),
        ), patch("landline.media.voice.log_conversation") as transcript:
            dispatch_voice(daemon, item)
        prompt_text, _ = daemon._inject_and_dispatch.call_args.args
        assert prompt_text == (
            "[via telegram]\n[voice note, 0:42, transcribed locally with whisper]\n"
            "<voice_note>\ncall the plumber\n</voice_note>"
        )
        assert "[via" not in transcript.call_args.args[1]

    def test_photo_tag_heads_the_caption(self):
        daemon = make_media_host()
        daemon._fetch_media.return_value = "/c/a.jpg"
        item = make_photo_item(7, caption="look at this")
        with patch("landline.media.photo.log_conversation") as transcript:
            dispatch_photo_group(daemon, [item])
        prompt_text, _ = daemon._inject_and_dispatch.call_args.args
        assert prompt_text == "[via telegram]\nlook at this\n\n[Image saved at: /c/a.jpg]"
        transcript.assert_called_once_with(USER_NAME, "[photo] look at this")


def successful_turn(**kwargs):
    result = ClaudeStreamResult()
    result.session_id = "fake-session"
    result.streamed_text = result.final_result = "ok"
    return result


@pytest.fixture
def two_transport_core():
    """(daemon, run_claude, inject_queue_mock, transcript_mock) over fake telegram + webchat."""
    telegram = FakeTransport(name="telegram", owner="tg-owner")
    web = FakeTransport(name="webchat", owner="web-owner")
    run_claude = MagicMock(side_effect=successful_turn)
    with ExitStack() as stack:
        for target, kwargs in (
            ("landline.orchestrator.daemon.load_state", {"return_value": {"last_update_id": 0}}),
            ("landline.orchestrator.daemon.save_state", {}),
            ("landline.claude.dispatch.save_state", {}),
            ("landline.claude.dispatch.log_conversation", {}),
            ("landline.claude.dispatch.get_context_percent", {"return_value": None}),
            ("landline.claude.dispatch.read_recent_conversation_history", {"return_value": ""}),
            ("signal.signal", {}),
        ):
            stack.enter_context(patch(target, **kwargs))
        inject_queue = stack.enter_context(
            patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])))
        transcript = stack.enter_context(patch("landline.orchestrator.batch.log_conversation"))
        daemon = LandlineDaemon(
            run_claude_fn=run_claude,
            shutdown_hook=MagicMock(),
            failure_tracker=make_quiet_failure_tracker(),
            transport_factory=lambda context: [telegram, web],
            primary_transport="telegram",
        )
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        yield daemon, run_claude, inject_queue, transcript


class TestDaemonDispatch:
    def test_each_transport_reaches_claude_with_its_own_tag(self, two_transport_core):
        daemon, run_claude, _, transcript = two_transport_core
        daemon._process_item_batch([
            make_item(1, text="from the phone", conversation_id="tg-owner", transport_name="telegram"),
            make_item(2, text="from the browser", conversation_id="web-owner", transport_name="webchat"),
        ])
        messages = [c.kwargs["message"] for c in run_claude.call_args_list]
        assert messages[0].endswith("[via telegram]\nfrom the phone")
        assert messages[1].endswith("[via web]\nfrom the browser")
        # The transcript keeps the owner's words exactly, untagged.
        assert [c.args[1] for c in transcript.call_args_list] == ["from the phone", "from the browser"]

    def test_merged_turn_through_the_daemon_tags_each_message(self, two_transport_core):
        daemon, run_claude, _, _ = two_transport_core
        daemon._process_item_batch([
            make_item(1, text="a", conversation_id="web-owner", transport_name="webchat"),
            make_item(2, text="b", conversation_id="web-owner", transport_name="webchat"),
        ])
        run_claude.assert_called_once()
        message = run_claude.call_args.kwargs["message"]
        assert "[message 1] [via web]\na" in message
        assert "[message 2] [via web]\nb" in message

    def test_inject_report_stays_untagged_ahead_of_the_tagged_message(self, two_transport_core):
        daemon, run_claude, inject_queue, _ = two_transport_core
        inject_queue.return_value = ("[brief: morning] report body", [])
        daemon._process_item_batch([
            make_item(1, text="hello", conversation_id="tg-owner", transport_name="telegram"),
        ])
        message = run_claude.call_args.kwargs["message"]
        assert message.startswith("[brief: morning] report body")
        assert message.count("[via") == 1
        assert message.index("report body") < message.index("[via telegram]\nhello")

    def test_restart_continuation_has_no_tag(self, two_transport_core):
        daemon, run_claude, _, _ = two_transport_core
        daemon._inject_and_dispatch("Deploy complete.", [], sink=daemon._owner_sink())
        assert "[via" not in run_claude.call_args.kwargs["message"]
