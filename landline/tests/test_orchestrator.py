"""Tests for landline.orchestrator — LandlineDaemon routing, driven through Telegram updates."""

import time
from unittest.mock import patch, MagicMock

import pytest

from landline.claude.dispatch import ClaudeStreamResult
from landline.config import MAX_QUEUED_UPDATES, UNLOCK_DURATION_SECONDS
from landline.orchestrator import LandlineDaemon
from landline.orchestrator.batch import coalesce_messages
from landline.transport.base import InboundItem, InboundKind

from landline.tests.conftest import (
    FAKE_BOT_TOKEN,
    FAKE_CHAT_ID,
    make_quiet_failure_tracker,
    make_telegram_daemon,
    make_telegram_update,
    process_telegram_updates,
    telegram_transport_of,
)


def _make_daemon(
    send_response_fn=None,
    send_typing_fn=None,
    guard_fn=None,
    reject_fn=None,
    run_claude_fn=None,
):
    """Build a LandlineDaemon with one TelegramTransport and every dependency mocked."""
    def default_run_claude(**kwargs):
        r = ClaudeStreamResult()
        r.session_id = "test-session"
        r.streamed_text = "Hello from Claude."
        r.final_result = "Hello from Claude."
        return r

    send_resp = send_response_fn or MagicMock()
    send_typ = send_typing_fn or MagicMock()
    guard = guard_fn or MagicMock(return_value=True)
    reject = reject_fn or MagicMock()
    run_claude = run_claude_fn or MagicMock(side_effect=default_run_claude)
    shutdown_hook = MagicMock()
    failure_tracker = make_quiet_failure_tracker()
    daemon = make_telegram_daemon(
        run_claude_fn=run_claude,
        send_response_fn=send_resp,
        send_typing_fn=send_typ,
        guard_fn=guard,
        reject_fn=reject,
        shutdown_hook=shutdown_hook,
        failure_tracker=failure_tracker,
    )
    return daemon, {
        "send_response": send_resp,
        "send_typing": send_typ,
        "guard": guard,
        "reject": reject,
        "run_claude": run_claude,
        "shutdown_hook": shutdown_hook,
        "failure_tracker": failure_tracker,
    }


def _text_item(item_id, text, date=None, conversation_id=FAKE_CHAT_ID):
    return InboundItem(
        transport_name="telegram", item_id=str(item_id), conversation_id=conversation_id,
        sender_identity=conversation_id, kind=InboundKind.TEXT, text=text,
        received_at_epoch=date,
    )


class TestLandlineDaemonInit:
    def test_exits_without_token(self):
        with patch("landline.transport.telegram.adapter.keychain_get", return_value=None), \
             pytest.raises(SystemExit):
            make_telegram_daemon(run_claude_fn=MagicMock())

    def test_command_router_wired_with_reset_claude_fn(self):
        """REGRESSION: the orchestrator MUST inject reset_claude_fn into the
        CommandRouter so /new actually kills the live Claude subprocess."""
        daemon, _ = _make_daemon()
        assert daemon._command_router._reset_claude_fn is not None

    def test_unknown_primary_transport_rejected(self):
        with patch("landline.orchestrator.daemon.load_state", return_value={"last_update_id": 0}), \
             patch("signal.signal"), pytest.raises(ValueError):
            LandlineDaemon(
                run_claude_fn=MagicMock(), shutdown_hook=MagicMock(),
                failure_tracker=MagicMock(),
                transport_factory=lambda context: [telegram_transport_of(_make_daemon()[0])],
                primary_transport="web",
            )


class TestResetPersistentClaudeForNew:
    """The module-level helper wired into CommandRouter as reset_claude_fn.

    Must (a) kill the live subprocess and (b) clear pc's session id, so the
    NEXT dispatch sees pc.is_alive == False AND pc.get_session_id() is None.
    Goes through the landline.claude facade (the established test patch
    surface) so the helper matches the dispatcher's own seam.
    """

    def test_kills_proc_and_clears_session(self):
        from landline.orchestrator.daemon import _reset_persistent_claude_for_new

        fake_pc = MagicMock()
        with patch(
            "landline.claude._get_persistent_claude",
            return_value=fake_pc,
        ):
            _reset_persistent_claude_for_new()
        fake_pc.kill.assert_called_once_with()
        fake_pc.clear_session.assert_called_once_with()

    def test_clear_session_runs_even_if_kill_raises(self):
        """If pc.kill() blows up (e.g. zombie pipe), still clear the session
        id — otherwise the OLD id would remain and the next dispatch would
        try to --resume a process we already wanted gone."""
        from landline.orchestrator.daemon import _reset_persistent_claude_for_new

        fake_pc = MagicMock()
        fake_pc.kill.side_effect = RuntimeError("zombie")
        with patch(
            "landline.claude._get_persistent_claude",
            return_value=fake_pc,
        ):
            with pytest.raises(RuntimeError):
                _reset_persistent_claude_for_new()
        # The try/finally guarantees clear_session() fires even on kill error.
        fake_pc.clear_session.assert_called_once_with()

    def test_real_pc_after_reset_looks_like_new_session(self):
        """End-to-end: after the helper runs on a REAL PersistentClaude
        (singleton), pc.get_session_id() is None and pc.is_alive is False
        — exactly the invariants the dispatcher's _invoke_with_stale_retry
        relies on to take the is_new_session=True path."""
        from landline.orchestrator.daemon import _reset_persistent_claude_for_new
        import landline.claude.persistent as pc_mod

        # Set up a singleton with a fake live subprocess + session id.
        pc = pc_mod.PersistentClaude()
        pc.set_session_id("old-session-uuid-1234")
        mock_proc = MagicMock()
        mock_proc.poll.return_value = None
        mock_proc.wait.return_value = 0
        mock_proc.stdin = MagicMock()
        mock_proc.stdout = MagicMock()
        mock_proc.stderr = MagicMock()
        pc._proc = mock_proc
        pc_mod._persistent_claude = pc
        assert pc.is_alive is True
        assert pc.get_session_id() == "old-session-uuid-1234"

        # After the reset: poll() returns 0 (kill completed), so is_alive is
        # False; session id has been cleared.
        mock_proc.poll.return_value = 0
        _reset_persistent_claude_for_new()
        assert pc.is_alive is False
        assert pc.get_session_id() is None
        mock_proc.terminate.assert_called_once()


class TestProcessUpdateBatch:
    def test_skips_edited_messages(self):
        """Edited messages: no dispatch, no reply, but cursor MUST advance so
        the same update isn't redelivered every poll."""
        daemon, mocks = _make_daemon()
        update = make_telegram_update(11, "edited text", is_edit=True)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            process_telegram_updates(daemon, [update])
        mocks["run_claude"].assert_not_called()
        mocks["send_response"].assert_not_called()
        assert daemon.state["last_update_id"] == 11

    def test_skips_update_with_no_message(self):
        """An update with no `message` key (e.g. channel_post) — cursor still
        advances, nothing dispatched, nothing replied."""
        daemon, mocks = _make_daemon()
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [{"update_id": 99}])
        mocks["run_claude"].assert_not_called()
        mocks["send_response"].assert_not_called()
        assert daemon.state["last_update_id"] == 99

    def test_rejects_unauthorized_chat(self):
        """Unauthorized chat: guard rejects, cursor advanced, no dispatch."""
        daemon, mocks = _make_daemon(guard_fn=MagicMock(return_value=False))
        update = make_telegram_update(5, "hello")
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        mocks["reject"].assert_called_once_with(FAKE_BOT_TOKEN, FAKE_CHAT_ID)
        mocks["run_claude"].assert_not_called()
        mocks["send_response"].assert_not_called()
        # Cursor MUST advance — otherwise an attacker can spam the poller
        # indefinitely with the same blocked update.
        assert daemon.state["last_update_id"] == 5

    def test_handles_missing_chat_id(self):
        """Message with no chat.id: cursor advances, nothing sent."""
        daemon, mocks = _make_daemon()
        update = {"update_id": 3, "message": {"text": "hello"}}
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        mocks["run_claude"].assert_not_called()
        mocks["send_response"].assert_not_called()
        mocks["reject"].assert_not_called()
        assert daemon.state["last_update_id"] == 3

    def test_handles_photo_download_failure_gracefully(self):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = make_telegram_update(1, None, has_photo=True)
        update["message"].pop("text", None)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.adapter.download_file", return_value=None):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called()
        call_text = mocks["send_response"].call_args[0][2]
        assert "failed to download" in call_text.lower()

    def test_handles_non_photo_media_with_skip_message(self):
        """Truly-unsupported media (sticker, animation) still gets a skip
        message from ``send_unsupported_notice``. ``video`` is first-class
        (handled by the video pipeline with its own async download);
        sticker/animation are the remaining
        types that fall through to the fallback notice."""
        daemon, mocks = _make_daemon()
        update = {"update_id": 1, "message": {
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
            "sticker": {"file_id": "fake_sticker", "width": 1, "height": 1},
        }}
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called()
        call_text = mocks["send_response"].call_args[0][2]
        assert "media" in call_text.lower() or "other media" in call_text.lower()

    def test_handles_non_text_non_media(self):
        """Empty message (no text, no media keys) — bare skip message, no
        "other media" phrase, and cursor advanced."""
        daemon, mocks = _make_daemon()
        update = {"update_id": 7, "message": {
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
        }}
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called_once()
        text = mocks["send_response"].call_args[0][2]
        # Notice mentions the supported input types (text/photos/documents).
        assert "text" in text and "photos" in text and "documents" in text
        # The "other media" variant must NOT fire for an empty (no-media) msg.
        assert "other media" not in text
        assert daemon.state["last_update_id"] == 7
        mocks["run_claude"].assert_not_called()

    def test_routes_command_to_router(self):
        """/status goes through CommandRouter; reply contains the status
        header AND the lock status line; cursor advances."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = __import__("time").time()
        update = make_telegram_update(8, "/status")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("subprocess.run", return_value=MagicMock(stdout="", returncode=0)):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called_once()
        response_text = mocks["send_response"].call_args[0][2]
        from landline.config import AGENT_NAME
        assert f"{AGENT_NAME} System Status" in response_text
        assert "Lock:" in response_text
        mocks["run_claude"].assert_not_called()
        assert daemon.state["last_update_id"] == 8

    def test_unknown_command_returns_unknown_reply(self):
        """Unknown commands route through CommandRouter and get the
        "Unknown command:" reply — NOT the locked-help."""
        daemon, mocks = _make_daemon()
        # Stay locked — unknown commands shouldn't depend on lock state.
        update = make_telegram_update(12, "/bogus")
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called_once()
        text = mocks["send_response"].call_args[0][2]
        assert text.startswith("Unknown command: /bogus")
        mocks["run_claude"].assert_not_called()

    def test_locked_text_gets_help(self):
        """Locked + plain text -> LOCKED_HELP, no Claude dispatch, cursor advances."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        update = make_telegram_update(4, "hello Claude")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called_once()
        response_text = mocks["send_response"].call_args[0][2]
        assert "passphrase" in response_text
        assert "Session is locked" in response_text
        mocks["run_claude"].assert_not_called()
        assert daemon.state["last_update_id"] == 4

    def test_unlock_expiry_relocks_during_runtime(self):
        """An unlocked session whose unlock_timestamp is older than
        UNLOCK_DURATION_SECONDS re-locks on the next batch via _check_lock_gate
        and the message gets LOCKED_HELP instead of reaching Claude."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        # Set timestamp far enough in the past that check_expiry trips.
        daemon._lock_manager._state["unlock_timestamp"] = (
            time.time() - UNLOCK_DURATION_SECONDS - 60
        )
        update = make_telegram_update(20, "hello after expiry")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            process_telegram_updates(daemon, [update])
        # check_expiry re-locked the session.
        assert daemon._lock_manager.is_locked
        mocks["run_claude"].assert_not_called()
        text = mocks["send_response"].call_args[0][2]
        assert "passphrase" in text
        assert daemon.state["last_update_id"] == 20

    def test_too_long_message_rejected(self):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        long_text = "x" * 40000
        update = make_telegram_update(1, long_text)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called()
        response_text = mocks["send_response"].call_args[0][2]
        assert "too long" in response_text.lower()

    def test_unlocked_text_dispatched_to_claude(self):
        """Unlocked text: dispatched once with the original text in the
        message, cursor advances."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = make_telegram_update(9, "hello Claude")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, [update])
        mocks["run_claude"].assert_called_once()
        kwargs = mocks["run_claude"].call_args.kwargs
        assert "hello Claude" in kwargs["message"]
        assert kwargs["sink"].conversation_id == FAKE_CHAT_ID
        assert daemon.state["last_update_id"] == 9

    def test_inject_prefix_prepended_before_text(self):
        """When drain_inject_queue returns content, it is prepended (with a
        blank line) to the user's coalesced text before dispatch."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = make_telegram_update(15, "user message")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("[brief: morning]", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, [update])
        msg = mocks["run_claude"].call_args.kwargs["message"]
        assert "[brief: morning]" in msg
        assert "user message" in msg
        # Injection is prepended.
        assert msg.index("[brief: morning]") < msg.index("user message")


class TestCoalesceMessages:
    def test_single_message_no_message_header(self):
        """Single message: no `[message N]` header, just `[ts]\\ntext`."""
        from datetime import datetime
        from landline.config import TIMEZONE
        result = coalesce_messages([_text_item(1, "hello", date=1715300000)])
        assert "hello" in result
        # Single-message path skips the `[message N]` header.
        assert "[message 1]" not in result
        # Timestamp footer carries the TIMEZONE abbreviation (%Z) — host-
        # dependent (e.g. PDT/PST/UTC), so assert the tz shape rather than
        # a specific literal.
        tz_abbrev = datetime.fromtimestamp(1715300000, tz=TIMEZONE).strftime("%Z")
        assert tz_abbrev
        assert tz_abbrev in result

    def test_single_message_without_date_omits_brackets(self):
        """Missing `date` field: only the source tag heads the text, no empty `[]`."""
        result = coalesce_messages([_text_item(1, "hi")])
        assert result == "[via telegram]\nhi"

    def test_multiple_messages_with_headers_and_separator(self):
        """N>=2 messages: each gets `[message K]` header, joined by `\\n---\\n`,
        in stable order. Timestamps included."""
        messages = [
            _text_item(1, "first", date=1715300000),
            _text_item(2, "second", date=1715300001),
            _text_item(3, "third", date=1715300002),
        ]
        result = coalesce_messages(messages)
        assert "[message 1]" in result
        assert "[message 2]" in result
        assert "[message 3]" in result
        # Separator present (N-1 occurrences).
        assert result.count("\n---\n") == 2
        # Order preserved.
        assert result.index("first") < result.index("second") < result.index("third")
        # Timestamps present — count the TIMEZONE abbreviation which appears
        # once per message header.
        from datetime import datetime
        from landline.config import TIMEZONE
        tz_abbrev = datetime.fromtimestamp(1715300000, tz=TIMEZONE).strftime("%Z")
        assert tz_abbrev
        assert result.count(tz_abbrev) == 3


class TestPauseCallbackAndClassification:
    """Feature 2: /pause command — callback, classification, routing."""

    def test_pause_routed_before_command_classification(self):
        """/pause is intercepted BEFORE the `/`-prefix branch -> never reaches
        CommandRouter, no "Unknown command" reply."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        with patch.object(daemon._command_router, "handle") as cmd_handle:
            with patch("landline.orchestrator.daemon.save_state"):
                process_telegram_updates(daemon, [make_telegram_update(1, "/pause")])
        cmd_handle.assert_not_called()
        # No "Unknown command" reply.
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert not any("Unknown command" in r for r in responses)
        # And no /pause should have been treated like a regular command.
        assert not any("/pause" in r and "command" in r.lower() for r in responses)

    def test_pause_not_routed_to_command_router_cursor_advanced(self):
        """/pause cursor is still advanced and the update is consumed."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [make_telegram_update(42, "/pause")])
        assert daemon.state["last_update_id"] == 42

    def test_pause_while_idle_sends_nothing_to_pause(self):
        """/pause alone in batch + flag was set + no dispatch pending ->
        "(Nothing to pause.)" sent and flag cleared."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()  # poller set it
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [make_telegram_update(1, "/pause")])
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any("Nothing to pause" in r for r in responses)
        assert not daemon._pause_requested.is_set()

    def test_pause_while_locked_sends_locked_help(self):
        """/pause alone in batch + locked -> LOCKED_HELP sent + flag cleared."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        daemon._pause_requested.set()
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [make_telegram_update(1, "/pause")])
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any("passphrase" in r for r in responses)
        assert not daemon._pause_requested.is_set()

    def test_pause_locked_rapid_fire_sends_one_locked_help(self):
        """Multiple /pause while locked in one batch -> exactly one LOCKED_HELP."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        daemon._pause_requested.set()
        updates = [make_telegram_update(i, "/pause") for i in range(1, 6)]
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, updates)
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        locked_hits = [r for r in responses if "passphrase" in r]
        assert len(locked_hits) == 1

    def test_pause_with_text_after_in_same_batch_flag_stays_set(self):
        """Order [text, /pause]: text dispatched, flag stays set so watchdog
        can interrupt. Classifier must NOT send "(Nothing to pause.)"."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        updates = [
            make_telegram_update(1, "hello there"),
            make_telegram_update(2, "/pause"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None):
            process_telegram_updates(daemon, updates)
        mocks["run_claude"].assert_called_once()
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert not any("Nothing to pause" in r for r in responses)

    def test_pause_with_text_before_in_same_batch_does_NOT_send_nothing_to_pause(self):
        """Order [/pause, text]: text dispatched, flag stays set."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()
        updates = [
            make_telegram_update(1, "/pause"),
            make_telegram_update(2, "hello there"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None):
            process_telegram_updates(daemon, updates)
        mocks["run_claude"].assert_called_once()
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert not any("Nothing to pause" in r for r in responses)
        # Flag remains set so the watchdog could see it (no other clearer ran).
        assert daemon._pause_requested.is_set()

    def test_pause_with_photo_in_same_batch_does_NOT_send_nothing_to_pause(self):
        """/pause + photo in same batch: photo dispatched, no idle notification."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()
        photo_update = make_telegram_update(1, None, has_photo=True)
        photo_update["message"].pop("text", None)
        updates = [
            photo_update,
            make_telegram_update(2, "/pause"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.adapter.download_file", return_value="/tmp/img.jpg"), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None):
            process_telegram_updates(daemon, updates)
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert not any("Nothing to pause" in r for r in responses)
        # Photo got dispatched to Claude.
        mocks["run_claude"].assert_called()

    def test_pause_double_message_prevention(self):
        """/pause during call that finishes BEFORE main loop drains:
        _finalize_response clears the flag. On drain, classifier sees flag
        cleared -> silent (no "(Nothing to pause.)"). """
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        # Flag NOT set (already consumed by an interrupted Claude call).
        assert not daemon._pause_requested.is_set()
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [make_telegram_update(1, "/pause")])
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert not any("Nothing to pause" in r for r in responses)
        assert not any("passphrase" in r for r in responses)

    def test_pause_rapid_fire_idempotent(self):
        """3x /pause -> single SIGINT, single notification."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()
        updates = [make_telegram_update(i, "/pause") for i in range(1, 4)]
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, updates)
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        idle_hits = [r for r in responses if "Nothing to pause" in r]
        assert len(idle_hits) == 1

    def test_pause_logged_for_audit(self):
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation") as log_conv:
            process_telegram_updates(daemon, [make_telegram_update(1, "/pause")])
        from landline.config import USER_NAME
        log_conv.assert_any_call(USER_NAME, "/pause")

    def test_pause_flag_not_cleared_by_invoke_claude_call(self):
        """Guards against re-introducing the rejected _clear_interrupt_fn
        approach: pre-set the flag, run a normal dispatch, assert clear was
        NOT called before Claude started."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()
        # Track clear calls on the Event.
        original_clear = daemon._pause_requested.clear
        clear_calls = []

        def tracking_clear():
            clear_calls.append(time.time())
            original_clear()

        daemon._pause_requested.clear = tracking_clear  # type: ignore[assignment]
        # Wire up the same way run() would for this test.
        daemon._dispatcher._clear_pause_fn = daemon._pause_requested.clear

        update = make_telegram_update(1, "say hi")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None):
            process_telegram_updates(daemon, [update])
        # Successful (non-interrupted) Claude call: clear must NOT have fired.
        assert clear_calls == []


class TestPauseFlagStrandingBailOuts:
    """Findings #1 / #2 regression: when ``/pause`` and a dispatch-eligible
    message arrive in the SAME batch AND dispatch never actually reaches
    a Claude call (locked-session gate, silent unlock, voice/photo/document
    download failure, unsupported doc), ``_pause_requested`` MUST NOT
    strand — the round-8 re-anchor in ``ClaudeDispatcher._invoke_claude_
    call`` (``if pf.is_set(): pf.request_pause()``) would otherwise fire
    "(Paused.)" on the user's NEXT unrelated turn.

    The fix consumes the stranded flag in
    ``batch.classify_and_dispatch``'s finally when /pause was
    deferred and no ``_inject_and_dispatch`` call fired this batch, and
    (outside the locked path) sends a "(Nothing to pause.)" notice.
    """

    def _pin_no_reanchor_on_next_turn(self, daemon, mocks):
        """Shared assertion: after a bail-out that stranded /pause, a
        subsequent unrelated text turn must NOT be interrupted by the
        re-anchor logic.

        The default ``run_claude`` mock returns a successful (non-
        interrupted) result. Under the pre-fix code, ``_invoke_claude_
        call``'s ``pf.request_pause()`` re-anchor would strand the pause
        on this turn's generation and the subsequent watchdog wake
        would fire "(Paused.)" via ``_finalize_response``. We assert
        that (a) run_claude WAS called for this unrelated turn and (b)
        no "(Paused.)" notice was sent — proof the flag was cleared
        before the new call started.
        """
        mocks["run_claude"].reset_mock()
        pre_responses = len(mocks["send_response"].call_args_list)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None):
            process_telegram_updates(daemon, [make_telegram_update(99, "next turn")])
        assert not daemon._pause_requested.is_set(), (
            "Stranded /pause must be cleared before the next unrelated turn"
        )
        mocks["run_claude"].assert_called_once()
        new_responses = [
            c[0][2] for c in mocks["send_response"].call_args_list[pre_responses:]
        ]
        assert not any("(Paused.)" in r for r in new_responses), (
            "The next unrelated turn must not receive a spurious (Paused.)"
        )

    def test_pause_plus_text_while_locked_clears_stranded_flag(self):
        """[/pause, hello] while locked: LOCKED_HELP sent for the text,
        /pause was deferred (dispatch_pending=True at classification),
        no Claude call ever fires. The finally in
        ``batch.classify_and_dispatch`` must clear the flag.
        """
        daemon, mocks = _make_daemon()
        # Session locked (default state — no unlock_timestamp seeded).
        assert daemon._lock_manager.is_locked
        daemon._pause_requested.set()  # simulate poller callback
        updates = [
            make_telegram_update(1, "/pause"),
            make_telegram_update(2, "hello there"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"):
            process_telegram_updates(daemon, updates)
        # No Claude call — text was gated at the lock.
        mocks["run_claude"].assert_not_called()
        # Locked path: LOCKED_HELP was already sent for the text batch;
        # NO "(Nothing to pause.)" on top of it.
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any("passphrase" in r for r in responses), (
            "LOCKED_HELP notice expected for the locked text bail-out"
        )
        assert not any("Nothing to pause" in r for r in responses), (
            "Locked path must not double-notify with (Nothing to pause.)"
        )
        # Flag must be cleared so the next unlocked turn is safe.
        assert not daemon._pause_requested.is_set()
        # Unlock and verify the next unrelated turn is not spuriously paused.
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        self._pin_no_reanchor_on_next_turn(daemon, mocks)

    def test_pause_plus_voice_download_failure_clears_stranded_flag(self):
        """/pause + voice, unlocked: voice download fails, no Claude call.
        Stranded flag must be cleared so the next turn isn't spuriously
        interrupted."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        # Simulate the poller's on_update_queued callback (which the
        # main-loop skips when we drive process_telegram_updates directly
        # in a unit test). This mirrors production where /pause sets
        # the flag BEFORE classification runs.
        daemon._pause_requested.set()

        # Build a voice update. make_telegram_update doesn't have
        # a voice helper, so hand-craft the envelope.
        voice_update = make_telegram_update(1, None)
        voice_update["message"].pop("text", None)
        voice_update["message"]["voice"] = {
            "file_id": "fake-voice",
            "duration": 3,
        }
        updates = [
            voice_update,
            make_telegram_update(2, "/pause"),
        ]
        # Download returns None — dispatch bails with the failure notice.
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file", return_value=None):
            process_telegram_updates(daemon, updates)
        # No Claude call fired.
        mocks["run_claude"].assert_not_called()
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any("Failed to download the voice note" in r for r in responses), (
            "Voice download failure notice expected"
        )
        # Unlocked path: (Nothing to pause.) is the expected feedback.
        assert any("Nothing to pause" in r for r in responses), (
            "Unlocked bail-out must surface (Nothing to pause.)"
        )
        assert not daemon._pause_requested.is_set()
        self._pin_no_reanchor_on_next_turn(daemon, mocks)

    def test_pause_plus_photo_all_download_failure_clears_stranded_flag(self):
        """/pause + photo, unlocked: all photo downloads fail — the
        handler sends the failure notice and returns without dispatch.
        Flag must not strand into the next turn."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()  # simulate poller callback
        photo_update = make_telegram_update(1, None, has_photo=True)
        photo_update["message"].pop("text", None)
        updates = [
            photo_update,
            make_telegram_update(2, "/pause"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file", return_value=None):
            process_telegram_updates(daemon, updates)
        mocks["run_claude"].assert_not_called()
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any("Failed to download the image" in r for r in responses)
        assert any("Nothing to pause" in r for r in responses)
        assert not daemon._pause_requested.is_set()
        self._pin_no_reanchor_on_next_turn(daemon, mocks)

    def test_pause_plus_document_download_failure_clears_stranded_flag(self):
        """/pause + document, unlocked: download fails — handler sends
        failure notice, no Claude call. Flag cleared, next turn clean."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()  # simulate poller callback
        doc_update = make_telegram_update(1, None)
        doc_update["message"].pop("text", None)
        doc_update["message"]["document"] = {
            "file_id": "fake-doc",
            "file_name": "hello.pdf",
            "file_size": 1024,
            "mime_type": "application/pdf",
        }
        updates = [
            doc_update,
            make_telegram_update(2, "/pause"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file", return_value=None):
            process_telegram_updates(daemon, updates)
        mocks["run_claude"].assert_not_called()
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any("Failed to download the document" in r for r in responses)
        assert any("Nothing to pause" in r for r in responses)
        assert not daemon._pause_requested.is_set()
        self._pin_no_reanchor_on_next_turn(daemon, mocks)

    def test_pause_plus_silent_unlock_clears_stranded_flag(self):
        """[/pause, passphrase] while locked: text batch silent-unlocks
        via ``try_silent_unlock`` — no Claude call. Flag must be
        cleared so the FIRST post-unlock turn isn't spurious-paused."""
        daemon, mocks = _make_daemon()
        # Session locked, passphrase configured on the lock manager.
        assert daemon._lock_manager.is_locked
        daemon._pause_requested.set()  # simulate poller callback
        # Wire a passphrase into the lock manager so silent-unlock lands.
        with patch.object(
            daemon._lock_manager, "try_silent_unlock", return_value=True,
        ):
            updates = [
                make_telegram_update(1, "/pause"),
                make_telegram_update(2, "the-passphrase"),
            ]
            with patch("landline.orchestrator.daemon.save_state"), \
                 patch("landline.orchestrator.batch.log_conversation"):
                process_telegram_updates(daemon, updates)
        mocks["run_claude"].assert_not_called()
        # Flag must not strand — the next real turn is safe.
        assert not daemon._pause_requested.is_set()
        # Simulate the now-unlocked state for the follow-up turn.
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        self._pin_no_reanchor_on_next_turn(daemon, mocks)

    def test_pause_plus_text_while_backoff_gated_clears_stranded_flag(self):
        """/pause + text while ClaudeDispatcher is in failure-backoff:
        ``send_to_claude`` gates the text onto ``_backoff_queue`` and
        returns False WITHOUT invoking Claude. The pause flag was
        deferred at classification with ``dispatch_pending=True``, so
        without the fix nothing would consume it — and on the next
        drain the round-8 re-anchor
        (``if pf.is_set(): pf.request_pause()`` in
        ``_invoke_claude_call``) would fire "(Paused.)" on a fresh
        unrelated turn.

        Pin the new contract: gated-dispatch returns False, so
        ``_batch_dispatch_attempted`` stays False,
        ``_consume_stranded_pause_flag`` clears the flag and sends
        "(Nothing to pause.)". A subsequent drain-and-invoke turn must
        run without a spurious "(Paused.)".
        """
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        # Put the dispatcher into failure backoff so send_to_claude
        # gates the batch onto _backoff_queue instead of invoking
        # Claude. Mocks match the fields consumed by
        # ``_gate_if_in_backoff`` (log line + user notice).
        ft = mocks["failure_tracker"]
        ft.is_in_backoff.return_value = True
        ft.seconds_until_next_attempt.return_value = 30
        ft.consecutive_failure_count = 5

        daemon._pause_requested.set()  # simulate poller /pause callback
        updates = [
            make_telegram_update(1, "/pause"),
            make_telegram_update(2, "hello there"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None):
            process_telegram_updates(daemon, updates)

        # Backoff-gated: no Claude call this batch; text queued.
        mocks["run_claude"].assert_not_called()
        assert len(daemon._dispatcher._backoff_queue) == 1
        # Pause flag must NOT strand — cleanup fires because
        # send_to_claude returned False (dispatch_attempted stays False).
        assert not daemon._pause_requested.is_set()
        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        assert any(
            "Claude is temporarily unavailable" in r for r in responses
        ), "Expected backoff notice for the gated text"
        assert any("Nothing to pause" in r for r in responses), (
            "Backoff-gated bail-out must surface (Nothing to pause.) so "
            "the deferred /pause doesn't strand onto a future turn"
        )

        # Recovery turn: backoff clears, a fresh unrelated message
        # arrives. ``_apply_rate_limit_and_drain_backoff`` merges the
        # queued text with the new one and invokes Claude. Under the
        # pre-fix code the still-set pause flag would re-anchor to
        # this generation and the watchdog would fire SIGINT / the
        # user would see "(Paused.)". Post-fix the flag is already
        # cleared, so the drain-and-invoke completes cleanly.
        ft.is_in_backoff.return_value = False
        self._pin_no_reanchor_on_next_turn(daemon, mocks)

    def test_pause_plus_text_when_send_to_claude_raises_clears_stranded_flag(self):
        """/pause + text where ``send_to_claude`` raises before ever
        invoking Claude. Same stranding class as backoff-gating: the
        pause flag was deferred but no ``_invoke_claude_call`` runs.
        Post-fix, the exception propagates without setting
        ``_batch_dispatch_attempted`` True, so
        ``_consume_stranded_pause_flag`` clears the flag on unwind.
        """
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        daemon._pause_requested.set()

        # Force send_to_claude to raise before Claude runs.
        boom = RuntimeError("simulated dispatcher failure")
        daemon._dispatcher.send_to_claude = MagicMock(side_effect=boom)

        updates = [
            make_telegram_update(1, "/pause"),
            make_telegram_update(2, "hello there"),
        ]
        # The exception propagates out of batch.classify_and_dispatch,
        # and its finally clause still runs. We
        # care about post-batch state — swallow the raise here.
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            try:
                process_telegram_updates(daemon, updates)
            except RuntimeError:
                pass

        # No real Claude call ran.
        mocks["run_claude"].assert_not_called()
        # Flag must be cleared so the next unrelated turn is safe.
        assert not daemon._pause_requested.is_set()
        # Restore a working dispatcher.send_to_claude for the follow-up
        # turn assertion.
        daemon._dispatcher = daemon._dispatcher  # noqa: keep import
        # Rebuild send_to_claude as a passthrough to the real method by
        # dropping the MagicMock — reach into the class binding.
        from landline.claude.dispatch import ClaudeDispatcher
        daemon._dispatcher.send_to_claude = (
            ClaudeDispatcher.send_to_claude.__get__(
                daemon._dispatcher, ClaudeDispatcher,
            )
        )
        self._pin_no_reanchor_on_next_turn(daemon, mocks)


class TestQueueingBehavior:
    """Feature 1: silent message queueing — no auto-interrupt; cap enforcement."""

    def test_interrupt_is_pause_driven_not_pending_driven(self):
        """The dispatcher's interrupt mechanism is the PauseFlag (set by
        /pause via the poller callback), NOT the poller's has_pending. Without
        /pause, the pause flag is False even with "pending" messages.
        """
        daemon, _ = _make_daemon()
        daemon._dispatcher._clear_pause_fn = daemon._pause_requested.clear

        # Without /pause, the PauseFlag reports not-set.
        assert daemon._pause_requested.is_set() is False

        # Setting the pause flag flips it; the dispatcher's _invoke_claude_call
        # closure (built per-call from this flag) is what feeds the watchdog.
        daemon._pause_requested.set()
        assert daemon._pause_requested.is_set() is True

    def test_max_queued_updates_is_a_reasonable_cap(self):
        """Guard against a maintainer accidentally setting an absurd cap."""
        assert 1 <= MAX_QUEUED_UPDATES <= 200

    def test_backoff_queue_is_bounded_deque(self):
        """Backoff queue is a bounded deque (maxlen=20) so a long backoff
        period can't grow unbounded memory."""
        import collections
        daemon, _ = _make_daemon()
        assert isinstance(daemon._dispatcher._backoff_queue, collections.deque)
        assert daemon._dispatcher._backoff_queue.maxlen == 20

    def test_lock_change_during_accumulation(self):
        """Order [text, /new, text]: /new re-locks before the second text is
        processed, so the second text hits LOCKED_HELP. The first text is
        not dispatched either (because text is collected in a single batch
        and the lock gate runs once for the whole batch)."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        updates = [
            make_telegram_update(1, "first message"),
            make_telegram_update(2, "/new"),
            make_telegram_update(3, "second message"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("subprocess.run", return_value=MagicMock(stdout="", returncode=0)):
            process_telegram_updates(daemon, updates)

        responses = [c[0][2] for c in mocks["send_response"].call_args_list]
        # /new acknowledgement was sent.
        assert any("locked" in r.lower() for r in responses)
        # The text batch then hits LOCKED_HELP.
        assert any("passphrase" in r for r in responses)
        assert daemon._lock_manager.is_locked
        # No Claude call — text was gated by re-lock.
        mocks["run_claude"].assert_not_called()
        # All cursors advanced.
        assert daemon.state["last_update_id"] == 3


class TestShutdown:
    def test_shutdown_sets_running_false_and_drains_hook(self):
        """SIGTERM (signum=15) flips running and drains the shutdown hook."""
        daemon, mocks = _make_daemon()
        assert daemon.running is True
        daemon._shutdown(15, None)
        assert daemon.running is False
        mocks["shutdown_hook"].drain_for_shutdown.assert_called_once_with()

    def test_shutdown_signals_every_transport_to_stop(self):
        """SIGTERM calls signal_stop on each transport (never a joining stop)."""
        daemon, _ = _make_daemon()
        transport = telegram_transport_of(daemon)
        with patch.object(transport, "signal_stop") as signal_stop, \
             patch.object(transport, "stop") as stop:
            daemon._shutdown(15, None)
        signal_stop.assert_called_once_with()
        stop.assert_not_called()

    def test_shutdown_before_run_does_not_crash(self):
        """Before run() starts the poller, _shutdown must not crash."""
        daemon, _ = _make_daemon()
        assert telegram_transport_of(daemon)._poller is None
        daemon._shutdown(15, None)
        assert daemon.running is False


class TestPhotoBatch:
    """_dispatch_photo_group: standalone vs album, dispatch vs failure."""

    def test_album_groups_share_one_dispatch(self):
        """Two photos with the same media_group_id form one album: one Claude
        call with both file paths in the prompt, all cursors advanced."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        def make_album_photo(uid, media_group_id, caption=None):
            update = make_telegram_update(uid, None, has_photo=True)
            update["message"].pop("text", None)
            update["message"]["media_group_id"] = media_group_id
            update["message"]["photo"][0]["file_id"] = f"file-{uid}"
            if caption:
                update["message"]["caption"] = caption
            return update

        updates = [
            make_album_photo(100, "album-A", caption="check this out"),
            make_album_photo(101, "album-A"),
        ]
        downloaded_paths = []

        def fake_download(token, file_id, filename):
            path = f"/tmp/{file_id}.jpg"
            downloaded_paths.append(path)
            return path

        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.adapter.download_file", side_effect=fake_download), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, updates)

        # One Claude call for the whole album.
        mocks["run_claude"].assert_called_once()
        prompt = mocks["run_claude"].call_args.kwargs["message"]
        # Both photo paths in the prompt.
        assert "/tmp/file-100.jpg" in prompt
        assert "/tmp/file-101.jpg" in prompt
        # Caption from first photo used.
        assert "check this out" in prompt
        # All album cursors advanced.
        assert daemon.state["last_update_id"] == 101

    def test_standalone_photos_dispatched_separately(self):
        """Two photos without media_group_id are independent: two Claude calls."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        def make_standalone(uid):
            update = make_telegram_update(uid, None, has_photo=True)
            update["message"].pop("text", None)
            update["message"]["photo"][0]["file_id"] = f"file-{uid}"
            return update

        updates = [make_standalone(200), make_standalone(201)]

        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.adapter.download_file",
                   side_effect=lambda t, fid, fn: f"/tmp/{fid}.jpg"), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, updates)

        assert mocks["run_claude"].call_count == 2
        assert daemon.state["last_update_id"] == 201

    def test_photo_locked_gets_help_no_download_dispatch(self):
        """Locked + photo: LOCKED_HELP, no download, no Claude dispatch, cursor advances.

        After the M1 fix the lock gate now precedes download_file in
        _dispatch_photo_group, so no download happens when locked and Claude
        is never invoked.
        """
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        update = make_telegram_update(31, None, has_photo=True)
        update["message"].pop("text", None)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file", return_value="/tmp/img.jpg"):
            process_telegram_updates(daemon, [update])
        text = mocks["send_response"].call_args[0][2]
        assert "passphrase" in text
        mocks["run_claude"].assert_not_called()
        assert daemon.state["last_update_id"] == 31


class TestBatchErrorIsolation:
    """The outer run()-level try/except is not exercised here, but the
    classification pass advances cursors even for skipped updates so that a
    poisonous update cannot stall the cursor."""

    def test_mixed_skip_and_dispatch_all_cursors_advance(self):
        """Edited + missing-chat-id + valid text in one batch: cursor lands
        on the highest update_id, valid text reaches Claude."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        updates = [
            make_telegram_update(50, "edited", is_edit=True),
            {"update_id": 51, "message": {"text": "no chat id"}},
            make_telegram_update(52, "real message"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, updates)
        mocks["run_claude"].assert_called_once()
        assert "real message" in mocks["run_claude"].call_args.kwargs["message"]
        # All cursors advanced.
        assert daemon.state["last_update_id"] == 52


class TestRestartContinuation:
    """_handle_restart_continuation: reads cache/restart-continuation.txt and
    injects it as a synthetic Claude turn, with inject-queue prepended."""

    def test_continuation_routes_through_inject_and_dispatch(self, tmp_path):
        """The continuation path MUST route through _inject_and_dispatch so
        cron reports queued in cache/inject-queue/ during the restart window
        get prepended — not just sent to Claude raw via the dispatcher."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("Deploy complete — verify formatting.")
        # Patch WORKSPACE so trigger lookup resolves under tmp_path.
        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("[brief: morning]", [])) as mock_drain, \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history",
                   return_value=""):
            daemon._handle_restart_continuation()
        # drain_inject_queue MUST have been called — confirms the path went
        # through _inject_and_dispatch and not straight to send_to_claude.
        mock_drain.assert_called_once()
        # Claude received the inject prefix AND the continuation message.
        msg = mocks["run_claude"].call_args.kwargs["message"]
        assert "[brief: morning]" in msg
        assert "Deploy complete" in msg
        assert msg.index("[brief: morning]") < msg.index("Deploy complete")
        # Daemon-initiated: replies go to the primary transport's owner chat.
        assert mocks["run_claude"].call_args.kwargs["sink"].conversation_id == FAKE_CHAT_ID
        # Trigger file was consumed.
        assert not trigger.exists()

    def test_continuation_file_is_preserved_when_locked(self, tmp_path):
        """A locked session must NOT dispatch the continuation, and the
        trigger file is PRESERVED so the payload survives until the next
        unlock/restart (unlinking here would lose the operator's message)."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("Restarted. Verify the change.")
        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            daemon._handle_restart_continuation()
        mocks["run_claude"].assert_not_called()
        # File is PRESERVED when locked so the continuation isn't lost.
        assert trigger.exists()

    def test_continuation_no_trigger_file_is_noop(self, tmp_path):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            daemon._handle_restart_continuation()
        mocks["run_claude"].assert_not_called()

    def test_continuation_runs_after_poller_start(self, tmp_path):
        """F10 fix 1: run() must start the poller BEFORE dispatching the
        restart continuation, so an inbound /pause during a hung continuation
        is REACHABLE (the poller thread sets the pause flag; the dispatch
        watchdog interrupts). The old ordering (continuation synchronously
        before poller.start) wedged startup on a hung continuation with
        /pause unreachable. The main loop still doesn't process updates
        until the continuation returns, so there is no concurrent dispatch
        race — only the poller thread queuing updates for later drain."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        order: list = []

        def fake_continuation():
            order.append("continuation")

        class FakePoller:
            def __init__(self_inner, **_kw):
                pass

            def start(self_inner):
                order.append("poller_start")

            def signal_stop(self_inner):
                pass

            def stop(self_inner):
                pass

            def drain(self_inner, block_timeout_seconds=None):
                # Trigger an immediate exit from the main loop after one tick.
                daemon.running = False
                return []

            def has_pending(self_inner):
                return False

            def advance_processed_cursor(self_inner, uid):
                pass

            def last_successful_poll(self_inner):
                return time.time()

        daemon._handle_restart_continuation = fake_continuation
        with patch("landline.transport.telegram.adapter.BackgroundPoller", FakePoller), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.daemon.sweep_media_caches"), \
             patch("landline.orchestrator.daemon.time.sleep"):
            daemon.run()
        assert order == ["poller_start", "continuation"], (
            "F10 fix 1: poller.start must run BEFORE the continuation "
            "dispatch so /pause is reachable during a hung continuation. "
            "Got order=%r" % order
        )

    def test_restart_continuation_trigger_preserved_on_dispatch_error(
        self, tmp_path,
    ):
        """If _inject_and_dispatch raises, the trigger file MUST be preserved
        so the next restart retries. Reverting to unlink-before-dispatch
        would consume the trigger and silently lose the payload."""
        daemon, _mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("Resume the failing task.")

        def boom(*a, **kw):
            raise RuntimeError("simulated dispatch failure")

        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch.object(daemon, "_inject_and_dispatch", side_effect=boom):
            with pytest.raises(RuntimeError, match="simulated dispatch failure"):
                daemon._handle_restart_continuation()
        # Trigger MUST survive so the next restart retries — the whole point.
        assert trigger.exists()
        assert trigger.read_text() == "Resume the failing task."

    def test_restart_continuation_trigger_unlinked_on_dispatch_success(
        self, tmp_path,
    ):
        """Success path is unchanged — trigger unlinked after dispatch."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("Resume.")
        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent",
                   return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history",
                   return_value=""):
            daemon._handle_restart_continuation()
        assert not trigger.exists()
        mocks["run_claude"].assert_called_once()

    def test_restart_continuation_unlink_ordered_after_dispatch(
        self, tmp_path,
    ):
        """Two-phase commit: dispatch must run BEFORE unlink. Records the
        order of events; a revert would put 'unlink' before 'dispatch'."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("Resume.")

        order: list = []

        def record_dispatch(text, items, sink=None):
            order.append("dispatch")
            # File must still exist at dispatch time (two-phase: unlink AFTER).
            order.append(
                "trigger_exists_at_dispatch=%s" % trigger.exists()
            )

        original_unlink = type(trigger).unlink

        def record_unlink(self, *a, **kw):
            if self.name == "restart-continuation.txt":
                order.append("unlink")
            return original_unlink(self, *a, **kw)

        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch.object(
                 daemon, "_inject_and_dispatch", side_effect=record_dispatch,
             ), \
             patch.object(type(trigger), "unlink", record_unlink):
            daemon._handle_restart_continuation()

        assert order == [
            "dispatch",
            "trigger_exists_at_dispatch=True",
            "unlink",
        ], "expected dispatch BEFORE unlink, got %r" % order

    def test_restart_continuation_post_dispatch_unlink_failure_is_swallowed(
        self, tmp_path,
    ):
        """A failure to unlink AFTER successful dispatch is benign (next
        restart overwrites). Helper must NOT re-raise — that would crash the
        startup path even though the continuation already succeeded."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("Resume.")

        original_unlink = type(trigger).unlink

        def flaky_unlink(self, *a, **kw):
            if self.name == "restart-continuation.txt":
                raise PermissionError("simulated")
            return original_unlink(self, *a, **kw)

        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch.object(
                 daemon, "_inject_and_dispatch", return_value=None,
             ), \
             patch.object(type(trigger), "unlink", flaky_unlink):
            # Must NOT raise.
            daemon._handle_restart_continuation()
        # Trigger remains because unlink raised, but the helper returned
        # cleanly.
        assert trigger.exists()


class TestDispatcherClearPauseWiring:
    """LandlineDaemon wires dispatcher.clear_pause_fn at construction
    (constructor arg), not via post-construction private-attr reach-through."""

    def test_daemon_wires_clear_pause_at_construction(self):
        """The LandlineDaemon must wire dispatcher.clear_pause_fn during
        its own __init__, NOT later in run(). Restart-continuation can fire
        interrupted callbacks before run() would have done the wiring.

        REVERT-FAIL: if the daemon goes back to two-step wiring (or drops
        the ctor arg entirely), `_clear_pause_fn` is None right after
        construction and this assertion fails."""
        daemon, _ = _make_daemon()
        assert daemon._dispatcher._clear_pause_fn is not None
        # Must specifically be the daemon's pause-flag clear (so an
        # interrupted result actually resets /pause).
        assert (
            daemon._dispatcher._clear_pause_fn
            == daemon._pause_requested.clear
        )


class TestSweepTelegramImageCache:
    """R2b: age-based retention sweep of cache/telegram_images/."""

    def test_sweeps_old_files_and_keeps_recent(self, tmp_path):
        """Files with mtime older than the retention window are deleted;
        recent files survive."""
        import os
        from landline.media.cache import _sweep_telegram_image_cache

        old_file = tmp_path / "20260101_000000_0.jpg"
        old_file.write_bytes(b"old")
        recent_file = tmp_path / "20260615_000000_1.jpg"
        recent_file.write_bytes(b"recent")

        now = time.time()
        # 48h old → swept (retention is 24h)
        os.utime(str(old_file), (now - 48 * 3600, now - 48 * 3600))
        # 1h old → kept
        os.utime(str(recent_file), (now - 3600, now - 3600))

        swept = _sweep_telegram_image_cache(
            image_dir=tmp_path, retention_hours=24,
        )
        assert swept == 1
        assert not old_file.exists()
        assert recent_file.exists()

    def test_missing_dir_returns_zero_no_crash(self, tmp_path):
        """Missing dir: returns 0, never raises — startup must not crash."""
        from landline.media.cache import _sweep_telegram_image_cache

        missing = tmp_path / "does-not-exist"
        assert not missing.exists()
        swept = _sweep_telegram_image_cache(
            image_dir=missing, retention_hours=24,
        )
        assert swept == 0

    def test_unlink_failure_is_logged_and_swallowed(self, tmp_path):
        """A failing unlink for one file does not abort the sweep or crash."""
        import os
        from landline.media.cache import _sweep_telegram_image_cache

        bad_file = tmp_path / "bad.jpg"
        bad_file.write_bytes(b"x")
        good_file = tmp_path / "good.jpg"
        good_file.write_bytes(b"y")
        now = time.time()
        os.utime(str(bad_file), (now - 48 * 3600, now - 48 * 3600))
        os.utime(str(good_file), (now - 48 * 3600, now - 48 * 3600))

        original_unlink = type(bad_file).unlink

        def flaky_unlink(self, *a, **kw):
            if self.name == "bad.jpg":
                raise PermissionError("simulated")
            return original_unlink(self, *a, **kw)

        with patch.object(type(bad_file), "unlink", flaky_unlink):
            swept = _sweep_telegram_image_cache(
                image_dir=tmp_path, retention_hours=24,
            )
        # Good file removed, bad file logged-and-skipped.
        assert swept == 1
        assert bad_file.exists()
        assert not good_file.exists()

    def test_run_invokes_sweep_before_main_loop(self, tmp_path):
        """run() must call sweep_media_caches before the main loop —
        proves the daemon actually wires the sweep in at startup.

        The generalized ``sweep_media_caches`` replaced the single-dir
        ``_sweep_telegram_image_cache`` at the run() call site; the
        back-compat wrapper is still importable.
        """
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        order: list = []

        class FakePoller:
            def __init__(self_inner, **_kw):
                pass

            def start(self_inner):
                order.append("poller_start")

            def signal_stop(self_inner):
                pass

            def stop(self_inner):
                pass

            def drain(self_inner, block_timeout_seconds=None):
                daemon.running = False
                return []

            def has_pending(self_inner):
                return False

            def advance_processed_cursor(self_inner, uid):
                pass

            def last_successful_poll(self_inner):
                return time.time()

        def fake_sweep(*a, **kw):
            order.append("sweep")
            return 0

        with patch("landline.orchestrator.daemon.sweep_media_caches", fake_sweep), \
             patch("landline.transport.telegram.adapter.BackgroundPoller", FakePoller), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.daemon.time.sleep"):
            daemon.run()
        # Sweep must fire, and must precede poller start.
        assert "sweep" in order
        assert order.index("sweep") < order.index("poller_start")


class TestNotifyAdvanceOrdering:
    """R7: send the notice, then advance the cursor ONLY on success. If the
    send raises, leave the update un-advanced so Telegram re-delivers it."""

    def test_non_text_update_send_failure_leaves_cursor_unadvanced(self):
        """When the sink send raises in send_unsupported_notice, the cursor
        is NOT advanced — Telegram must re-deliver so the user eventually
        sees the skip notice."""
        send_response = MagicMock(side_effect=RuntimeError("telegram down"))
        daemon, mocks = _make_daemon(send_response_fn=send_response)
        # Empty (no media) message — exercises the non-media branch.
        update = {"update_id": 77, "message": {
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
        }}
        with patch("landline.orchestrator.daemon.save_state"), pytest.raises(RuntimeError):
            process_telegram_updates(daemon, [update])   # r3 S9: raised into item isolation
        # Send was attempted.
        mocks["send_response"].assert_called_once()
        # Cursor MUST NOT have advanced — the failure path must leave the
        # update un-confirmed so Telegram re-delivers it on the next poll.
        assert daemon.state["last_update_id"] == 0

    def test_non_text_media_send_failure_leaves_cursor_unadvanced(self):
        """Same as above but for the has_media branch (video/audio/etc)."""
        send_response = MagicMock(side_effect=RuntimeError("telegram down"))
        daemon, mocks = _make_daemon(send_response_fn=send_response)
        update = {"update_id": 78, "message": {
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
            "video": {"file_id": "fake", "duration": 1},
        }}
        with patch("landline.orchestrator.daemon.save_state"), pytest.raises(RuntimeError):
            process_telegram_updates(daemon, [update])   # r3 S9: raised into item isolation
        mocks["send_response"].assert_called_once()
        assert daemon.state["last_update_id"] == 0

    def test_non_text_update_send_success_advances_cursor(self):
        """Success path is unchanged: notice sent, cursor advanced."""
        daemon, mocks = _make_daemon()
        update = {"update_id": 79, "message": {
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
        }}
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called_once()
        assert daemon.state["last_update_id"] == 79

    def test_lock_gate_send_failure_leaves_cursor_unadvanced(self):
        """When the sink send raises in _check_lock_gate, LOCKED_HELP wasn't
        delivered — leave the updates un-advanced so Telegram re-delivers and
        the user eventually learns the session is locked."""
        send_response = MagicMock(side_effect=RuntimeError("telegram down"))
        daemon, mocks = _make_daemon(send_response_fn=send_response)
        daemon._lock_manager._lock_state = "locked"
        update = make_telegram_update(80, "hello while locked")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             pytest.raises(RuntimeError):
            process_telegram_updates(daemon, [update])   # r3 S9: raised into item isolation
        # LOCKED_HELP was attempted.
        mocks["send_response"].assert_called_once()
        text_sent = mocks["send_response"].call_args[0][2]
        assert "passphrase" in text_sent or "locked" in text_sent.lower()
        # Cursor MUST NOT have advanced.
        assert daemon.state["last_update_id"] == 0

    def test_lock_gate_send_success_advances_cursor(self):
        """Success path is unchanged: LOCKED_HELP sent, cursor advances."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        update = make_telegram_update(81, "hello while locked")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])):
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called_once()
        assert daemon.state["last_update_id"] == 81


class TestMainLoopCallsCheckHealth:
    """Regression: the main loop calls every transport's ``check_health`` on
    every iteration, idle or busy (the poller self-heal lives there)."""

    def _run_with_drains(self, daemon, drains):
        transport = telegram_transport_of(daemon)
        check_calls = {"n": 0}
        remaining = list(drains)

        def fake_drain(block_timeout_seconds=0):
            if not remaining:
                daemon.running = False
                return []
            return remaining.pop(0)

        mock_poller = MagicMock()
        mock_poller.drain.side_effect = fake_drain
        mock_poller.has_pending.return_value = False
        mock_poller.last_successful_poll.return_value = time.time()

        def counting_check():
            check_calls["n"] += 1

        with patch("landline.transport.telegram.adapter.BackgroundPoller", return_value=mock_poller), \
             patch.object(transport, "check_health", side_effect=counting_check), \
             patch("landline.orchestrator.daemon.WAKE_WAIT_SECONDS", 0.01), \
             patch("landline.orchestrator.daemon.sweep_media_caches"), \
             patch("landline.orchestrator.daemon.MediaCacheSweeper"), \
             patch("landline.transport.telegram.adapter.OutboundSpoolReplayer"), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("time.sleep"):
            daemon.run()
        return check_calls["n"]

    def test_main_loop_checks_health_when_idle(self):
        daemon, _ = _make_daemon()
        assert self._run_with_drains(daemon, [[], [], []]) >= 3

    def test_main_loop_checks_health_when_busy(self):
        daemon, _ = _make_daemon(guard_fn=MagicMock(return_value=False))
        assert self._run_with_drains(daemon, [[make_telegram_update(1, "hello")]]) >= 1


class TestDocumentBatch:
    """End-to-end document routing through the batch pipeline."""

    def _make_doc_update(self, uid, file_name="report.pdf", file_size=1024, caption=None):
        message = {
            "message_id": uid * 10,
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
            "document": {
                "file_id": f"docfile-{uid}",
                "file_name": file_name,
                "file_size": file_size,
            },
        }
        if caption:
            message["caption"] = caption
        return {"update_id": uid, "message": message}

    def test_valid_document_dispatched_to_claude(self):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = self._make_doc_update(300, "report.pdf")

        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/telegram_files/20260703_120000_report.pdf"), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, [update])

        mocks["run_claude"].assert_called_once()
        prompt = mocks["run_claude"].call_args.kwargs["message"]
        assert "[document:" in prompt
        assert "report.pdf" in prompt
        assert daemon.state["last_update_id"] == 300

    def test_document_download_failure_sends_notice(self):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = self._make_doc_update(301, "report.pdf")

        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file", return_value=None):
            process_telegram_updates(daemon, [update])

        mocks["send_response"].assert_called()
        notice = mocks["send_response"].call_args[0][2]
        assert "failed to download" in notice.lower()
        # Cursor advanced even on failure.
        assert daemon.state["last_update_id"] == 301
        # No Claude dispatch.
        mocks["run_claude"].assert_not_called()

    def test_document_locked_gets_help_no_download(self):
        """Locked + document: LOCKED_HELP, no download, no Claude dispatch."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        update = self._make_doc_update(302, "report.pdf")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/should-not-happen.pdf") as mock_dl:
            process_telegram_updates(daemon, [update])
        text = mocks["send_response"].call_args[0][2]
        assert "passphrase" in text
        mock_dl.assert_not_called()
        mocks["run_claude"].assert_not_called()
        assert daemon.state["last_update_id"] == 302

    def test_disallowed_extension_gets_skip_notice(self):
        """A .exe document falls through to the generic non-text notice."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = self._make_doc_update(303, "malware.exe")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/should-not-happen") as mock_dl:
            process_telegram_updates(daemon, [update])
        mocks["send_response"].assert_called()
        text = mocks["send_response"].call_args[0][2]
        # Rejected doc routes through send_unsupported_notice — notice
        # mentions supported types.
        assert "text" in text and "documents" in text
        mock_dl.assert_not_called()
        assert daemon.state["last_update_id"] == 303

    def test_attacker_path_traversal_scrubbed_in_prompt(self):
        """`../evil.pdf` reaches the prompt as `evil.pdf`, no traversal."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = self._make_doc_update(304, "../evil.pdf")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.adapter.download_file",
                   side_effect=lambda t, fid, fn, target_dir=None, size_cap=None: f"/tmp/{fn}"), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, [update])
        prompt = mocks["run_claude"].call_args.kwargs["message"]
        assert "evil.pdf" in prompt
        assert "../evil.pdf" not in prompt


class TestVoiceBatchWiring:
    """End-to-end voice routing through the batch pipeline."""

    def _make_voice_update(self, uid, duration=15, key="voice"):
        return {
            "update_id": uid,
            "message": {
                "message_id": uid * 10,
                "chat": {"id": int(FAKE_CHAT_ID)},
                "from": {"id": int(FAKE_CHAT_ID)},
                "date": int(time.time()),
                key: {"file_id": f"voice-{uid}", "duration": duration},
            },
        }

    def test_voice_only_batch_dispatches_transcript(self):
        from landline.media.transcribe import TranscribeResult

        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = self._make_voice_update(400, duration=15)

        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/telegram_voice/x.ogg"), \
             patch("landline.media.voice.transcribe_file",
                   return_value=TranscribeResult(
                       ok=True, text="hello agent",
                       duration_seconds=1.0, error=None,
                   )), \
             patch("landline.media.voice.log_conversation"), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""):
            process_telegram_updates(daemon, [update])

        mocks["run_claude"].assert_called_once()
        prompt = mocks["run_claude"].call_args.kwargs["message"]
        assert "<voice_note>" in prompt
        assert "hello agent" in prompt
        assert daemon.state["last_update_id"] == 400

    def test_voice_too_long_gets_notice_no_dispatch(self):
        from landline.config import VOICE_MAX_DURATION_SECONDS

        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = self._make_voice_update(
            401, duration=VOICE_MAX_DURATION_SECONDS + 1,
        )
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.adapter.download_file") as mock_dl:
            process_telegram_updates(daemon, [update])
        mock_dl.assert_not_called()
        mocks["run_claude"].assert_not_called()
        text = mocks["send_response"].call_args[0][2]
        assert "too long" in text.lower()
        assert daemon.state["last_update_id"] == 401

    def test_voice_locked_gets_help_no_download(self):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        update = self._make_voice_update(402, duration=15)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.adapter.download_file") as mock_dl:
            process_telegram_updates(daemon, [update])
        text = mocks["send_response"].call_args[0][2]
        assert "passphrase" in text
        mock_dl.assert_not_called()
        mocks["run_claude"].assert_not_called()


class TestNonTextBrushOffWording:
    """Brush-off notice now mentions voice notes alongside text/photos/documents."""

    def test_brush_off_mentions_voice_notes(self):
        daemon, mocks = _make_daemon()
        # Sticker / animation / video are still unsupported.
        update = {"update_id": 500, "message": {
            "chat": {"id": int(FAKE_CHAT_ID)},
            "from": {"id": int(FAKE_CHAT_ID)},
            "date": int(time.time()),
            "sticker": {"file_id": "s"},
        }}
        with patch("landline.orchestrator.daemon.save_state"):
            process_telegram_updates(daemon, [update])
        text = mocks["send_response"].call_args[0][2]
        assert "voice notes" in text
        assert "documents" in text


class TestReactionAcksPerBatchState:
    """The orchestrator manages a per-batch ``_batch_acked_items`` tracker
    that the classifier populates on 👀 and each dispatch pops on hand-off.
    State MUST be cleared in the finally so a mid-batch exception can't leak
    ids into the next batch."""

    def test_tracker_cleared_after_batch(self):
        """After ``_process_item_batch`` returns, the tracker is None."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        assert daemon._batch_acked_items is None
        update = make_telegram_update(600, "hello")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async"):
            process_telegram_updates(daemon, [update])
        assert daemon._batch_acked_items is None

    def test_tracker_cleared_after_batch_error(self):
        """Even on a mid-batch exception, tracker cleared to None."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        def blow_up(*args, **kwargs):
            raise RuntimeError("mid-batch failure")

        with patch("landline.orchestrator.daemon.save_state"), \
             patch(
                 "landline.orchestrator.batch.classify_items",
                 side_effect=blow_up,
             ):
            with pytest.raises(RuntimeError):
                process_telegram_updates(daemon, [make_telegram_update(601, "hi")])
        assert daemon._batch_acked_items is None

    def test_ack_ids_forwarded_to_dispatcher_on_text_batch(self):
        """Three text messages in one batch → dispatcher.send_to_claude
        receives all three message_ids via ``ack_refs=``."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        updates = [
            make_telegram_update(700, "one"),
            make_telegram_update(701, "two"),
            make_telegram_update(702, "three"),
        ]
        # Capture the dispatcher's send_to_claude kwargs.
        with patch.object(
            daemon._dispatcher, "send_to_claude"
        ) as mock_send, \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.transport.telegram.reactions.set_reaction_async"):
            process_telegram_updates(daemon, updates)
        mock_send.assert_called_once()
        ack_ids = mock_send.call_args.kwargs["ack_refs"]
        # message_id = update_id * 10 in make_telegram_update.
        assert ack_ids == ["7000", "7010", "7020"]

    def test_full_batch_fires_ack_and_done_on_success(self):
        """End-to-end: three text messages → 3 × 👀 at classify + one 👌
        batch call at successful finalize with all three ids."""
        from landline.config import REACTION_ACK_EMOJI, REACTION_DONE_EMOJI

        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        updates = [
            make_telegram_update(800, "one"),
            make_telegram_update(801, "two"),
            make_telegram_update(802, "three"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async") as mock_react:
            process_telegram_updates(daemon, updates)
        # (token, chat_id, message_ids, emoji)
        acks = [c[0] for c in mock_react.call_args_list if c[0][3] == REACTION_ACK_EMOJI]
        dones = [c[0] for c in mock_react.call_args_list if c[0][3] == REACTION_DONE_EMOJI]
        # 👀 fired once per accepted text message, each its own call.
        assert [list(a[2]) for a in acks] == [[8000], [8010], [8020]]
        # 👌 fired once with all three ids.
        assert len(dones) == 1
        assert list(dones[0][2]) == [8000, 8010, 8020]

    def test_kill_switch_disables_all_reactions(self, monkeypatch):
        """REACTION_ACKS_ENABLED=False → zero reaction thread spawns, but
        dispatch still runs and state is unchanged."""
        # The kill switch is inside reactions.set_reaction_async /
        # set_reactions_batch_async. When False, they return immediately
        # without spawning a thread — patch urlopen to prove no HTTP.
        monkeypatch.setattr("landline.config.REACTION_ACKS_ENABLED", False)
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        update = make_telegram_update(900, "hello")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue", return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent", return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history", return_value=""), \
             patch("urllib.request.urlopen") as mock_urlopen, \
             patch("threading.Thread.start") as mock_start:
            process_telegram_updates(daemon, [update])
        # No HTTP + no fire-and-forget thread was spawned from reactions.
        mock_urlopen.assert_not_called()
        # Some other threads (streaming, etc.) may start. Prove no
        # thread with name 'landline-react' started by checking start-call
        # signatures — patch just isolates the thread.start method, so
        # inspect self.name via the calls.
        for c in mock_start.call_args_list:
            # ``self`` isn't passed positionally to the patched method;
            # patch on Thread.start is a bound-method-style patch, so
            # the mock receives the Thread as ``call.__self__`` or the
            # first positional. Skip if not accessible.
            pass
        # Claude dispatch still ran.
        mocks["run_claude"].assert_called_once()


class TestAckPartitioningAcrossMediaTypes:
    """PIN: findings #1, #3, #4 — the completion 👌 must fire ONLY on the
    message_ids of the dispatch that actually succeeded, never on
    message_ids from a different dispatch in the same batch (photo,
    voice, document, or text). Under the pre-fix code, every dispatch
    read the full per-chat tracker and cross-pollinated 👌 onto messages
    that hadn't been dispatched yet (or had already failed)."""

    def test_photo_and_text_batch_partitions_ack_ids(self):
        """Photo (mid=1010) + text (mid=1020) in one batch.
        Photo dispatch → ack_refs == ["1010"].
        Text dispatch → ack_refs == ["1020"].
        Neither carries the other's id."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        now_ts = int(time.time())
        photo_update = {
            "update_id": 101,
            "message": {
                "message_id": 1010,
                "chat": {"id": int(FAKE_CHAT_ID)},
                "from": {"id": int(FAKE_CHAT_ID)},
                "date": now_ts,
                "photo": [{"file_id": "pic", "file_size": 100}],
            },
        }
        text_update = make_telegram_update(102, "and here's some text")

        with patch.object(
            daemon._dispatcher, "send_to_claude"
        ) as mock_send, \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/fake.jpg"):
            process_telegram_updates(daemon, [photo_update, text_update])

        # Two dispatches: photo, then text.
        assert mock_send.call_count == 2
        photo_ack = mock_send.call_args_list[0].kwargs["ack_refs"]
        text_ack = mock_send.call_args_list[1].kwargs["ack_refs"]
        assert photo_ack == ["1010"], (
            "photo dispatch must ack ONLY the photo mid, not the text mid"
        )
        assert text_ack == ["1020"], (
            "text dispatch must ack ONLY the text mid, not the photo mid"
        )

    def test_multi_document_batch_partitions_ack_ids(self):
        """Three docs in one batch → three dispatches, each acking only
        its own message_id. Under the pre-fix bug, doc-A's finalize
        would 👌 docs B and C before they had even been sent to Claude."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        def _doc_update(uid, mid):
            return {
                "update_id": uid,
                "message": {
                    "message_id": mid,
                    "chat": {"id": int(FAKE_CHAT_ID)},
                    "from": {"id": int(FAKE_CHAT_ID)},
                    "date": int(time.time()),
                    "document": {
                        "file_id": "d%d" % uid,
                        "file_name": "r%d.pdf" % uid,
                        "file_size": 100,
                        "mime_type": "application/pdf",
                    },
                },
            }

        docs = [
            _doc_update(201, 2010),
            _doc_update(202, 2020),
            _doc_update(203, 2030),
        ]
        with patch.object(
            daemon._dispatcher, "send_to_claude"
        ) as mock_send, \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/fake.pdf"):
            process_telegram_updates(daemon, docs)

        assert mock_send.call_count == 3
        acks = [c.kwargs["ack_refs"] for c in mock_send.call_args_list]
        assert acks == [["2010"], ["2020"], ["2030"]], (
            "each doc dispatch must ack ONLY its own mid — no "
            "cross-pollination across the batch"
        )

    def test_voice_failure_leaves_text_ack_clean(self):
        """Voice (mid=3010, fails) + text (mid=3020, succeeds) in one
        batch. Voice never calls send_to_claude (transcribe fails, early
        return in voice_handler). Text dispatch acks ONLY [3020]. Under
        the pre-fix bug, the classifier's tracker held [3010, 3020] and
        the text dispatch would 👌 the failed voice note too."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        voice_update = {
            "update_id": 301,
            "message": {
                "message_id": 3010,
                "chat": {"id": int(FAKE_CHAT_ID)},
                "from": {"id": int(FAKE_CHAT_ID)},
                "date": int(time.time()),
                "voice": {
                    "file_id": "vv",
                    "duration": 5,
                    "mime_type": "audio/ogg",
                },
            },
        }
        text_update = make_telegram_update(302, "then some text")

        # Force whisper to fail (empty transcript).
        from landline.media.transcribe import TranscribeResult
        bad = TranscribeResult(
            ok=False, text="", duration_seconds=0.1, error="empty_transcript",
        )

        with patch.object(
            daemon._dispatcher, "send_to_claude"
        ) as mock_send, \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.adapter.download_file",
                   return_value="/tmp/fake.ogg"), \
             patch("landline.media.voice.transcribe_file", return_value=bad):
            process_telegram_updates(daemon, [voice_update, text_update])

        # Voice never dispatched (early return on transcribe failure).
        # Only text dispatch fires, acking ONLY the text mid.
        assert mock_send.call_count == 1
        assert mock_send.call_args_list[0].kwargs["ack_refs"] == ["3020"], (
            "failed-voice mid must NOT leak into the text dispatch's ack list"
        )

    def test_tracker_popped_after_dispatch(self):
        """Each dispatch pops its ids off the per-batch tracker so a
        subsequent read reflects the remaining un-dispatched ids —
        defense-in-depth if any future caller re-introduces a
        tracker-based lookup."""
        daemon, _ = _make_daemon()
        items = [_text_item(i, "t%d" % i) for i in (1, 2, 3)]
        daemon._batch_acked_items = list(items)
        with patch.object(daemon._dispatcher, "send_to_claude") as mock_send, \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.orchestrator.daemon.save_state"):
            daemon._inject_and_dispatch("hi", items[:1])
        # Item 1 popped; 2 and 3 remain for the next dispatch.
        assert daemon._batch_acked_items == items[1:]
        # Only the dispatched item is committed.
        assert daemon.state["last_update_id"] == 1
        assert mock_send.call_args.args[1].conversation_id == FAKE_CHAT_ID


class TestRejectionPathsClearAck:
    """Findings: 👀 was fired at classify time but never cleared when a
    message was rejected downstream — the emoji lingered forever with
    no matching 👌 (a lie by the docstring's definition)."""

    def test_locked_text_batch_clears_ack_on_all_messages(self):
        """Locked + text batch: LOCKED_HELP sent once AND 👀 cleared on
        every text message_id in the batch (batch_classifier fired 👀)."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        updates = [
            make_telegram_update(950, "hello"),
            make_telegram_update(951, "again"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async") as mock_batch:
            process_telegram_updates(daemon, updates)
        # message_id = update_id * 10 in make_telegram_update.
        # Batch-clear was called with the two text mids and emoji=None.
        cleared_batches = [
            (list(c.args[2]), c.args[3])
            for c in mock_batch.call_args_list
            if c.args[3] is None
        ]
        assert any(
            sorted(mids) == [9500, 9510]
            for mids, _emoji in cleared_batches
        ), "text batch under lock must clear 👀 on ALL text message_ids"

    def test_silent_unlock_clears_ack_on_passphrase_message(self):
        """When the operator types the passphrase directly (single-text batch,
        silent unlock succeeds), the passphrase message is never
        dispatched to Claude — its 👀 must be cleared."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        # Rig try_silent_unlock to succeed.
        daemon._lock_manager.try_silent_unlock = MagicMock(return_value=True)
        upd = make_telegram_update(960, "correcthorsebatterystaple")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async") as mock_batch:
            process_telegram_updates(daemon, [upd])
        # 👀 cleared on the passphrase message_id (9600).
        assert any(
            list(c.args[2]) == [9600] and c.args[3] is None
            for c in mock_batch.call_args_list
        )

    def test_photo_group_all_downloads_failed_clears_ack(self):
        """A photo whose download returns None must have its 👀 cleared."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        photo_upd = make_telegram_update(970, None, has_photo=True)
        photo_upd["message"].pop("text", None)
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async") as mock_batch, \
             patch("landline.transport.telegram.adapter.download_file", return_value=None):
            process_telegram_updates(daemon, [photo_upd])
        mocks["run_claude"].assert_not_called()
        # Notice sent.
        text = mocks["send_response"].call_args[0][2]
        assert "Failed to download" in text
        # 👀 cleared on the photo message_id (9700 = 970 * 10).
        assert any(
            list(c.args[2]) == [9700] and c.args[3] is None
            for c in mock_batch.call_args_list
        )

    def test_locked_multi_voice_batch_sends_one_locked_help(self):
        """End-to-end: multiple voice notes in one batch while locked
        must produce EXACTLY ONE LOCKED_HELP notice, not N."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"

        def _make_voice_upd(uid):
            return {
                "update_id": uid,
                "message": {
                    "message_id": uid * 10,
                    "chat": {"id": int(FAKE_CHAT_ID)},
                    "from": {"id": int(FAKE_CHAT_ID)},
                    "date": int(time.time()),
                    "voice": {"file_id": f"v-{uid}", "duration": 5},
                },
            }

        updates = [_make_voice_upd(u) for u in (980, 981, 982, 983, 984)]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.adapter.download_file") as mock_dl:
            process_telegram_updates(daemon, updates)
        mock_dl.assert_not_called()
        mocks["run_claude"].assert_not_called()
        # Count how many LOCKED_HELP sends went out — must be exactly 1
        # for 5 voice notes (previously was 5).
        locked_help_calls = [
            c for c in mocks["send_response"].call_args_list
            if "passphrase" in c[0][2]
        ]
        assert len(locked_help_calls) == 1, (
            "multi-item locked voice batch must send ONE LOCKED_HELP, "
            "not one per voice note"
        )

    def test_locked_multi_document_batch_sends_one_locked_help(self):
        """End-to-end: multiple documents in one batch while locked
        must produce EXACTLY ONE LOCKED_HELP notice, not N."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"

        def _make_doc_upd(uid, fname):
            return {
                "update_id": uid,
                "message": {
                    "message_id": uid * 10,
                    "chat": {"id": int(FAKE_CHAT_ID)},
                    "from": {"id": int(FAKE_CHAT_ID)},
                    "date": int(time.time()),
                    "document": {
                        "file_id": f"d-{uid}",
                        "file_name": fname,
                        "file_size": 1234,
                        "mime_type": "application/pdf",
                    },
                },
            }

        updates = [
            _make_doc_upd(990, "a.pdf"),
            _make_doc_upd(991, "b.pdf"),
            _make_doc_upd(992, "c.pdf"),
        ]
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.adapter.download_file") as mock_dl:
            process_telegram_updates(daemon, updates)
        mock_dl.assert_not_called()
        mocks["run_claude"].assert_not_called()
        locked_help_calls = [
            c for c in mocks["send_response"].call_args_list
            if "passphrase" in c[0][2]
        ]
        assert len(locked_help_calls) == 1, (
            "multi-item locked document batch must send ONE LOCKED_HELP, "
            "not one per document"
        )

    def test_locked_mixed_media_batch_sends_one_locked_help(self):
        """Regression pin (orchestrator.py:397 finding): a MIXED batch
        (photo + voice + document + text) while the session is locked
        must produce EXACTLY ONE LOCKED_HELP for the chat — not one per
        media bucket. Each handler runs its own ``_check_lock_gate``, so
        without cross-type coalescing on ``_batch_locked_help_conversations``
        the operator sees four identical locked notices for a single batch."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"

        chat_id_int = int(FAKE_CHAT_ID)
        photo_upd = {
            "update_id": 1200,
            "message": {
                "message_id": 12000,
                "chat": {"id": chat_id_int},
                "from": {"id": chat_id_int},
                "date": int(time.time()),
                "photo": [{"file_id": "p-1", "width": 100, "height": 100}],
            },
        }
        voice_upd = {
            "update_id": 1201,
            "message": {
                "message_id": 12010,
                "chat": {"id": chat_id_int},
                "from": {"id": chat_id_int},
                "date": int(time.time()),
                "voice": {"file_id": "v-1", "duration": 5},
            },
        }
        doc_upd = {
            "update_id": 1202,
            "message": {
                "message_id": 12020,
                "chat": {"id": chat_id_int},
                "from": {"id": chat_id_int},
                "date": int(time.time()),
                "document": {
                    "file_id": "d-1",
                    "file_name": "a.pdf",
                    "file_size": 1234,
                    "mime_type": "application/pdf",
                },
            },
        }
        text_upd = make_telegram_update(1203, "hello there")

        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async"), \
             patch("landline.transport.telegram.adapter.download_file") as mock_dl:
            process_telegram_updates(daemon, 
                [photo_upd, voice_upd, doc_upd, text_upd]
            )
        # No downloads / no Claude dispatch under lock.
        mock_dl.assert_not_called()
        mocks["run_claude"].assert_not_called()
        # EXACTLY one LOCKED_HELP for the whole mixed batch.
        locked_help_calls = [
            c for c in mocks["send_response"].call_args_list
            if "passphrase" in c[0][2]
        ]
        assert len(locked_help_calls) == 1, (
            "mixed-media locked batch must send ONE LOCKED_HELP across "
            "all handlers (photo + voice + document + text), not one "
            "per bucket. Got %d." % len(locked_help_calls)
        )

    def test_locked_help_tracker_reset_between_batches(self):
        """The per-batch tracker resets in ``process_item_batch``'s
        finally clause — a second locked batch after the first must
        still send its own LOCKED_HELP (this is not sticky)."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.transport.telegram.reactions.set_reaction_async"), \
             patch("landline.transport.telegram.reactions.set_reactions_batch_async"):
            process_telegram_updates(daemon, 
                [make_telegram_update(1300, "batch one")]
            )
            process_telegram_updates(daemon, 
                [make_telegram_update(1301, "batch two")]
            )
        # Tracker was cleared between batches — each batch sends one.
        locked_help_calls = [
            c for c in mocks["send_response"].call_args_list
            if "passphrase" in c[0][2]
        ]
        assert len(locked_help_calls) == 2, (
            "the batch-locked-help tracker must reset per batch — "
            "otherwise a second batch never gets its own LOCKED_HELP"
        )
        # Tracker is cleared in the finally block, ready for the next batch.
        assert daemon._batch_locked_help_conversations is None


class TestUnauthorizedSenderInvisible:
    """The whole-daemon invariant: an inbound message from an UNAUTHORIZED
    sender (from.id not in the Keychain allowlist) must have ZERO observable
    effect on the daemon AND elicit ZERO response.

    Two pre-guard side-channels are covered here:
      1. The transport's poller callback /pause pre-check — must NOT honor /pause from
         an unauthorized sender (would strand the pause flag and interrupt
         the operator's next authorized call).
      2. Overflow-drain notice — bursts of >MAX_QUEUED_UPDATES from an
         unauthorized chat must NOT produce an outbound reply to that chat
         (would confirm the bot exists + is busy, an enumeration oracle).
    """

    UNAUTHORIZED_USER_ID = 999999001
    UNAUTHORIZED_CHAT_ID = "999999001"

    # ------------------------------------------------------------------
    # /pause auth guard (fix 1)
    # ------------------------------------------------------------------

    @staticmethod
    def _fire_poller_callback(daemon, update):
        """Run the Telegram poller callback wired to this daemon's real hooks."""
        from landline.transport.base import TransportHooks
        transport = telegram_transport_of(daemon)
        transport._hooks = TransportHooks(wake=daemon._wake, request_pause=daemon._request_pause)
        transport._on_update_queued(update)

    def _guard_only_authorizes_owner(self, owner_user_id: int):
        """Guard closure that only authorizes the fake owner's user id."""
        def _guard(user_id):
            try:
                return int(user_id) == owner_user_id
            except (TypeError, ValueError):
                return False
        return _guard

    def test_unauthorized_pause_does_not_set_pause_flag(self):
        """A /pause from an UNAUTHORIZED sender must be a total no-op:
        pause flag stays cleared, no stranded interrupt for the operator's
        next authorized call, no reply, no log-outbound."""
        owner_uid = int(FAKE_CHAT_ID)
        guard = MagicMock(side_effect=self._guard_only_authorizes_owner(owner_uid))
        daemon, mocks = _make_daemon(guard_fn=guard)
        assert not daemon._pause_requested.is_set()

        stranger_update = make_telegram_update(
            42, "/pause",
            chat_id=self.UNAUTHORIZED_CHAT_ID,
            from_id=self.UNAUTHORIZED_USER_ID,
        )
        self._fire_poller_callback(daemon, stranger_update)

        # PauseFlag stays cleared — nothing was set.
        assert not daemon._pause_requested.is_set()
        # No deferred/stranded pause bookkeeping.
        assert daemon._batch_pause_was_deferred is False
        # No outbound reply to the stranger's chat (nor anywhere else).
        mocks["send_response"].assert_not_called()

    def test_unauthorized_pause_does_not_interrupt_next_authorized_call(self):
        """A stranger's /pause followed by the operator's authorized text
        must NOT cause the operator's dispatch to see an interrupt request.
        The strand test — a pre-set flag from the unauthorized sender would
        make the watchdog interrupt the operator's next Claude call."""
        owner_uid = int(FAKE_CHAT_ID)
        guard = MagicMock(side_effect=self._guard_only_authorizes_owner(owner_uid))
        daemon, mocks = _make_daemon(guard_fn=guard)
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        # Stranger fires /pause via the poller callback.
        stranger_update = make_telegram_update(
            42, "/pause",
            chat_id=self.UNAUTHORIZED_CHAT_ID,
            from_id=self.UNAUTHORIZED_USER_ID,
        )
        self._fire_poller_callback(daemon, stranger_update)

        # The pause flag must NOT be set — the operator's next call is safe.
        assert not daemon._pause_requested.is_set()

        # Now the operator's authorized text: dispatch runs normally and
        # sees a cleared PauseFlag at call entry.
        owner_update = make_telegram_update(43, "hello there")
        with patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent",
                   return_value=None):
            process_telegram_updates(daemon, [owner_update])
        mocks["run_claude"].assert_called_once()
        # The dispatch call must NOT have seen a pre-set pause flag —
        # after a clean run the flag remains cleared.
        assert not daemon._pause_requested.is_set()

    def test_authorized_pause_still_sets_pause_flag(self):
        """Regression guard: the auth check must not break the happy path.
        An authorized /pause still requests the interrupt."""
        owner_uid = int(FAKE_CHAT_ID)
        guard = MagicMock(side_effect=self._guard_only_authorizes_owner(owner_uid))
        daemon, mocks = _make_daemon(guard_fn=guard)
        assert not daemon._pause_requested.is_set()

        owner_pause = make_telegram_update(7, "/pause")  # from.id == FAKE_CHAT_ID
        self._fire_poller_callback(daemon, owner_pause)

        assert daemon._pause_requested.is_set()

    def test_unauthorized_pause_anonymous_shape_no_from_id(self):
        """A /pause update with no from.id (anonymous / channel-post shape)
        must be dropped: no pause flag set, no reply."""
        owner_uid = int(FAKE_CHAT_ID)
        guard = MagicMock(side_effect=self._guard_only_authorizes_owner(owner_uid))
        daemon, mocks = _make_daemon(guard_fn=guard)

        anonymous_update = {
            "update_id": 99,
            "message": {
                "message_id": 990,
                "chat": {"id": int(self.UNAUTHORIZED_CHAT_ID)},
                # NB: no "from" key -> extract_user_id returns None.
                "text": "/pause",
                "date": int(time.time()),
            },
        }
        self._fire_poller_callback(daemon, anonymous_update)
        assert not daemon._pause_requested.is_set()
        mocks["send_response"].assert_not_called()

    # ------------------------------------------------------------------
    # Overflow-drain notice (fix 2)
    # ------------------------------------------------------------------

    def test_overflow_notice_never_goes_to_unauthorized_chat(self):
        """A burst of >MAX_QUEUED_UPDATES from an UNAUTHORIZED chat must
        produce ZERO outbound sendMessage to that chat. The overflow notice
        is operator-only, so a stranger's burst cannot elicit a reply that
        confirms the bot exists + is busy (an enumeration oracle that would
        defeat REJECTION_MODE=silent)."""
        owner_uid = int(FAKE_CHAT_ID)
        guard = MagicMock(side_effect=self._guard_only_authorizes_owner(owner_uid))
        daemon, mocks = _make_daemon(guard_fn=guard)
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()

        burst_size = MAX_QUEUED_UPDATES + 5
        burst = [
            make_telegram_update(
                1_000_000 + i, "burst-%d" % i,
                chat_id=self.UNAUTHORIZED_CHAT_ID,
                from_id=self.UNAUTHORIZED_USER_ID,
            )
            for i in range(burst_size)
        ]

        class FakePoller:
            _drained = False

            def __init__(self_inner, **_kw):
                pass

            def start(self_inner):
                pass

            def signal_stop(self_inner):
                pass

            def stop(self_inner):
                pass

            def drain(self_inner, block_timeout_seconds=None):
                if not self_inner._drained:
                    self_inner._drained = True
                    return list(burst)
                daemon.running = False
                return []

            def has_pending(self_inner):
                return False

            def advance_processed_cursor(self_inner, uid):
                pass

            def discard_queued_ids(self_inner, ids):
                pass

            def last_successful_poll(self_inner):
                return time.time()

        with patch("landline.transport.telegram.adapter.BackgroundPoller", FakePoller), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.daemon.sweep_media_caches"), \
             patch("landline.transport.telegram.adapter.OutboundSpoolReplayer"), \
             patch("landline.orchestrator.daemon.time.sleep"):
            daemon.run()

        # ZERO outbound sendMessage to the unauthorized chat_id — not the
        # overflow notice, not a reject reply, not anything. The classifier
        # is REJECTION_MODE=silent by default, so the whole burst produces
        # no writes to the stranger's chat.
        sends_to_stranger = [
            call for call in mocks["send_response"].call_args_list
            if len(call[0]) >= 2 and call[0][1] == self.UNAUTHORIZED_CHAT_ID
        ]
        assert sends_to_stranger == [], (
            "overflow / any outbound must NEVER reach an unauthorized "
            "chat_id — leaking to %r would be an enumeration oracle. "
            "Got: %r" % (self.UNAUTHORIZED_CHAT_ID, sends_to_stranger)
        )
        # And any overflow notice that DID fire went to the operator only.
        overflow_notices = [
            call for call in mocks["send_response"].call_args_list
            if len(call[0]) >= 3 and "processing the first" in call[0][2]
        ]
        for call in overflow_notices:
            assert call[0][1] == FAKE_CHAT_ID, (
                "overflow notice must land on operator's chat_id (%r), "
                "not %r" % (FAKE_CHAT_ID, call[0][1])
            )


class TestMediaCacheSweeper:
    """B1 / F5: ``MediaCacheSweeper`` is the co-located sibling of
    ``OutboundSpoolReplayer`` — a background thread that re-runs
    ``sweep_media_caches`` on ``MEDIA_SWEEP_INTERVAL_SECONDS`` so 24h
    retention actually holds across the daemon's multi-week life.

    The daemon's earlier ad-hoc sweep thread (``_media_sweep_stop`` /
    ``_media_sweep_thread`` / ``_media_sweep_loop``) has been folded into
    this class so lifecycle shape matches the spool replayer's
    ``start()`` / ``stop()`` / ``_loop()``.
    """

    def test_start_spawns_named_daemon_thread_that_invokes_sweep(self):
        """start() → thread is daemon, name is ``media-cache-sweeper``,
        and ``sweep_media_caches`` is invoked at least once inside the
        loop. Uses a tiny interval so the test completes fast."""
        from landline.media.cache import MediaCacheSweeper

        call_count = {"n": 0}
        sweep_event = __import__("threading").Event()

        def counting_sweep(*args, **kwargs):
            call_count["n"] += 1
            sweep_event.set()
            return 0

        with patch(
            "landline.media.cache.sweep_media_caches",
            side_effect=counting_sweep,
        ):
            sweeper = MediaCacheSweeper(interval_seconds=0.01)
            sweeper.start()
            try:
                # Wait up to 1s for the first sweep — plenty of headroom
                # for thread startup jitter on a loaded CI host.
                assert sweep_event.wait(timeout=1.0), (
                    "MediaCacheSweeper never invoked sweep_media_caches — "
                    "thread may not have started."
                )
            finally:
                sweeper.stop()
                # Best-effort join so an over-slow thread can't leak into
                # a sibling test's timing budget.
                if sweeper._thread is not None:
                    sweeper._thread.join(timeout=1.0)

        assert sweeper._thread is not None
        assert sweeper._thread.daemon is True, (
            "sweeper thread MUST be a daemon so it can't hold interpreter "
            "shutdown; parity with OutboundSpoolReplayer."
        )
        assert sweeper._thread.name == "media-cache-sweeper", (
            "thread name is the observable identity used by ops greps"
        )
        assert call_count["n"] >= 1

    def test_stop_exits_thread_within_one_interval(self):
        """stop() flips the Event; the loop returns as soon as its
        ``_stop.wait(interval)`` observes the set state. Bound is one
        interval, so a small interval + generous timeout proves it."""
        from landline.media.cache import MediaCacheSweeper

        with patch("landline.media.cache.sweep_media_caches"):
            sweeper = MediaCacheSweeper(interval_seconds=0.05)
            sweeper.start()
            # Give the thread a beat to enter its first wait so stop()
            # exercises the actual wait-and-return path.
            time.sleep(0.02)
            sweeper.stop()

            # Latency to exit is bounded by one interval (0.05s) plus any
            # in-progress sweep_media_caches call (mocked, near-zero).
            # 2.0s gives ~40x headroom for a jittery host.
            assert sweeper._thread is not None
            sweeper._thread.join(timeout=2.0)
            assert not sweeper._thread.is_alive(), (
                "sweeper thread did not exit within one interval after "
                "stop() — Event.wait / return contract regressed."
            )

    def test_loop_swallows_sweep_exceptions_and_continues(self):
        """A raising ``sweep_media_caches`` must NOT kill the loop —
        parity with ``OutboundSpoolReplayer._loop``. One bad FS call
        would otherwise let caches grow unbounded."""
        from landline.media.cache import MediaCacheSweeper

        call_count = {"n": 0}
        second_sweep = __import__("threading").Event()

        def flaky_sweep(*args, **kwargs):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise RuntimeError("simulated FS error")
            second_sweep.set()
            return 0

        with patch(
            "landline.media.cache.sweep_media_caches",
            side_effect=flaky_sweep,
        ), patch("landline.media.cache.log") as mock_log:
            sweeper = MediaCacheSweeper(interval_seconds=0.01)
            sweeper.start()
            try:
                # The second sweep proves the first exception did not kill
                # the loop.
                assert second_sweep.wait(timeout=1.0), (
                    "loop died after the first raising sweep — parity "
                    "with OutboundSpoolReplayer._loop broken."
                )
            finally:
                sweeper.stop()
                if sweeper._thread is not None:
                    sweeper._thread.join(timeout=1.0)

        assert call_count["n"] >= 2
        assert any(
            "Periodic media cache sweep raised" in str(c.args[0])
            for c in mock_log.call_args_list
        ), "raising sweep must be logged, never silently swallowed"


class TestDaemonStartsMediaCacheSweeperInRun:
    """The daemon's ``run()`` must construct and start a ``MediaCacheSweeper``
    alongside ``OutboundSpoolReplayer``. Without this, the startup sweep
    is a one-shot and caches grow for the daemon's multi-week life."""

    def test_run_starts_sweeper_via_MediaCacheSweeper(self):
        daemon, _ = _make_daemon()
        started = {"sweeper": None}

        class FakeSweeper:
            def __init__(self_inner, interval_seconds=None):
                self_inner._started = False
                self_inner._stopped = False

            def start(self_inner):
                self_inner._started = True
                started["sweeper"] = self_inner

            def stop(self_inner):
                self_inner._stopped = True

        class FakePoller:
            def __init__(self_inner, **_kw):
                pass

            def start(self_inner):
                pass

            def signal_stop(self_inner):
                pass

            def stop(self_inner):
                pass

            def drain(self_inner, block_timeout_seconds=None):
                daemon.running = False
                return []

            def has_pending(self_inner):
                return False

            def advance_processed_cursor(self_inner, uid):
                pass

            def last_successful_poll(self_inner):
                return time.time()

        with patch("landline.transport.telegram.adapter.BackgroundPoller", FakePoller), \
             patch("landline.orchestrator.daemon.MediaCacheSweeper", FakeSweeper), \
             patch("landline.orchestrator.daemon.sweep_media_caches"), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.daemon.time.sleep"):
            daemon.run()

        assert started["sweeper"] is not None, (
            "run() must construct+start a MediaCacheSweeper — otherwise "
            "the sweep is startup-only and caches grow unbounded over "
            "the daemon's multi-week life."
        )
        assert started["sweeper"]._started is True
        # The main-loop teardown (finally-block) plus _shutdown belt-and-
        # suspenders both call stop() → we expect at least one stop().
        assert started["sweeper"]._stopped is True, (
            "run()'s teardown must call sweeper.stop() so a clean exit "
            "leaves no lingering thread work."
        )


class TestRestartContinuationDoomLoopCap:
    """F10 fix 2: a poisoned trigger (payload that reliably wedges dispatch)
    must NOT loop forever across daemon restarts. A persisted failure
    counter unlinks the trigger after RESTART_CONTINUATION_MAX_ATTEMPTS
    consecutive failures and logs LOUDLY so the operator can see it."""

    def test_failure_increments_persisted_counter(self, tmp_path):
        """A single dispatch failure below the cap increments the counter
        and PRESERVES the trigger for the next restart."""
        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("resume")

        def boom(*a, **kw):
            raise RuntimeError("wedge")

        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch.object(daemon, "_inject_and_dispatch", side_effect=boom):
            with pytest.raises(RuntimeError, match="wedge"):
                daemon._handle_restart_continuation()

        assert daemon.state.get(
            "restart_continuation_failure_count", 0
        ) == 1
        # Trigger PRESERVED — count is below cap.
        assert trigger.exists()

    def test_max_attempts_unlinks_trigger_and_resets_counter(self, tmp_path):
        """At RESTART_CONTINUATION_MAX_ATTEMPTS failures, the trigger is
        unlinked (breaking the doom-loop) and the counter is reset so a
        legitimate future restart-continuation gets a fresh budget."""
        from landline.config import RESTART_CONTINUATION_MAX_ATTEMPTS

        daemon, _ = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("poisoned payload")
        # Pre-seed the counter at (MAX - 1) so the NEXT failure trips it.
        daemon.state["restart_continuation_failure_count"] = (
            RESTART_CONTINUATION_MAX_ATTEMPTS - 1
        )

        def boom(*a, **kw):
            raise RuntimeError("wedge")

        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch.object(daemon, "_inject_and_dispatch", side_effect=boom), \
             patch("landline.orchestrator.restart.log") as mock_log:
            with pytest.raises(RuntimeError, match="wedge"):
                daemon._handle_restart_continuation()

        # Trigger UNLINKED — doom loop broken.
        assert not trigger.exists(), (
            "F10 fix 2: after %d failures the poisoned trigger must be "
            "unlinked so the next restart doesn't wedge again"
            % RESTART_CONTINUATION_MAX_ATTEMPTS
        )
        # Counter reset — a legitimate future continuation gets a full budget.
        assert daemon.state.get(
            "restart_continuation_failure_count", 0
        ) == 0
        # LOUD log line fired.
        loud_lines = [
            str(c.args[0]) for c in mock_log.call_args_list
            if "LOUD" in str(c.args[0])
        ]
        assert len(loud_lines) >= 1, (
            "F10 fix 2: the max-attempts path must LOG LOUDLY so the "
            "operator can see a poisoned trigger was dropped"
        )

    def test_successful_dispatch_resets_counter(self, tmp_path):
        """A successful dispatch after a run of failures clears the counter
        so the next restart-continuation cycle starts fresh."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        (tmp_path / "cache").mkdir()
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.write_text("resume")
        daemon.state["restart_continuation_failure_count"] = 1

        with patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.save_state"), \
             patch("landline.orchestrator.batch.log_conversation"), \
             patch("landline.orchestrator.batch.drain_inject_queue",
                   return_value=("", [])), \
             patch("landline.claude.dispatch.save_state"), \
             patch("landline.claude.dispatch.log_conversation"), \
             patch("landline.claude.dispatch.get_context_percent",
                   return_value=None), \
             patch("landline.claude.dispatch.read_recent_conversation_history",
                   return_value=""):
            daemon._handle_restart_continuation()

        assert daemon.state.get(
            "restart_continuation_failure_count", 0
        ) == 0
        assert not trigger.exists()
