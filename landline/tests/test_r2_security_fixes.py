"""Security audit round 2 (Landline): one regression test per finding, named after its id.

Web-chat transport and sink fixes (S6, S7) are tested next to their modules
(``test_webchat_sink.py`` / ``test_webchat_transport.py``, ``test_r2_*``).
"""

import time
from unittest.mock import MagicMock, patch

import pytest

from landline.config import MAX_QUEUED_UPDATES, UNLOCKED_REPLY
from landline.orchestrator import item_isolation
from landline.orchestrator.daemon import DEAD_LETTER_NOTICE
from landline.tests.conftest import FAKE_CHAT_ID, FAKE_UNLOCK_PASSPHRASE, make_telegram_update
from landline.tests.fake_transport import FAKE_OWNER_CONVERSATION, make_item
from landline.tests.test_core_without_telegram import _unlock, core  # noqa: F401 (fixture)
from landline.tests.test_telegram_adapter import _make_transport
from landline.transport.base import AckState, InboundKind
from landline.transport.telegram import adapter as adapter_mod
from landline.transport.telegram.adapter import SETTLED_AHEAD_STATE_KEY


class TestS5SettledAheadSurvivesRestart:
    def test_r2_s5_commit_behind_a_held_cursor_is_persisted(self):
        transport, mocks = _make_transport()
        persisted = []
        mocks["context"].persist_state = lambda state: persisted.append(dict(state))
        transport._context.persist_state = mocks["context"].persist_state
        first, second = transport.items_from_updates([
            make_telegram_update(41, "long text"), make_telegram_update(42, "/doctor x"),
        ])
        transport.commit_item(second)          # commit-first command; 41 still outstanding
        assert persisted[-1]["last_update_id"] == 0
        assert persisted[-1][SETTLED_AHEAD_STATE_KEY] == [42]

    def test_r2_s5_redelivered_settled_update_is_skipped_after_restart(self):
        state = {"last_update_id": 40, SETTLED_AHEAD_STATE_KEY: [42]}
        transport, mocks = _make_transport(state=state)    # the "restarted" daemon
        items = transport.items_from_updates([
            make_telegram_update(41, "long text"), make_telegram_update(42, "/doctor x"),
        ])
        assert [item.item_id for item in items] == ["41"]   # the command is never re-run
        transport.commit_item(items[0])
        assert state["last_update_id"] == 42
        assert SETTLED_AHEAD_STATE_KEY not in state

    def test_r2_s5_stale_seed_below_the_cursor_is_ignored(self):
        state = {"last_update_id": 50, SETTLED_AHEAD_STATE_KEY: [42, "x", True]}
        transport, _ = _make_transport(state=state)
        items = transport.items_from_updates([make_telegram_update(51, "hi")])
        assert [item.item_id for item in items] == ["51"]
        assert transport._cursor.settled_ahead_ids() == []


class TestN14CommitRecording:
    def test_r2_n14_failed_commit_is_not_recorded_as_committed(self, core):
        daemon, transport, _ = core
        item = make_item(1, text="x")
        daemon._batch_committed_keys = set()
        with patch.object(transport, "commit_item", side_effect=OSError("disk")):
            with pytest.raises(OSError):
                daemon._commit_item(item)
        assert daemon._batch_committed_keys == set()
        daemon._batch_committed_keys = None

    def test_r2_n14_commit_first_failure_says_the_command_did_not_run(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        item = make_item("d1", kind=InboundKind.COMMAND, text="/doctor secret detail", ack_ref=None)
        with patch("landline.runtime.commands.DOCTOR_SCRIPT", "/bin/echo"), \
             patch("landline.runtime.commands.subprocess.Popen") as popen, \
             patch.object(transport, "commit_item", side_effect=OSError("disk")):
            daemon._run_one_batch([item])
        popen.assert_not_called()
        sent = transport.texts_sent()
        assert sent[0] == "(/doctor did not run: it could not be recorded first. Retrying.)"
        assert all("secret detail" not in text for text in sent)


class TestN15DeadLetterClearsReceipt:
    def test_r2_n15_dead_letter_clears_the_received_ack(self, core):
        daemon, transport, _ = core
        item = make_item(7, text="x")
        with patch.object(daemon, "_process_item_batch", side_effect=RuntimeError("x")):
            daemon._run_one_batch([item])
        assert (["ack-7"], AckState.CLEARED) in transport.acks()
        assert transport.texts_sent() == [DEAD_LETTER_NOTICE]


class TestN16Backoff:
    def test_r2_n16_retries_wait_a_quarter_then_a_full_second(self, core, monkeypatch):
        daemon, transport, _ = core
        monkeypatch.setattr(item_isolation, "RETRY_BACKOFF_SECONDS", (0.25, 1.0))
        sleeps = []
        monkeypatch.setattr(item_isolation.time, "sleep", sleeps.append)
        with patch.object(daemon, "_process_item_batch", side_effect=RuntimeError("x")):
            daemon._run_one_batch([make_item(8, text="x")])
        assert sleeps == [0.25, 1.0]

    def test_r2_n16_shutdown_during_backoff_releases(self, core, monkeypatch):
        daemon, transport, _ = core

        def stop_while_waiting(seconds):
            daemon.running = False

        monkeypatch.setattr(item_isolation.time, "sleep", stop_while_waiting)
        with patch.object(daemon, "_process_item_batch", side_effect=RuntimeError("x")):
            daemon._run_one_batch([make_item(9, text="x")])
        assert transport.released_ids() == ["9"]
        assert transport.committed_ids() == []


class TestN17UnlockCommitsBeforeReply:
    def test_r2_n17_typed_passphrase_commits_before_the_reply(self, core):
        daemon, transport, run_claude = core
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        item = make_item(1, text=FAKE_UNLOCK_PASSPHRASE)
        daemon._run_one_batch([item])
        assert transport.committed_ids() == ["1"]
        run_claude.assert_not_called()          # the passphrase is never dispatched as a message
        events = [event for event, _, _ in transport.events if event in ("commit", "send_text")]
        assert events[0] == "commit"

    def test_r2_n17_unlock_attempt_commits_before_the_reply(self, core):
        daemon, transport, run_claude = core
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        item = make_item(2, kind=InboundKind.UNLOCK_ATTEMPT, text=FAKE_UNLOCK_PASSPHRASE, ack_ref=None)
        daemon._run_one_batch([item])
        assert transport.committed_ids() == ["2"]
        run_claude.assert_not_called()
        events = [event for event, _, _ in transport.events if event in ("commit", "send_text")]
        assert events[:2] == ["commit", "send_text"]
        assert transport.texts_sent()[0] == UNLOCKED_REPLY


class TestN18OverflowCommitsGuarded:
    def test_r2_n18_one_failing_overflow_commit_does_not_stop_the_rest(self, core):
        daemon, transport, _ = core
        real_commit = transport.commit_item

        def commit(item):
            if item.item_id == str(MAX_QUEUED_UPDATES):
                raise OSError("disk")
            real_commit(item)

        items = [make_item(i, text="x") for i in range(MAX_QUEUED_UPDATES + 2)]
        with patch.object(transport, "commit_item", side_effect=commit):
            kept = daemon._apply_overflow_cap(items)
        assert len(kept) == MAX_QUEUED_UPDATES
        assert transport.committed_ids() == [str(MAX_QUEUED_UPDATES + 1)]


class TestN19OwnerChatAsInt:
    def test_r2_n19_owner_chat_compared_as_an_int(self):
        keychain = {"telegram-bot-token": "t", "telegram-chat-id": " %s " % FAKE_CHAT_ID}
        transport, _ = _make_transport(keychain=keychain)
        items = transport.items_from_updates([make_telegram_update(1, "hi")])
        assert [item.item_id for item in items] == ["1"]

    def test_r2_n19_foreign_chat_alerts_once(self):
        transport, _ = _make_transport()
        with patch.object(adapter_mod.notifications, "send_health_alert") as alert:
            transport.items_from_updates([
                make_telegram_update(i, "hi", chat_id="-100777", from_id=int(FAKE_CHAT_ID))
                for i in (1, 2, 3)
            ])
        assert alert.call_count == 1
        assert "hi" not in alert.call_args.kwargs["body"]


class TestN20DrainLogCounts:
    def test_r2_n20_drain_log_counts_kinds(self, tmp_path):
        from landline.tests.test_webchat_transport import make_transport, start_without_poll_thread
        from landline.tests.webchat_helpers import make_chat_dir, write_spool_file
        chat_dir = make_chat_dir(tmp_path)
        for index in range(40):
            write_spool_file(chat_dir, "client%04d" % index, epoch_ms=1797800000000 + index)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport)
        assert len(transport.drain()) == 40
        lines = [line for line in (tmp_path / "daemon.log").read_text().splitlines() if "drained" in line]
        assert lines[-1].endswith("drained 40 item(s): text=40")


class TestN21ExpiryBeforeLockReads:
    def test_r2_n21_expired_session_pause_gets_locked_help(self, core):
        from landline.config import LOCKED_HELP
        daemon, transport, _ = core
        _unlock(daemon)
        daemon._lock_manager._state["unlock_timestamp"] = time.time() - 10 ** 7
        daemon._process_item_batch([make_item(1, kind=InboundKind.PAUSE, text="/pause", ack_ref=None)])
        assert transport.texts_sent() == [LOCKED_HELP]

    def test_r2_n21_expired_session_tries_one_text_as_the_passphrase(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        daemon._lock_manager._state["unlock_timestamp"] = time.time() - 10 ** 7
        daemon._process_item_batch([make_item(1, text=FAKE_UNLOCK_PASSPHRASE)])
        run_claude.assert_not_called()
        assert transport.texts_sent() == [UNLOCKED_REPLY]
