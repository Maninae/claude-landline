"""The core runs with ONLY a ``FakeTransport``: no Telegram module, no Telegram Keychain.

Proves the coordinator, batch pipeline, lock gate, commands, /pause,
overflow cap, batch-error path, acks and the real ``run()`` loop all work
through the ``Transport`` / ``Sink`` contract alone, plus two import-boundary
checks (subprocess ``sys.modules`` and a static grep).
"""

import re
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from landline.claude.dispatch import ClaudeStreamResult
from landline.config import LOCKED_HELP, MAX_QUEUED_UPDATES
from landline.orchestrator import LandlineDaemon
from landline.orchestrator.daemon import DEAD_LETTER_NOTICE
from landline.runtime.batch_classifier import UNSUPPORTED_NOTICE
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE, make_quiet_failure_tracker
from landline.tests.fake_transport import FAKE_OWNER_CONVERSATION, FakeTransport, make_item
from landline.transport.base import AckState, InboundKind, MediaRef

REPO_ROOT = Path(__file__).resolve().parents[2]
OTHER_CONVERSATION = "other-conv"


def _successful_turn(**kwargs):
    result = ClaudeStreamResult()
    result.session_id = "fake-session"
    result.streamed_text = "ok"
    result.final_result = "ok"
    return result


@pytest.fixture
def core():
    """(daemon, transport, run_claude) with dispatcher side effects silenced."""
    transport = FakeTransport()
    run_claude = MagicMock(side_effect=_successful_turn)
    with ExitStack() as stack:
        for target, kwargs in (
            ("landline.orchestrator.daemon.load_state", {"return_value": {"last_update_id": 0}}),
            ("landline.orchestrator.daemon.save_state", {}),
            ("landline.orchestrator.batch.log_conversation", {}),
            ("landline.orchestrator.batch.drain_inject_queue", {"return_value": ("", [])}),
            ("landline.claude.dispatch.save_state", {}),
            ("landline.claude.dispatch.log_conversation", {}),
            ("landline.claude.dispatch.get_context_percent", {"return_value": None}),
            ("landline.claude.dispatch.read_recent_conversation_history", {"return_value": ""}),
            ("signal.signal", {}),
        ):
            stack.enter_context(patch(target, **kwargs))
        daemon = LandlineDaemon(
            run_claude_fn=run_claude,
            shutdown_hook=MagicMock(),
            failure_tracker=make_quiet_failure_tracker(),
            transport_factory=lambda context: [transport],
            primary_transport="fake",
        )
        yield daemon, transport, run_claude


def _unlock(daemon):
    daemon._lock_manager._lock_state = "unlocked"
    daemon._lock_manager._state["unlock_timestamp"] = time.time()


def _photo(item_id, conversation_id=FAKE_OWNER_CONVERSATION):
    return make_item(
        item_id, kind=InboundKind.PHOTO, conversation_id=conversation_id,
        media=(MediaRef(ref="photo-%s" % item_id, source_field="photo", size_bytes=100),),
    )


class TestConstruction:
    def test_no_telegram_keychain_entries_needed(self, core):
        daemon, transport, _ = core
        assert daemon._owner_sink().conversation_key == "fake:" + FAKE_OWNER_CONVERSATION

    def test_unknown_primary_rejected(self):
        with patch("landline.orchestrator.daemon.load_state", return_value={}), \
             patch("signal.signal"), pytest.raises(ValueError):
            LandlineDaemon(MagicMock(), MagicMock(), MagicMock(),
                           transport_factory=lambda c: [FakeTransport()], primary_transport="telegram")

    def test_duplicate_transport_names_rejected(self):
        with patch("landline.orchestrator.daemon.load_state", return_value={}), \
             patch("signal.signal"), pytest.raises(ValueError):
            LandlineDaemon(MagicMock(), MagicMock(), MagicMock(),
                           transport_factory=lambda c: [FakeTransport(), FakeTransport()],
                           primary_transport="fake")


class TestLockGate:
    def test_locked_help_once_per_conversation_then_commit_and_clear(self, core):
        daemon, transport, run_claude = core
        items = [
            make_item(1, text="a"),
            make_item(2, text="b"),
            make_item(3, text="c", conversation_id=OTHER_CONVERSATION),
        ]
        daemon._process_item_batch(items)
        run_claude.assert_not_called()
        assert transport.texts_sent(FAKE_OWNER_CONVERSATION) == [LOCKED_HELP]
        assert transport.texts_sent(OTHER_CONVERSATION) == [LOCKED_HELP]
        assert sorted(transport.committed_ids()) == ["1", "2", "3"]
        # Each conversation's notice goes out BEFORE its items are committed.
        events = [(e, c) for e, c, _ in transport.events if e in ("send_text", "commit")]
        assert events.index(("send_text", FAKE_OWNER_CONVERSATION)) < events.index(("commit", "1"))
        assert (["ack-1", "ack-2"], AckState.CLEARED) in transport.acks()
        assert (["ack-3"], AckState.CLEARED) in transport.acks()

    def test_locked_help_send_failure_raises_and_leaves_items_uncommitted(self, core):
        # r3 S9: raised into item isolation, never left neither committed nor released.
        daemon, transport, _ = core
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        with pytest.raises(RuntimeError):
            daemon._process_item_batch([make_item(1, text="a")])
        assert transport.committed_ids() == []

    def test_mixed_media_batch_gets_one_locked_help(self, core):
        daemon, transport, _ = core
        daemon._process_item_batch([_photo(1), make_item(2, text="hi")])
        assert transport.texts_sent() == [LOCKED_HELP]
        assert sorted(transport.committed_ids()) == ["1", "2"]

    def test_photo_is_never_fetched_while_locked(self, core):
        daemon, transport, run_claude = core
        daemon._process_item_batch([_photo(1)])
        assert transport.fetches() == []
        run_claude.assert_not_called()
        assert transport.committed_ids() == ["1"]

    def test_photo_fetched_only_after_gate_passes(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        daemon._process_item_batch([_photo(1)])
        assert [ref for ref, _ in transport.fetches()] == ["photo-1"]
        assert "/fake/media/file" in run_claude.call_args.kwargs["message"]
        assert transport.committed_ids() == ["1"]


class TestSilentUnlock:
    def test_typed_passphrase_unlocks_without_dispatch(self, core):
        daemon, transport, run_claude = core
        daemon._process_item_batch([make_item(1, text=FAKE_UNLOCK_PASSPHRASE)])
        assert not daemon._lock_manager.is_locked
        run_claude.assert_not_called()
        assert transport.texts_sent() == ["Unlocked. Send a message to begin."]
        assert transport.acks()[-1] == (["ack-1"], AckState.CLEARED)

    def test_unlock_attempt_item_unlocks_and_is_never_logged(self, core, tmp_path):
        daemon, transport, run_claude = core
        item = make_item(1, kind=InboundKind.UNLOCK_ATTEMPT, text=FAKE_UNLOCK_PASSPHRASE, ack_ref=None)
        with patch("landline.orchestrator.batch.log_conversation") as log_conversation:
            daemon._process_item_batch([item])
        assert not daemon._lock_manager.is_locked
        assert transport.texts_sent() == ["Unlocked. Send a message to begin."]
        assert transport.committed_ids() == ["1"]
        run_claude.assert_not_called()
        log_conversation.assert_not_called()
        # The autouse isolate_daemon_log fixture points the daemon log here.
        daemon_log = (tmp_path / "daemon.log").read_text()
        assert "Session unlocked via direct passphrase" in daemon_log
        assert FAKE_UNLOCK_PASSPHRASE not in daemon_log

    def test_wrong_unlock_attempt_gets_locked_help(self, core):
        daemon, transport, _ = core
        item = make_item(1, kind=InboundKind.UNLOCK_ATTEMPT, text="wrong words", ack_ref=None)
        daemon._process_item_batch([item])
        assert daemon._lock_manager.is_locked
        assert transport.texts_sent() == [LOCKED_HELP]
        assert transport.committed_ids() == ["1"]


class TestLockStateHook:
    def test_context_hook_reports_lock_state_after_expiry(self, core):
        daemon, _, _ = core
        captured = {}
        with patch("landline.orchestrator.daemon.load_state", return_value={}), patch("signal.signal"):
            LandlineDaemon(MagicMock(), MagicMock(), make_quiet_failure_tracker(),
                           transport_factory=lambda c: captured.setdefault("ctx", c) and [FakeTransport()],
                           primary_transport="fake")
        assert captured["ctx"].lock_state() == "locked"
        assert daemon._observed_lock_state() == "locked"
        _unlock(daemon)
        assert daemon._observed_lock_state() == "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = 1.0  # long expired
        assert daemon._observed_lock_state() == "locked"


class TestDispatch:
    def test_text_reaches_claude_with_the_fake_sink(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        daemon._process_item_batch([make_item(1, text="hello core")])
        kwargs = run_claude.call_args.kwargs
        assert "hello core" in kwargs["message"]
        assert kwargs["sink"] is transport.sink_for(FAKE_OWNER_CONVERSATION)
        assert transport.committed_ids() == ["1"]

    def test_received_then_done_acks(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        daemon._process_item_batch([make_item(1, text="a"), make_item(2, text="b")])
        assert transport.acks() == [
            (["ack-1"], AckState.RECEIVED),
            (["ack-2"], AckState.RECEIVED),
            (["ack-1", "ack-2"], AckState.DONE),
        ]

    def test_two_texts_coalesce_into_one_turn(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        daemon._process_item_batch([make_item(1, text="first"), make_item(2, text="second")])
        run_claude.assert_called_once()
        message = run_claude.call_args.kwargs["message"]
        assert "[message 1]" in message and "[message 2]" in message
        assert message.index("first") < message.index("second")

    def test_each_conversation_gets_its_own_turn(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        daemon._process_item_batch([
            make_item(1, text="mine"), make_item(2, text="theirs", conversation_id=OTHER_CONVERSATION),
        ])
        sinks = [c.kwargs["sink"].conversation_id for c in run_claude.call_args_list]
        assert sinks == [FAKE_OWNER_CONVERSATION, OTHER_CONVERSATION]

    def test_command_reply_goes_to_its_conversation(self, core):
        daemon, transport, run_claude = core
        daemon._process_item_batch([make_item(1, kind=InboundKind.COMMAND, text="/bogus", ack_ref=None)])
        assert transport.texts_sent()[0].startswith("Unknown command: /bogus")
        assert transport.committed_ids() == ["1"]
        assert transport.acks() == []
        run_claude.assert_not_called()

    def test_unsupported_notice_then_commit(self, core):
        daemon, transport, _ = core
        daemon._process_item_batch([make_item(1, kind=InboundKind.UNSUPPORTED)])
        assert transport.texts_sent() == [UNSUPPORTED_NOTICE]
        assert transport.committed_ids() == ["1"]


class TestPause:
    def test_request_pause_hook_sets_flag(self, core):
        daemon, _, _ = core
        daemon._request_pause("fake")
        assert daemon._pause_requested.is_set()

    def test_idle_pause_says_nothing_to_pause_and_clears(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        daemon._request_pause("fake")
        daemon._process_item_batch([make_item(1, kind=InboundKind.PAUSE, text="/pause", ack_ref=None)])
        assert transport.texts_sent() == ["(Nothing to pause.)"]
        assert not daemon._pause_requested.is_set()
        assert transport.committed_ids() == ["1"]

    def test_pause_with_text_is_deferred_until_after_dispatch(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        daemon._request_pause("fake")
        daemon._process_item_batch([
            make_item(1, kind=InboundKind.PAUSE, text="/pause", ack_ref=None),
            make_item(2, text="work"),
        ])
        run_claude.assert_called_once()
        assert "(Nothing to pause.)" not in transport.texts_sent()
        # Text commits on dispatch; the deferred /pause commits after it.
        assert transport.committed_ids() == ["2", "1"]
        assert daemon._pause_requested.is_set()

    def test_stranded_pause_cleared_when_no_call_ran(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        transport.fetch_result = None  # every photo fetch fails: no Claude call
        daemon._request_pause("fake")
        daemon._process_item_batch([
            make_item(1, kind=InboundKind.PAUSE, text="/pause", ack_ref=None), _photo(2),
        ])
        run_claude.assert_not_called()
        assert not daemon._pause_requested.is_set()
        assert transport.texts_sent()[-1] == "(Nothing to pause.)"


class TestMainLoopPaths:
    def test_overflow_notice_to_owner_then_dropped_items_commit(self, core):
        daemon, transport, _ = core
        items = [make_item(i, kind=InboundKind.COMMAND, text="/bogus", conversation_id=OTHER_CONVERSATION)
                 for i in range(MAX_QUEUED_UPDATES + 2)]
        kept = daemon._apply_overflow_cap(items)
        assert kept == items[:MAX_QUEUED_UPDATES]
        assert transport.events[0] == (
            "send_text", FAKE_OWNER_CONVERSATION,
            "(Received %d messages while busy — processing the first %d, dropped 2.)"
            % (MAX_QUEUED_UPDATES + 2, MAX_QUEUED_UPDATES),
        )
        assert transport.committed_ids() == [str(MAX_QUEUED_UPDATES), str(MAX_QUEUED_UPDATES + 1)]

    def test_overflow_notice_failure_commits_nothing(self, core):
        daemon, transport, _ = core
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        daemon._apply_overflow_cap([make_item(i, text="x") for i in range(MAX_QUEUED_UPDATES + 1)])
        assert transport.committed_ids() == []

    def test_r1_b1_batch_error_settles_items_in_order_and_dead_letters_the_poison_one(self, core):
        daemon, transport, _ = core
        items = [make_item(i, text="t", conversation_id=OTHER_CONVERSATION) for i in (1, 2, 3)]
        solo_attempts = []

        def poison_is_item_2(batch_items):
            ids = [item.item_id for item in batch_items]
            if len(ids) == 1:
                solo_attempts.append(ids[0])
            if "1" in ids:
                daemon._commit_item(batch_items[ids.index("1")])
            if "2" in ids:
                raise RuntimeError("secret text must not reach the log")
            for item in batch_items:
                daemon._commit_item(item)

        with patch.object(daemon, "_process_item_batch", side_effect=poison_is_item_2):
            daemon._run_one_batch(items)
        # 2 is retried alone 3 times and dead-lettered BEFORE 3 runs; nothing is released.
        assert solo_attempts == ["2", "2", "2", "3"]
        assert transport.committed_ids() == ["1", "2", "3"]
        assert transport.released_ids() == []
        # One notice, to the poison item's OWN conversation, not the owner's.
        assert transport.texts_sent(OTHER_CONVERSATION) == [DEAD_LETTER_NOTICE]
        assert transport.texts_sent(FAKE_OWNER_CONVERSATION) == []
        assert daemon._batch_committed_keys is None

    def test_r1_b1_single_item_gets_three_attempts_in_total(self, core):
        daemon, transport, _ = core
        item = make_item(5, text="t")
        with patch.object(daemon, "_process_item_batch", side_effect=RuntimeError("x")) as process:
            daemon._run_one_batch([item])
        assert process.call_count == 3
        assert transport.committed_ids() == ["5"]
        assert transport.texts_sent() == [DEAD_LETTER_NOTICE]

    def test_r1_b1_transient_failure_succeeds_on_retry(self, core):
        daemon, transport, _ = core
        item = make_item(5, text="t")
        calls = {"count": 0}

        def fail_once(batch_items):
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("transient")
            daemon._commit_item(batch_items[0])

        with patch.object(daemon, "_process_item_batch", side_effect=fail_once):
            daemon._run_one_batch([item])
        assert calls["count"] == 2
        assert transport.committed_ids() == ["5"]
        assert transport.texts_sent() == []

    def test_r1_b1_shutdown_mid_settle_releases_the_rest(self, core):
        daemon, transport, _ = core
        items = [make_item(i, text="t") for i in (1, 2)]

        def stop_on_first_solo(batch_items):
            if len(batch_items) == 1:
                daemon.running = False
            raise RuntimeError("x")

        with patch.object(daemon, "_process_item_batch", side_effect=stop_on_first_solo):
            daemon._run_one_batch(items)
        assert transport.committed_ids() == []
        assert transport.released_ids() == ["1", "2"]


class TestRealRunLoop:
    def test_run_loop_driven_by_wake_hook(self, core, tmp_path):
        daemon, transport, run_claude = core
        _unlock(daemon)
        with patch("landline.orchestrator.daemon.STARTUP_DELAY", 0), \
             patch("landline.orchestrator.daemon.sweep_media_caches"), \
             patch("landline.orchestrator.daemon.MediaCacheSweeper"), \
             patch("landline.orchestrator.restart.WORKSPACE", tmp_path), \
             patch("landline.orchestrator.daemon.WAKE_WAIT_SECONDS", 30.0):
            run_thread = threading.Thread(target=daemon.run, daemon=True)
            run_thread.start()
            deadline = time.time() + 5
            while not transport.started and time.time() < deadline:
                time.sleep(0.01)
            assert transport.started
            # The 30 s idle wait means only the wake hook can get this processed in time.
            transport.deliver(make_item(1, text="via the loop"))
            while transport.committed_ids() != ["1"] and time.time() < deadline:
                time.sleep(0.01)
            daemon._shutdown(15, None)
            run_thread.join(timeout=5)
        assert not run_thread.is_alive()
        assert transport.committed_ids() == ["1"]
        assert "via the loop" in run_claude.call_args.kwargs["message"]
        assert transport.health_checks >= 1
        assert transport.stop_signaled and transport.stopped


class TestImportBoundary:
    def test_core_imports_pull_in_no_telegram_module(self):
        probe = (
            "import sys\n"
            "import landline.orchestrator.daemon, landline.claude, "
            "landline.runtime.batch_classifier, landline.media.photo\n"
            "bad = sorted(m for m in sys.modules if m.startswith('landline.transport.telegram'))\n"
            "print(','.join(bad))\n"
        )
        output = subprocess.run(
            [sys.executable, "-c", probe], cwd=str(REPO_ROOT),
            capture_output=True, text=True, timeout=60, check=True,
        ).stdout.strip()
        assert output == ""

    def test_no_telegram_import_outside_its_package(self):
        allowed = {
            Path("landline/transport/registry.py"),
            Path("landline/telegram_fmt.py"),
        }
        import_pattern = re.compile(
            r"^\s*(from\s+landline\.transport\.telegram\b|import\s+landline\.transport\.telegram\b"
            r"|from\s+landline\.transport\s+import\s+.*\btelegram\b)",
            re.MULTILINE,
        )
        offenders = []
        for path in sorted((REPO_ROOT / "landline").rglob("*.py")):
            relative = path.relative_to(REPO_ROOT)
            if relative.parts[:3] == ("landline", "transport", "telegram"):
                continue
            if relative.parts[:2] == ("landline", "tests") or relative in allowed:
                continue
            if import_pattern.search(path.read_text(encoding="utf-8")):
                offenders.append(str(relative))
        assert offenders == []


    def test_core_imports_pull_in_no_webchat_module(self):
        probe = (
            "import sys\n"
            "import landline.orchestrator.daemon, landline.claude, "
            "landline.runtime.batch_classifier, landline.media.photo\n"
            "bad = sorted(m for m in sys.modules if m.startswith('landline.transport.webchat'))\n"
            "print(','.join(bad))\n"
        )
        output = subprocess.run(
            [sys.executable, "-c", probe], cwd=str(REPO_ROOT),
            capture_output=True, text=True, timeout=60, check=True,
        ).stdout.strip()
        assert output == ""

    def test_no_webchat_import_outside_its_package(self):
        import_pattern = re.compile(
            r"^\s*(from\s+landline\.transport\.webchat\b|import\s+landline\.transport\.webchat\b"
            r"|from\s+landline\.transport\s+import\s+.*\bwebchat\b)",
            re.MULTILINE,
        )
        offenders = []
        for path in sorted((REPO_ROOT / "landline").rglob("*.py")):
            relative = path.relative_to(REPO_ROOT)
            if relative.parts[:3] == ("landline", "transport", "webchat"):
                continue
            if relative.parts[:2] == ("landline", "tests") or relative == Path("landline/transport/registry.py"):
                continue
            if import_pattern.search(path.read_text(encoding="utf-8")):
                offenders.append(str(relative))
        assert offenders == []


class TestTransportFailuresAreContained:
    def test_drain_raise_is_logged_and_other_transports_still_drain(self, core):
        daemon, transport, _ = core
        broken = MagicMock()
        broken.name = "broken"
        broken.drain.side_effect = RuntimeError("boom")
        broken.check_health.side_effect = RuntimeError("boom")
        daemon._transports = {"broken": broken, transport.name: transport}
        transport.deliver(make_item(1, text="hi"))
        daemon._check_transport_health()
        assert [item.item_id for item in daemon._drain_all()] == ["1"]
