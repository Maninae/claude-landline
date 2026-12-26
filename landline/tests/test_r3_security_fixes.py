"""Security audit round 3 (Landline): one regression test per finding, named after its id.

Each test fails on the audited commit and passes with its fix. Findings:
S6 (no web write on the caller), S8 (at-least-once web output), S9 (no item
left neither committed nor released), S10 (a finished item never runs twice;
no main-loop sleeps), nits n22-n28, and class-only exception logging.
"""

import fcntl
import json
import os
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from landline.config import LOCKED_HELP, MAX_QUEUED_UPDATES, UNLOCKED_REPLY
from landline.orchestrator import item_isolation
from landline.orchestrator.daemon import DEAD_LETTER_NOTICE
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE, make_telegram_update
from landline.tests.fake_transport import FAKE_OWNER_CONVERSATION, make_item
from landline.tests.test_core_without_telegram import _unlock, core  # noqa: F401 (fixture)
from landline.tests.test_telegram_adapter import _make_transport
from landline.tests.test_webchat_transport import (
    FakeLockState,
    RecordingHooks,
    make_transport,
    start_without_poll_thread,
)
from landline.tests.webchat_helpers import make_chat_dir, spool_filename, write_spool_file
from landline.transport.base import InboundKind, NoticeLevel, StatusKind, StatusLine
from landline.transport.telegram.adapter import SETTLED_AHEAD_STATE_KEY
from landline.transport.webchat import event_log, spool
from landline.transport.webchat.sink import WebChatSink


def log_text(tmp_path):
    path = tmp_path / "daemon.log"
    return path.read_text() if path.exists() else ""


def raw_events(chat_dir):
    """The log as it is on disk right now (no flush of queued writes)."""
    return list(event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME))


def wait_for_events(chat_dir, predicate, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        events = raw_events(chat_dir)
        if predicate(events):
            return events
        time.sleep(0.02)
    raise AssertionError("events never matched")


class HeldLogLock:
    """Another process holding ``events.lock`` (the web app compacting, say)."""

    def __init__(self, chat_dir):
        self._fd = os.open(str(chat_dir / event_log.LOCK_FILENAME), os.O_RDWR | os.O_CREAT, 0o600)
        fcntl.flock(self._fd, fcntl.LOCK_EX)

    def release(self):
        fcntl.flock(self._fd, fcntl.LOCK_UN)
        os.close(self._fd)


class TestS6NoWebWriteOnTheCaller:
    def test_r3_s6_every_sink_write_returns_at_once_while_the_lock_is_held(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        sink = WebChatSink(chat_dir, "owner")
        held = HeldLogLock(chat_dir)
        try:
            started = time.monotonic()
            sink.turn_boundary("aaaaaaaaaaaa", True)
            sink.send_text("reply")
            sink.send_status([StatusLine(StatusKind.TOOL, label="Shell")])
            sink.send_notice("note", NoticeLevel.WARNING)
            sink.publish_lock_state("unlocked")
            sink.turn_boundary("aaaaaaaaaaaa", False)
            assert time.monotonic() - started < 0.3      # nothing waited on events.lock
        finally:
            held.release()
        events = wait_for_events(chat_dir, lambda evs: len(evs) == 6)
        assert [e["type"] for e in events] == [
            "turn_start", "bubble_final", "status", "notice", "notice", "turn_end"]


class TestS8AtLeastOnceWebOutput:
    def test_r3_s8_lock_timeouts_and_os_errors_are_retried_in_order(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        sink = WebChatSink(chat_dir, "owner")
        real_append = event_log.append_event
        failures = [event_log.ChatEventLogLockTimeout("busy"), OSError(5, "EIO"),
                    event_log.ChatEventLogLockTimeout("busy")]

        def flaky_append(*args, **kwargs):
            if failures:
                raise failures.pop(0)
            return real_append(*args, **kwargs)

        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(event_log, "append_event", flaky_append)
            sink.turn_boundary("bbbbbbbbbbbb", True)       # never raises
            sink.send_text("the important reply")
            sink.turn_boundary("bbbbbbbbbbbb", False)
            events = wait_for_events(chat_dir, lambda evs: len(evs) == 3)
        assert [(e["type"], e.get("body")) for e in events] == [
            ("turn_start", None), ("bubble_final", "the important reply"), ("turn_end", None)]
        assert log_text(tmp_path).count("chat write failed (ChatEventLogLockTimeout)") == 1

    def test_r3_s8_open_turns_are_closed_on_every_recovery(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        now = [100.0]
        transport._monotonic = lambda: now[0]
        start_without_poll_thread(transport, RecordingHooks())
        # The start's own open-turn repair is a queued write: let it land first, or it can run
        # after the append below and close the turn with reason "restart" (audit r6 n22).
        assert transport.sink_for("owner").flush(5.0)
        # A turn whose end never landed while the dir was briefly refused.
        event_log.append_event(chat_dir, "turn_start", "webchat", turn_id="cccccccccccc")
        os.chmod(str(chat_dir / "inbound"), 0o755)
        now[0] += 11
        transport.poll_tick()
        assert transport.is_inert
        os.chmod(str(chat_dir / "inbound"), 0o700)
        now[0] += 2.5
        transport.poll_tick()
        events = wait_for_events(chat_dir, lambda evs: any(
            e["type"] == "turn_end" and e.get("turn_id") == "cccccccccccc" for e in evs))
        (end,) = [e for e in events if e["type"] == "turn_end"]
        assert end["meta"] == {"reason": "recovered"}
        transport.stop()

    def test_r3_s8_stop_flushes_queued_writes(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport, RecordingHooks())
        sink = transport.sink_for("owner")
        real_append = event_log.append_event

        def slow_append(*args, **kwargs):
            time.sleep(0.2)
            return real_append(*args, **kwargs)

        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(event_log, "append_event", slow_append)
            sink.ack(["c1"], "done")
            transport.stop()
            assert [e["type"] for e in raw_events(chat_dir)] == ["ack"]   # landed before stop returned


    def test_r3_s8_stop_ends_a_cut_off_turn_and_clears_its_receipt(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport, RecordingHooks())
        sink = transport.sink_for("owner")
        sink.ack(["c1"], "received")
        sink.turn_boundary("dddddddddddd", True)   # SIGTERM arrives mid-turn
        transport.stop()
        events = raw_events(chat_dir)
        assert events[-2]["type"] == "turn_end" and events[-2]["meta"] == {"reason": "restart"}
        assert events[-1]["meta"] == {"client_msg_ids": ["c1"], "state": "cleared"}


class TestS9NeverStranded:
    def test_r3_s9_locked_help_failure_is_retried_then_dead_lettered(self, core):
        daemon, transport, run_claude = core
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        daemon._run_one_batch([make_item(1, text="my old passphrase 2019")])
        assert transport.committed_ids() == ["1"]           # settled, never stranded
        assert daemon._lock_manager._failed_unlock_attempts == 1   # one guess, not three
        run_claude.assert_not_called()

    def test_r3_s9_retry_of_an_unlock_attempt_never_recounts_the_guess(self, core):
        daemon, transport, _ = core
        sink = transport.sink_for(FAKE_OWNER_CONVERSATION)
        real_send = sink.send_text
        failures = [1, 1]

        def fail_twice(markdown):
            if failures:
                failures.pop()
                raise RuntimeError("send failed")
            real_send(markdown)

        sink.send_text = fail_twice
        daemon._run_one_batch([make_item(2, kind=InboundKind.UNLOCK_ATTEMPT, text="wrong words",
                                         ack_ref=None)])
        assert transport.committed_ids() == ["2"]
        assert transport.texts_sent() == [LOCKED_HELP]
        assert daemon._lock_manager._failed_unlock_attempts == 1

    def test_r3_s9_overflow_notice_failure_releases_the_dropped_items(self, core):
        daemon, transport, _ = core
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        items = [make_item(i, text="x") for i in range(MAX_QUEUED_UPDATES + 3)]
        kept = daemon._apply_overflow_cap(items)
        assert len(kept) == MAX_QUEUED_UPDATES
        assert transport.released_ids() == [str(i) for i in range(MAX_QUEUED_UPDATES, MAX_QUEUED_UPDATES + 3)]
        assert transport.committed_ids() == []

    def test_r3_s9_unsupported_notice_failure_is_settled(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        daemon._run_one_batch([make_item(3, kind=InboundKind.UNSUPPORTED, text=None)])
        assert transport.committed_ids() == ["3"]

    def test_r3_s9_archive_notice_failure_raises(self):
        from landline.media import document
        daemon = MagicMock()
        daemon._sink_for_item.return_value.send_text.side_effect = RuntimeError("down")
        with pytest.raises(RuntimeError):
            document._send_notice_and_commit(daemon, make_item(4, text=None), "notice", "ctx")
        daemon._commit_item.assert_not_called()


class TestS10FinishedItemsNeverRunTwice:
    def test_r3_s10_failed_commit_after_a_turn_never_redispatches(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        item = make_item(5, text="transfer the files")
        with patch.object(transport, "commit_item", side_effect=OSError(13, "EACCES")):
            daemon._run_one_batch([item])
            daemon._run_one_batch([item])      # redelivered later in the same process
        assert run_claude.call_count == 1
        assert transport.texts_sent().count(DEAD_LETTER_NOTICE) == 0

    def test_r3_s10_commit_is_retried_by_the_main_loop_with_backoff(self, core):
        daemon, transport, run_claude = core
        _unlock(daemon)
        now = [1000.0]
        daemon._finished_items._clock = lambda: now[0]
        real_commit = transport.commit_item
        failures = [1, 1, 1]

        def flaky_commit(item):
            if failures:
                failures.pop()
                raise OSError(13, "EACCES")
            real_commit(item)

        with patch.object(transport, "commit_item", side_effect=flaky_commit):
            daemon._run_one_batch([make_item(6, text="hi")])   # fails twice: after the turn, then its settle
            item_isolation.retry_due_commits(daemon)       # not due yet: nothing happens
            assert transport.committed_ids() == []
            now[0] += 1.0
            item_isolation.retry_due_commits(daemon)       # fails again, backs off 2 s
            now[0] += 1.0
            item_isolation.retry_due_commits(daemon)
            assert transport.committed_ids() == []
            now[0] += 1.0
            item_isolation.retry_due_commits(daemon)
        assert transport.committed_ids() == ["6"]
        assert run_claude.call_count == 1

    def test_r3_s10_dead_letter_commit_failure_quarantines_with_one_alert(self, core, no_quarantine_imessage):
        daemon, transport, _ = core
        items = [make_item(7, text="x"), make_item(8, text="y")]
        with patch.object(daemon, "_process_item_batch", side_effect=RuntimeError("poison")), \
             patch.object(transport, "commit_item", side_effect=OSError(30, "EROFS")):
            daemon._run_one_batch(items)
            daemon._run_one_batch(items)        # redelivered: never processed again
        assert transport.released_ids() == []
        assert transport.texts_sent().count(DEAD_LETTER_NOTICE) == 2
        assert len(no_quarantine_imessage) == 1

    def test_r3_s10_one_batch_sleeps_at_most_the_cap(self, core, monkeypatch):
        daemon, _, _ = core
        monkeypatch.setattr(item_isolation, "RETRY_BACKOFF_SECONDS", (0.25, 1.0))
        sleeps = []
        monkeypatch.setattr(item_isolation.time, "sleep", sleeps.append)
        with patch.object(daemon, "_process_item_batch", side_effect=RuntimeError("poison")):
            daemon._run_one_batch([make_item(i, text="x") for i in range(10, 15)])
        assert sum(sleeps) <= 1.25


class TestNits:
    @pytest.mark.parametrize("seed", [5, True, "1001", {"1001": 1}, list(range(2000, 4000))])
    def test_r3_n22_malformed_seed_never_crashes_startup(self, seed):
        transport, _ = _make_transport(state={"last_update_id": 999, SETTLED_AHEAD_STATE_KEY: seed})
        assert transport._cursor.settled_ahead_ids() == []

    def test_r3_n22_integral_float_ids_still_skip_their_redelivery(self):
        state = {"last_update_id": 999, SETTLED_AHEAD_STATE_KEY: [1001.0]}
        transport, _ = _make_transport(state=state)
        items = transport.items_from_updates([make_telegram_update(1000, "a"),
                                              make_telegram_update(1001, "/doctor x")])
        assert [item.item_id for item in items] == ["1000"]

    def test_r3_n22_far_ahead_or_unseen_seed_never_jumps_the_cursor(self):
        # (r4 S13 replaced the distance bound with a spread bound: this seed is tight.)
        state = {"last_update_id": 999, SETTLED_AHEAD_STATE_KEY: [1099, 1500]}
        transport, _ = _make_transport(state=state)
        (item,) = transport.items_from_updates([make_telegram_update(1000, "a")])
        transport.commit_item(item)
        assert state["last_update_id"] == 1000      # 1001..1098 may still be in the poller queue
        assert state[SETTLED_AHEAD_STATE_KEY] == [1099, 1500]

    def test_r3_n23_persistent_privacy_errors_go_inert_and_notify(self, tmp_path):
        import errno
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        hooks = RecordingHooks()
        start_without_poll_thread(transport, hooks)
        polls = []
        transport.poll_once = lambda: polls.append(1)
        real_lstat = spool.os.lstat

        def eio_on_inbound(path, *args, **kwargs):
            if str(path).endswith("inbound"):
                raise OSError(errno.EIO, "I/O error")
            return real_lstat(path, *args, **kwargs)

        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(spool.os, "lstat", eio_on_inbound)
            transport._last_privacy_check_at = None
            for _ in range(40):
                transport.poll_tick()
        assert transport.is_inert
        assert len(hooks.owner_notices) == 1
        assert polls == []                                   # no spool listing on unchecked ticks
        assert log_text(tmp_path).count("privacy check could not complete") == 1

    def test_r3_n24_inert_notice_at_most_once_per_ten_minutes(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        now = [100.0]
        transport._monotonic = lambda: now[0]
        hooks = RecordingHooks()
        start_without_poll_thread(transport, hooks)
        for _ in range(3):                                  # three flaps in a minute
            os.chmod(str(chat_dir / "inbound"), 0o755)
            now[0] += 11
            transport.poll_tick()
            os.chmod(str(chat_dir / "inbound"), 0o700)
            now[0] += 3
            transport.poll_tick()
        assert len(hooks.owner_notices) == 1
        transport.stop()

    def test_r3_n25_stale_unlock_file_is_rejected(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        write_spool_file(chat_dir, "unlock0001", kind="unlock", text="pass words",
                         payload_overrides={"received_at": time.time() - 3 * 86400})
        with pytest.raises(spool.SpoolRejected) as rejected:
            spool.read_spool_file(chat_dir / "inbound", spool_filename("unlock0001"))
        assert rejected.value.args[0] == "stale_unlock"

    def test_r3_n26_passphrase_text_with_a_failed_commit_is_never_dispatched(self, core):
        daemon, transport, run_claude = core
        real_commit = transport.commit_item
        failures = [1]

        def fail_once(item):
            if failures:
                failures.pop()
                raise OSError(5, "EIO")
            real_commit(item)

        with patch.object(transport, "commit_item", side_effect=fail_once):
            daemon._run_one_batch([make_item(9, text=FAKE_UNLOCK_PASSPHRASE)])
        run_claude.assert_not_called()
        assert transport.committed_ids() == ["9"]
        assert transport.texts_sent() == [UNLOCKED_REPLY]

    def test_r3_n27_save_state_reports_failure(self, tmp_path, monkeypatch):
        from landline.runtime import state as state_mod
        monkeypatch.setattr(state_mod, "STATE_FILE", tmp_path / "missing-dir" / "state.json")
        (tmp_path / "missing-dir").write_text("a file, not a dir")
        assert state_mod.save_state({"x": 1}) is False

    def test_r3_n27_commit_first_command_refuses_to_run_when_persist_failed(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        telegram, _ = _make_transport(state={"last_update_id": 0})
        telegram._context.persist_state = lambda state: False
        (item,) = telegram.items_from_updates([make_telegram_update(1, "/doctor wifi")])
        with pytest.raises(OSError):
            telegram.commit_item(item)

    def test_r3_n28_undeletable_malformed_file_is_not_rejected_every_loop(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport, RecordingHooks())
        write_spool_file(chat_dir, "broken0001", raw_bytes=b'{"v": 1, "kind": "unl')
        os.chmod(str(chat_dir / "inbound"), 0o500)
        try:
            for _ in range(5):
                assert transport.drain() == []
        finally:
            os.chmod(str(chat_dir / "inbound"), 0o700)
        assert log_text(tmp_path).count("rejected 1 malformed spool file") == 1
        transport.stop()

    def test_r3_logs_carry_the_exception_class_not_its_text(self, core, tmp_path):
        daemon, transport, _ = core
        with patch.object(transport, "drain", side_effect=RuntimeError("secret message text")):
            daemon._drain_all()
        text = log_text(tmp_path)
        assert "drain failed: RuntimeError" in text and "secret message text" not in text
