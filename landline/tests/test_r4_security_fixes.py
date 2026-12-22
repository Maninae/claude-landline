"""Security audit round 4 (Landline): one regression test per finding, named after its id.

Each test fails on the audited commit and passes with its fix. Findings:
S11 (web output surfaced when stuck, saved across a stop), S12 (Telegram
commits are transactional; /pause never strands its flag), S13 (seed bounded
by spread and count), nits n30-n33, n35.
"""

import json
import os
import stat
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from landline.orchestrator.batch import NOTHING_TO_PAUSE_REPLY
from landline.tests.conftest import make_telegram_update
from landline.tests.fake_transport import make_item
from landline.tests.test_core_without_telegram import _unlock, core  # noqa: F401 (fixture)
from landline.tests.test_r3_security_fixes import HeldLogLock, log_text, raw_events
from landline.tests.test_telegram_adapter import _make_transport
from landline.tests.test_webchat_transport import (
    FakeLockState,
    RecordingHooks,
    make_transport,
    start_without_poll_thread,
)
from landline.tests.webchat_helpers import make_chat_dir, spool_filename, write_spool_file
from landline.transport.base import InboundKind, TransportHooks
from landline.transport.telegram.adapter import SETTLED_AHEAD_STATE_KEY
from landline.transport.webchat import event_log
from landline.transport.webchat.background_writer import OrderedEventWriter
from landline.transport.webchat.sink import is_transient_write_error

OUTBOX = "pending-writes.jsonl"


def failing_append(*args, **kwargs):
    raise PermissionError(13, "EACCES")


class TestS11WebOutputSurvivesAndSurfaces:
    def test_r4_s11_owner_told_once_when_the_log_refuses_writes_30_s(self, tmp_path, monkeypatch):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        now = [100.0]
        transport._monotonic = lambda: now[0]
        hooks = RecordingHooks()
        start_without_poll_thread(transport, hooks)
        sink = transport.sink_for("owner")
        sink.writer._clock = lambda: now[0]
        monkeypatch.setattr(event_log, "append_event", failing_append)
        sink.send_text("the reply that cannot land")
        deadline = time.time() + 5
        while sink.writer.head_failing_seconds() == 0.0 and time.time() < deadline:
            now[0] += 0.001
            time.sleep(0.01)
        now[0] += 31
        transport.poll_tick()
        transport.poll_tick()
        assert [name for name, _ in hooks.owner_notices] == ["webchat"]
        assert "30 seconds" in hooks.owner_notices[0][1]
        sink.writer.stop()

    def test_r4_s11_stop_saves_unlanded_events_and_start_replays_them_first(self, tmp_path, monkeypatch):
        from landline.transport.webchat import output_lifecycle
        monkeypatch.setattr(output_lifecycle, "WRITER_FLUSH_SECONDS", 0.3)
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport, RecordingHooks())
        transport.sink_for("owner").flush()
        before = len(raw_events(chat_dir))
        held = HeldLogLock(chat_dir)
        try:
            sink = transport.sink_for("owner")
            sink.turn_boundary("aaaaaaaaaaaa", True)
            sink.send_text("ZZANSWER queued while the log was locked")
            transport.stop()
        finally:
            held.release()
        outbox = chat_dir / OUTBOX
        assert stat.S_IMODE(os.stat(str(outbox)).st_mode) == 0o600
        saved = [json.loads(line)["type"] for line in outbox.read_text().splitlines()]
        assert saved[:2] == ["turn_start", "bubble_final"]
        restarted = make_transport(chat_dir)
        start_without_poll_thread(restarted, RecordingHooks())
        assert restarted.sink_for("owner").flush()
        events = raw_events(chat_dir)[before:]
        assert [(e["type"], (e.get("meta") or {}).get("reason")) for e in events[:3]] == [
            ("turn_start", None), ("bubble_final", None), ("turn_end", "restart")]
        assert events[1]["body"] == "ZZANSWER queued while the log was locked"
        assert not outbox.exists()
        restarted.stop()

    def test_r4_s11_outbox_save_failure_raises_one_health_alert(self, tmp_path, monkeypatch,
                                                                 no_quarantine_imessage):
        from landline.transport.webchat import output_lifecycle
        monkeypatch.setattr(output_lifecycle, "WRITER_FLUSH_SECONDS", 0.2)
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport, RecordingHooks())
        monkeypatch.setattr(event_log, "append_event", failing_append)
        transport.sink_for("owner").send_text("lost")
        os.chmod(str(chat_dir), 0o755)   # not private: the outbox must not be written there
        try:
            transport.stop()
        finally:
            os.chmod(str(chat_dir), 0o700)
        assert [subject for subject, _ in no_quarantine_imessage] == ["webchat-outbox"]
        assert not (chat_dir / OUTBOX).exists()


class TestS12TransactionalTelegramCommit:
    def test_r4_s12_failed_persist_changes_nothing(self):
        state = {"last_update_id": 40}
        transport, _ = _make_transport(state=state)
        transport._poller = MagicMock()
        first, second = transport.items_from_updates([
            make_telegram_update(41, "text"), make_telegram_update(42, "/doctor x")])
        before = (dict(state), transport._cursor.settled_ahead_ids())
        transport._context.persist_state = lambda s: False
        for _ in range(2):          # the retry must fail the same way (nothing was applied)
            with pytest.raises(OSError):
                transport.commit_item(second)
        assert (dict(state), transport._cursor.settled_ahead_ids()) == before
        transport._poller.advance_processed_cursor.assert_not_called()

    def test_r4_s12_poller_told_only_after_a_persist(self):
        transport, _ = _make_transport(state={"last_update_id": 0})
        transport._poller = MagicMock()
        (item,) = transport.items_from_updates([make_telegram_update(1, "hi")])
        transport._context.persist_state = lambda s: False
        with pytest.raises(OSError):
            transport.commit_item(item)
        transport._poller.advance_processed_cursor.assert_not_called()
        transport._context.persist_state = lambda s: True
        transport.commit_item(item)
        transport._poller.advance_processed_cursor.assert_called_once_with(1)

    def test_r4_s12_idle_pause_replies_and_clears_its_flag_when_the_commit_fails(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        daemon._request_pause("fake")
        real_commit = transport.commit_item
        failures = [1]

        def fail_once(item):
            if failures:
                failures.pop()
                raise OSError(5, "EIO")
            real_commit(item)

        with patch.object(transport, "commit_item", side_effect=fail_once):
            daemon._run_one_batch([make_item(1, kind=InboundKind.PAUSE, text="/pause", ack_ref=None)])
        assert not daemon._pause_requested.is_set()
        assert transport.texts_sent() == [NOTHING_TO_PAUSE_REPLY]
        assert transport.committed_ids() == ["1"]


class TestS13SeedSpreadAndCount:
    def test_r4_s13_fresh_state_keeps_a_far_ahead_seed(self):
        state = {"last_update_id": 0, SETTLED_AHEAD_STATE_KEY: [731204456]}
        transport, _ = _make_transport(state=state)
        items = transport.items_from_updates([make_telegram_update(731204456, "/maple dailies")])
        assert items == []          # committed in an earlier run: a skip, never a second launch

    @pytest.mark.parametrize("seed", [list(range(1000, 1201)), [1000, 11001]])
    def test_r4_s13_too_many_or_too_spread_ids_are_ignored(self, seed):
        transport, _ = _make_transport(state={"last_update_id": 999, SETTLED_AHEAD_STATE_KEY: seed})
        assert transport._cursor.settled_ahead_ids() == []


class TestNits:
    def test_r4_n30_stale_unlock_gets_one_notice(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport, RecordingHooks())
        write_spool_file(chat_dir, "unlock0001", kind="unlock", text="pass words",
                         payload_overrides={"received_at": time.time() - 301})
        assert transport.drain() == []
        assert transport.sink_for("owner").flush()
        notices = [e for e in raw_events(chat_dir) if e["type"] == "notice" and e.get("body")]
        assert len(notices) == 1 and "type the passphrase again" in notices[0]["body"]
        assert "pass words" not in (chat_dir / "events.jsonl").read_text()
        transport.stop()

    def test_r4_n31_inert_transport_deletes_unlock_files(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        write_spool_file(chat_dir, "unlock0001", kind="unlock", text="pass words")
        write_spool_file(chat_dir, "textmsg001", text="keep me")
        os.chmod(str(chat_dir), 0o755)
        try:
            transport = make_transport(chat_dir)
            start_without_poll_thread(transport, RecordingHooks())
            assert transport.is_inert
            names = os.listdir(str(chat_dir / "inbound"))
        finally:
            os.chmod(str(chat_dir), 0o700)
        assert spool_filename("unlock0001") not in names
        assert spool_filename("textmsg001") in names

    def test_r4_n32_finished_item_with_a_commit_that_never_lands_alerts_once(self, core,
                                                                            no_quarantine_imessage):
        from landline.orchestrator import item_isolation
        daemon, transport, _ = core
        _unlock(daemon)
        now = [1000.0]
        daemon._finished_items._clock = lambda: now[0]
        with patch.object(transport, "commit_item", side_effect=OSError(13, "EACCES")):
            daemon._run_one_batch([make_item(1, text="a"), make_item(2, text="b")])
            for _ in range(10):
                now[0] += 61
                item_isolation.retry_due_commits(daemon)
        assert [subject for subject, _ in no_quarantine_imessage] == ["landline-stuck-commit"]

    def test_r4_n33_start_never_waits_for_the_inert_owner_notice(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        os.chmod(str(chat_dir), 0o755)
        sent = threading.Event()

        def slow_notice(name, text):
            time.sleep(1.0)            # a slow Telegram send
            sent.set()

        transport = make_transport(chat_dir)
        transport._start_poll_thread = lambda: None
        try:
            started = time.monotonic()
            transport.start(TransportHooks(wake=lambda: None, request_pause=lambda name: None,
                                           notify_owner=slow_notice))
            assert time.monotonic() - started < 0.9
            assert sent.wait(5)
        finally:
            os.chmod(str(chat_dir), 0o700)

    def test_r4_n35_submit_after_stop_is_refused_and_counts_stay_right(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        writer = OrderedEventWriter("test-writer", is_transient_write_error)
        held = HeldLogLock(chat_dir)
        try:
            for index in range(3):
                writer.submit(lambda index=index: event_log.append_event(
                    chat_dir, "notice", "webchat", body="n%d" % index))
            time.sleep(0.1)
            writer.stop()
            assert writer.pending_count == 3 == len(writer.pending_jobs())
            writer.submit(lambda: None)
            writer.submit(lambda: None)
            assert writer.pending_count == 3
        finally:
            held.release()
        assert log_text(tmp_path).count("chat write refused after stop") == 1
