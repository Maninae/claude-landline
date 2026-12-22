"""Security audit round 5 (Landline): one regression test per finding, named after its id.

Each test fails on the audited commit and passes with its fix. Findings:
S14 (outbox never carries lock state; the core's state lands last), S15
(a Telegram skip whose commit was not persisted is retried, not stranded),
nits n36, n37, n39-n43.
"""

import json
import os
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from landline.runtime import notifications
from landline.tests.conftest import make_telegram_update
from landline.tests.test_r3_security_fixes import log_text, raw_events
from landline.tests.test_telegram_adapter import _make_transport
from landline.tests.test_webchat_transport import (
    FakeLockState,
    RecordingHooks,
    make_transport,
    start_without_poll_thread,
)
from landline.tests.webchat_helpers import make_chat_dir, write_spool_file
from landline.transport.webchat import drain_scan, event_log, outbox_store, pending_writes

OUTBOX = "pending-writes.jsonl"


def plant_outbox(chat_dir, lines, mode=0o600):
    path = chat_dir / OUTBOX
    path.write_text("".join(line + "\n" for line in lines))
    os.chmod(str(path), mode)
    return path


def lock_states(chat_dir):
    return [e["meta"]["lock"] for e in raw_events(chat_dir) if "lock" in (e.get("meta") or {})]


def started_transport(chat_dir, lock="locked", hooks=None):
    transport = make_transport(chat_dir, lock_state=FakeLockState(lock))
    start_without_poll_thread(transport, hooks or RecordingHooks())
    assert transport.sink_for("owner").flush()
    return transport


class TestN43NoRealImessage:
    def test_r5_n43_an_unpatched_osascript_send_is_blocked_and_recorded(self, no_real_imessage):
        notifications._do_osascript("test-handle", "would have been a real iMessage")
        assert [argv[0] for argv in no_real_imessage] == ["osascript"]


class TestS14OutboxNeverCarriesLockState:
    def test_r5_s14_lock_notices_are_never_saved(self):
        locked = pending_writes.QueuedEvent(lambda *a, **k: None, "notice",
                                            {"body": None, "meta": {"level": "info", "lock": "unlocked"}})
        assert locked.record() is None

    def test_r5_s14_saved_unlocked_notice_never_overrides_a_locked_core(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        event_log.append_event(chat_dir, "notice", "webchat", meta={"level": "info", "lock": "locked"})
        plant_outbox(chat_dir, [
            json.dumps({"type": "notice", "meta": {"level": "info", "lock": "unlocked"}}),
            json.dumps({"type": "bubble_final", "body": "ZZSAVED", "bubble_id": "abcabcabcabc"}),
        ])
        transport = started_transport(chat_dir, lock="locked")
        assert lock_states(chat_dir)[-1] == "locked"          # the core's state lands last
        assert "ZZSAVED" in [e.get("body") for e in raw_events(chat_dir)]
        transport.stop()


class TestN36PlantedOutbox:
    def test_r5_n36_fifo_outbox_never_blocks_start(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        os.mkfifo(str(chat_dir / OUTBOX), 0o600)
        transport = make_transport(chat_dir, lock_state=FakeLockState("locked"))
        transport._start_poll_thread = lambda: None
        thread = threading.Thread(target=transport.start, args=(RecordingHooks().as_hooks(),), daemon=True)
        thread.start()
        thread.join(3)
        assert not thread.is_alive()

    def test_r5_n36_foreign_types_and_nan_are_never_replayed(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        plant_outbox(chat_dir, [
            json.dumps({"type": "user_msg", "body": "ZZFORGED owner message"}),
            '{"type": "notice", "body": "ZZNAN", "meta": {"x": NaN}}',
            json.dumps({"type": "bubble_final", "body": "ZZVALID"}),
        ])
        transport = started_transport(chat_dir)
        bodies = [e.get("body") for e in raw_events(chat_dir)]
        assert "ZZVALID" in bodies and "ZZFORGED owner message" not in bodies and "ZZNAN" not in bodies
        transport.stop()


    def test_r5_n36_undeletable_replayed_outbox_never_blocks_web_output(self, tmp_path, monkeypatch):
        chat_dir = make_chat_dir(tmp_path)
        plant_outbox(chat_dir, [json.dumps({"type": "bubble_final", "body": "ZZSAVED"})])
        real_save = outbox_store.save_records

        def immutable_outbox(chat_dir_arg, records):
            if not records:
                raise PermissionError(1, "Operation not permitted")   # chflags uchg
            return real_save(chat_dir_arg, records)

        monkeypatch.setattr(outbox_store, "save_records", immutable_outbox)
        transport = started_transport(chat_dir, lock="unlocked")
        transport.sink_for("owner").send_text("ZZAFTER")
        assert transport.sink_for("owner").flush(3)
        assert "ZZAFTER" in [e.get("body") for e in raw_events(chat_dir)]
        transport.stop()


class TestN37UnreadableOutboxIsKept:
    def test_r5_n37_refused_outbox_is_moved_aside_with_one_alert(self, tmp_path, no_quarantine_imessage):
        chat_dir = make_chat_dir(tmp_path)
        plant_outbox(chat_dir, [json.dumps({"type": "bubble_final", "body": "ZZ644"})], mode=0o644)
        transport = started_transport(chat_dir)
        assert "ZZ644" not in [e.get("body") for e in raw_events(chat_dir)]
        kept = [name for name in os.listdir(str(chat_dir)) if name.startswith("pending-writes.unreadable-")]
        assert len(kept) == 1 and "ZZ644" in (chat_dir / kept[0]).read_text()
        assert [subject for subject, _ in no_quarantine_imessage] == ["webchat-outbox-unreadable"]
        transport.stop()

    def test_r5_n37_save_is_capped(self, tmp_path, monkeypatch):
        chat_dir = make_chat_dir(tmp_path)
        monkeypatch.setattr(outbox_store, "MAX_PENDING_FILE_BYTES", 200)
        records = [{"type": "bubble_final", "body": "x" * 60} for _ in range(10)]
        dropped = outbox_store.save_records(chat_dir, records)
        assert dropped > 0
        assert (chat_dir / OUTBOX).stat().st_size <= 200


class TestN39NoticesAreNotLatchedByTheCooldown:
    def test_r5_n39_second_writer_outage_is_told_after_the_cooldown(self, tmp_path):
        from landline.transport.webchat import output_lifecycle
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir)
        now = [1000.0]
        transport._monotonic = lambda: now[0]
        hooks = RecordingHooks()
        start_without_poll_thread(transport, hooks)
        writer = transport.sink_for("owner").writer
        failing = [31.0]
        writer.head_failing_seconds = lambda: failing[0]
        transport._writer_health_tick()                     # outage 1: told
        failing[0] = 0.0
        transport._writer_health_tick()                     # recovered
        now[0] += 120
        failing[0] = 31.0
        transport._writer_health_tick()                     # outage 2 inside the cool-down: held
        now[0] += output_lifecycle.WRITER_STUCK_NOTICE_COOLDOWN_SECONDS
        transport._writer_health_tick()                     # cool-down passed: told
        assert len(hooks.owner_notices) == 2
        transport.stop()

    def test_r5_n39_second_inert_episode_is_told_after_the_cooldown(self, tmp_path):
        from landline.transport.webchat import privacy_lifecycle
        chat_dir = make_chat_dir(tmp_path)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        now = [100.0]
        transport._monotonic = lambda: now[0]
        hooks = RecordingHooks()
        start_without_poll_thread(transport, hooks)
        for _ in range(2):                                   # two episodes a minute apart
            os.chmod(str(chat_dir / "inbound"), 0o755)
            now[0] += 11
            transport.poll_tick()
            os.chmod(str(chat_dir / "inbound"), 0o700)
            now[0] += 3
            transport.poll_tick()
        os.chmod(str(chat_dir / "inbound"), 0o755)           # a third, long episode
        try:
            now[0] += 11
            transport.poll_tick()
            now[0] += privacy_lifecycle.INERT_NOTICE_COOLDOWN_SECONDS
            transport.poll_tick()
        finally:
            os.chmod(str(chat_dir / "inbound"), 0o700)
        assert len(hooks.owner_notices) == 2
        transport.stop()


class TestN40StaleUnlockNoticeOncePerFile:
    def test_r5_n40_undeletable_stale_unlock_gets_one_notice(self, tmp_path, monkeypatch):
        monkeypatch.setattr(drain_scan, "REJECT_RETRY_SECONDS", 0.0)
        chat_dir = make_chat_dir(tmp_path)
        transport = started_transport(chat_dir, lock="unlocked")
        write_spool_file(chat_dir, "unlock0001", kind="unlock", text="pass words",
                         payload_overrides={"received_at": time.time() - 400})
        os.chmod(str(chat_dir / "inbound"), 0o500)
        try:
            for _ in range(5):
                transport.drain()
        finally:
            os.chmod(str(chat_dir / "inbound"), 0o700)
        assert transport.sink_for("owner").flush()
        notices = [e for e in raw_events(chat_dir) if e["type"] == "notice" and e.get("body")]
        assert len(notices) == 1
        transport.stop()


class TestN41LostCountIsOnlyNewEvents:
    def test_r5_n41_older_outbox_is_not_counted_as_lost(self, tmp_path, monkeypatch, no_quarantine_imessage):
        from landline.transport.webchat import output_lifecycle
        monkeypatch.setattr(output_lifecycle, "WRITER_FLUSH_SECONDS", 0.2)
        chat_dir = make_chat_dir(tmp_path)
        plant_outbox(chat_dir, [json.dumps({"type": "bubble_final", "body": "old %d" % i}) for i in range(7)])
        os.chmod(str(chat_dir), 0o755)            # inert for the whole run
        try:
            transport = make_transport(chat_dir)
            start_without_poll_thread(transport, RecordingHooks())
            assert transport.is_inert
            transport.sink_for("owner").send_text("new one")
            transport.stop()
        finally:
            os.chmod(str(chat_dir), 0o700)
        alerts = [body for subject, body in no_quarantine_imessage if subject == "webchat-outbox"]
        assert len(alerts) == 1 and alerts[0].startswith("1 ")
        assert len((chat_dir / OUTBOX).read_text().splitlines()) == 7


class TestN42RaisingPersistChangesNothing:
    def test_r5_n42_persist_that_raises_is_rolled_back(self):
        state = {"last_update_id": 999}
        transport, _ = _make_transport(state=state)
        (item,) = transport.items_from_updates([make_telegram_update(1000, "hi")])

        def raising_persist(state_arg):
            raise MemoryError("boom")

        transport._context.persist_state = raising_persist
        with pytest.raises(MemoryError):
            transport.commit_item(item)
        assert state == {"last_update_id": 999}
        assert transport._cursor.is_outstanding(1000)
        persisted = []
        transport._context.persist_state = lambda s: persisted.append(dict(s))
        transport.commit_item(item)
        assert persisted and persisted[-1]["last_update_id"] == 1000


class TestS15SkipCommitsAreRetried:
    def test_r5_s15_stranger_skip_with_a_failed_persist_is_committed_later(self, no_quarantine_imessage):
        from landline.transport.telegram import skip_commits
        state = {"last_update_id": 999}
        guard = MagicMock(return_value=False)          # every sender is a stranger
        transport, mocks = _make_transport(state=state, guard=guard)
        writable = [False]
        transport._context.persist_state = lambda s: writable[0]
        alerts = []
        now = [0.0]
        transport._pending_skips._clock = lambda: now[0]
        with patch.object(skip_commits, "send_health_alert", lambda subject, body: alerts.append(subject)):
            assert transport.items_from_updates([make_telegram_update(1000, "spam", from_id=555)]) == []
            assert transport.items_from_updates([make_telegram_update(1000, "spam", from_id=555)]) == []
            writable[0] = True
            now[0] += 3
            transport.items_from_updates([])
        assert state["last_update_id"] == 1000
        assert mocks["reject"].call_count == 1          # never re-triaged, never a second reply
        assert alerts == ["telegram-skip-commit"]

    def test_r5_s15_poll_loop_paces_a_page_of_already_queued_updates(self, monkeypatch):
        from landline.transport.telegram import poller as poller_mod
        calls = []

        def same_page(token, offset):
            calls.append(offset)
            return {"ok": True, "result": [make_telegram_update(1000, "x")]}

        monkeypatch.setattr(poller_mod, "_telegram_api_get_updates", same_page)
        poller = poller_mod.BackgroundPoller(token="t", initial_last_processed_update_id=999)
        poller.set_fault_pacing(True)    # r6 S16: paced only in the fault case (skip commits pending)
        poller.start()
        time.sleep(0.5)
        poller.stop(join_timeout=3)
        assert len(calls) <= 3                           # was a hot loop
