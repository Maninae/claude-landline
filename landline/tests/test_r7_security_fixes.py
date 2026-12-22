"""Security audit round 7 (Landline): one regression test per finding, named after its id.

Each test fails on the audited commit and passes with its fix. Findings:
S17 (short term: alert the owner when a message flood hides Telegram /pause
mid-turn), nits n49, n51-n55. Modules added in this round are imported
inside the tests so the audited commit reports failures, not one collection error.
"""

import json
import os
import re
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

from landline.tests.conftest import make_telegram_update
from landline.tests.test_r3_security_fixes import raw_events
from landline.tests.test_telegram_adapter import _make_transport
from landline.tests.test_webchat_transport import FakeLockState, RecordingHooks, make_transport, start_without_poll_thread
from landline.tests.webchat_helpers import make_chat_dir

OUTBOX = "pending-writes.jsonl"
REPO_ROOT = Path(__file__).resolve().parents[2]


class TestS17FloodHidesPauseAlert:
    def test_r7_s17_full_stale_page_mid_turn_alerts_once_per_incident(self, monkeypatch):
        from landline.transport.telegram import flood_alert, poller as poller_mod
        page = [make_telegram_update(update_id, "hello bot", from_id=555000111) for update_id in range(1000, 1100)]
        calls = []

        def stale_page(token, offset):
            calls.append(offset)
            time.sleep(0.02)
            return {"ok": True, "result": page}   # offset held by the running turn's update

        monkeypatch.setattr(poller_mod, "_telegram_api_get_updates", stale_page)
        alerts = []
        monkeypatch.setattr(flood_alert, "send_health_alert", lambda subject, body: alerts.append((subject, body)))
        transport, _ = _make_transport(state={"last_update_id": 999})
        poller = transport._make_poller(initial_last_processed_update_id=999)
        poller.start()
        time.sleep(2.5)                                  # several paced pages with nothing new
        poller.stop(join_timeout=3)
        assert len(calls) >= 2
        assert [subject for subject, _ in alerts] == ["telegram-pause-blocked"]
        assert "web chat Stop" in alerts[0][1]

    def test_r7_s17_a_new_incident_inside_the_cooldown_is_held_then_sent(self, monkeypatch):
        from landline.transport.telegram import flood_alert
        now = [0.0]
        alerts = []
        monkeypatch.setattr(flood_alert, "send_health_alert", lambda subject, body: alerts.append(now[0]))
        alert = flood_alert.FloodAlert(clock=lambda: now[0])
        alert.observe(True)
        alert.observe(True)
        alert.observe(False)                             # incident over
        now[0] = 60.0
        alert.observe(True)                              # second incident, inside the cool-down
        now[0] = 61.0 + flood_alert.FLOOD_ALERT_COOLDOWN_SECONDS
        alert.observe(True)
        assert alerts == [0.0, 61.0 + flood_alert.FLOOD_ALERT_COOLDOWN_SECONDS]


class TestN49FailingItemCommitPaces:
    def test_r7_n49_a_failing_item_commit_sets_the_pacing_hint(self):
        transport, _ = _make_transport(state={"last_update_id": 999})
        poller = MagicMock()
        poller.drain.return_value = [make_telegram_update(1000, "owner text")]
        transport._poller = poller
        (item,) = transport.drain()
        transport._context.persist_state = lambda s: False
        try:
            transport.commit_item(item)
        except OSError:
            pass
        poller.drain.return_value = []
        transport.drain()
        assert poller.set_fault_pacing.call_args_list[-1].args == (True,)


class TestN51RequeueOnlyUntriaged:
    def test_r7_n51_failed_drain_requeues_only_unsettled_updates_once(self):
        guard = MagicMock(side_effect=lambda user_id: user_id != 555000111)
        transport, mocks = _make_transport(state={"last_update_id": 999}, guard=guard)
        poller = MagicMock()
        updates = [make_telegram_update(1000, "spam", from_id=555000111),
                   make_telegram_update(1001, "owner text"),
                   make_telegram_update(1002, "owner second")]
        poller.drain.return_value = updates
        transport._poller = poller
        real_hand_out = transport._cursor.hand_out

        def hand_out(update_id):
            if update_id == 1002:
                raise RuntimeError("injected")
            real_hand_out(update_id)

        transport._cursor.hand_out = hand_out
        try:
            transport.drain()
        except RuntimeError:
            pass
        (requeued,) = poller.preload_queue.call_args.args
        assert [u["update_id"] for u in requeued] == [1001, 1002]     # the committed skip is not re-triaged

    def test_r7_n51_same_update_twice_reaches_the_core_once(self):
        transport, _ = _make_transport(state={"last_update_id": 999})
        poller = MagicMock()
        poller.drain.return_value = [make_telegram_update(1001, "owner text"), make_telegram_update(1001, "owner text")]
        transport._poller = poller
        assert [item.item_id for item in transport.drain()] == ["1001"]
        poller.drain.return_value = [make_telegram_update(1001, "owner text")]   # a later redelivery
        assert transport.drain() == []

    def test_r7_n51_a_failing_reject_reply_never_aborts_the_drain(self):
        guard = MagicMock(side_effect=lambda user_id: user_id != 555000111)
        transport, mocks = _make_transport(state={"last_update_id": 999}, guard=guard)
        mocks["reject"].side_effect = RuntimeError("send failed")
        transport._reject_fn = mocks["reject"]
        poller = MagicMock()
        poller.drain.return_value = [make_telegram_update(1000, "spam", from_id=555000111),
                                     make_telegram_update(1001, "owner text")]
        transport._poller = poller
        assert [item.item_id for item in transport.drain()] == ["1001"]


class TestN52OutboxReadErrorRetriedFromThePollTick:
    def test_r7_n52_read_error_is_retried_with_backoff_then_alerted(self, tmp_path, monkeypatch,
                                                                   no_quarantine_imessage):
        from landline.transport.webchat import outbox_store
        chat_dir = make_chat_dir(tmp_path)
        path = chat_dir / OUTBOX
        path.write_text(json.dumps({"type": "bubble_final", "body": "ZZSAVED"}) + "\n")
        os.chmod(str(path), 0o600)
        real_load = outbox_store.load_records
        failures = [1, 1, 1, 1, 1]

        def eio(chat_dir_arg):
            if failures:
                failures.pop()
                raise OSError(5, "EIO")
            return real_load(chat_dir_arg)

        monkeypatch.setattr(outbox_store, "load_records", eio)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        now = [100.0]
        transport._monotonic = lambda: now[0]
        start_without_poll_thread(transport, RecordingHooks())
        for _ in range(8):
            now[0] += 61
            transport.poll_tick()
        assert transport.sink_for("owner").flush()
        assert "ZZSAVED" in [e.get("body") for e in raw_events(chat_dir)]
        assert [subject for subject, _ in no_quarantine_imessage] == ["webchat-outbox-unreadable"]
        assert not path.exists()
        transport.stop()


class TestN53SymlinkOutboxIsRefused:
    def test_r7_n53_symlink_is_moved_aside_and_the_stop_save_lands(self, tmp_path, monkeypatch,
                                                                    no_quarantine_imessage):
        from landline.transport.webchat import event_log, output_lifecycle
        monkeypatch.setattr(output_lifecycle, "WRITER_FLUSH_SECONDS", 0.3)
        chat_dir = make_chat_dir(tmp_path)
        target = tmp_path / "target.txt"
        target.write_text("TARGET UNTOUCHED\n")
        os.symlink(str(target), str(chat_dir / OUTBOX))
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        start_without_poll_thread(transport, RecordingHooks())
        assert [subject for subject, _ in no_quarantine_imessage] == ["webchat-outbox-unreadable"]
        monkeypatch.setattr(event_log, "append_event", lambda *a, **k: (_ for _ in ()).throw(OSError(5, "EIO")))
        transport.sink_for("owner").send_text("ZZQUEUED at stop")
        transport.stop()
        outbox = chat_dir / OUTBOX
        assert not outbox.is_symlink() and "ZZQUEUED" in outbox.read_text()
        assert target.read_text() == "TARGET UNTOUCHED\n"


class TestN54AppendIsCapped:
    def test_r7_n54_append_respects_the_size_cap(self, tmp_path, monkeypatch):
        from landline.transport.webchat import outbox_store
        chat_dir = make_chat_dir(tmp_path)
        monkeypatch.setattr(outbox_store, "MAX_PENDING_FILE_BYTES", 300)
        path = chat_dir / OUTBOX
        path.write_text("x" * 250 + "\n")
        os.chmod(str(path), 0o600)
        dropped = outbox_store.append_records(chat_dir, [{"type": "bubble_final", "body": "y" * 40} for _ in range(5)])
        assert dropped >= 4
        assert path.stat().st_size <= 300


class TestN55DocsDrift:
    def test_r7_n55_dev_guide_carries_no_hard_coded_test_count(self):
        guide = (REPO_ROOT / "CLAUDE.md").read_text()
        assert not re.search(r"The suite is [0-9][0-9 ,]* tests", guide)
