"""Security audit round 6 (Landline): one regression test per finding, named after its id.

Each test fails on the audited commit and passes with its fix. Findings:
S16 (poll pacing only in the fault case, so mid-turn messages and /pause are
not delayed), nits n44-n48.
"""

import json
import os
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from landline.runtime.commands import NEW_RESPONSE_TEXT, CommandRouter
from landline.runtime.lock import LockManager
from landline.tests.conftest import make_telegram_update
from landline.tests.test_r3_security_fixes import raw_events
from landline.tests.test_telegram_adapter import _make_transport
from landline.tests.test_webchat_transport import FakeLockState, RecordingHooks, make_transport, start_without_poll_thread
from landline.tests.webchat_helpers import make_chat_dir
from landline.transport.webchat import outbox_store, pending_writes

OUTBOX = "pending-writes.jsonl"


class FakeGetUpdates:
    """getUpdates stand-in: a 20 ms round trip; returns every pushed update above the offset."""

    def __init__(self, first_ids):
        self.updates = [make_telegram_update(update_id, "x") for update_id in first_ids]
        self.calls = 0
        self.lock = threading.Lock()

    def push(self, update):
        with self.lock:
            self.updates.append(update)

    def __call__(self, token, offset):
        time.sleep(0.02)
        with self.lock:
            self.calls += 1
            return {"ok": True, "result": [u for u in self.updates if u["update_id"] >= offset][:100]}


class TestS16PacingOnlyInTheFaultCase:
    def test_r6_s16_mid_turn_update_reaches_the_callback_within_0_4_s(self, monkeypatch):
        from landline.transport.telegram import poller as poller_mod
        fake = FakeGetUpdates([1000])          # the running turn's own update stays uncommitted
        monkeypatch.setattr(poller_mod, "_telegram_api_get_updates", fake)
        seen = {}
        poller = poller_mod.BackgroundPoller(
            token="t", initial_last_processed_update_id=999,
            on_update_queued=lambda update: seen.setdefault(update["update_id"], time.monotonic()))
        poller.start()
        try:
            time.sleep(0.3)
            latencies = []
            for update_id in range(1001, 1006):
                pushed_at = time.monotonic()
                fake.push(make_telegram_update(update_id, "mid-turn"))
                deadline = pushed_at + 3
                while update_id not in seen and time.monotonic() < deadline:
                    time.sleep(0.005)
                latencies.append(seen.get(update_id, deadline) - pushed_at)
                time.sleep(0.37)
        finally:
            poller.stop(join_timeout=3)
        assert max(latencies) <= 0.4, latencies

    def test_r6_s16_guard_a_full_page_with_nothing_new_is_still_paced(self, monkeypatch):
        from landline.transport.telegram import poller as poller_mod
        fake = FakeGetUpdates(range(1000, 1100))       # 100 stranded updates, no hint set
        monkeypatch.setattr(poller_mod, "_telegram_api_get_updates", fake)
        poller = poller_mod.BackgroundPoller(token="t", initial_last_processed_update_id=999)
        poller.start()
        time.sleep(0.6)
        poller.stop(join_timeout=3)
        assert fake.calls <= 3     # guard: the fault case stays paced (also true on d1eb662)


class TestN44SkipAlertCooldown:
    def test_r6_n44_flapping_state_file_alerts_once_per_ten_minutes(self):
        from landline.transport.telegram import skip_commits
        now = [0.0]
        healthy = [False]
        pending = skip_commits.PendingSkipCommits(lambda update_id: healthy[0], clock=lambda: now[0])
        alerts = []
        with patch.object(skip_commits, "send_health_alert", lambda subject, body: alerts.append(now[0])):
            for update_id in range(1000, 1100):          # 100 flaps over 10 minutes
                healthy[0] = False
                pending.commit_skip(update_id)
                now[0] += 3
                healthy[0] = True
                pending.retry_due()
                now[0] += 3
        assert len(alerts) == 1


class TestN45PoppedUpdatesAreNeverLost:
    def test_r6_n45_a_raising_retry_never_breaks_the_drain(self):
        state = {"last_update_id": 999}
        transport, _ = _make_transport(state=state, guard=MagicMock(side_effect=lambda uid: uid != 555))
        transport._context.persist_state = lambda s: False
        transport.items_from_updates([make_telegram_update(1000, "spam", from_id=555)])
        assert 1000 in transport._pending_skips

        def raising_persist(s):
            raise RuntimeError("persist exploded")

        transport._context.persist_state = raising_persist
        transport._pending_skips._next_retry_at = 0.0
        items = transport.items_from_updates([make_telegram_update(1001, "owner message")])
        assert [item.item_id for item in items] == ["1001"]

    def test_r6_n45_drain_requeues_popped_updates_when_it_raises(self):
        transport, _ = _make_transport()
        poller = MagicMock()
        updates = [make_telegram_update(1, "a"), make_telegram_update(2, "b")]
        poller.drain.return_value = updates
        transport._poller = poller
        with patch.object(transport, "items_from_updates", side_effect=RuntimeError("bug")):
            with pytest.raises(RuntimeError):
                transport.drain()
        poller.preload_queue.assert_called_once_with(updates)


class TestN46TempNameFallback:
    def test_r6_n46_directory_at_the_temp_name_never_loses_the_save(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        os.mkdir(str(chat_dir / pending_writes.PENDING_WRITES_TMP_FILENAME), 0o700)
        os.mkdir(str(chat_dir / pending_writes.PENDING_WRITES_TMP_FILENAME / "child"), 0o700)
        assert outbox_store.save_records(chat_dir, [{"type": "bubble_final", "body": "kept"}]) == 0
        lines = (chat_dir / OUTBOX).read_text().splitlines()
        assert [json.loads(line)["body"] for line in lines] == ["kept"]


class TestN47TransientReadErrorKeepsTheOutbox:
    def test_r6_n47_read_error_leaves_the_outbox_for_the_next_activation(self, tmp_path, monkeypatch,
                                                                         no_quarantine_imessage):
        chat_dir = make_chat_dir(tmp_path)
        path = chat_dir / OUTBOX
        path.write_text(json.dumps({"type": "bubble_final", "body": "ZZSAVED"}) + "\n")
        os.chmod(str(path), 0o600)
        real_load = outbox_store.load_records
        failures = [1]

        def eio_once(chat_dir_arg):
            if failures:
                failures.pop()
                raise OSError(5, "EIO")
            return real_load(chat_dir_arg)

        monkeypatch.setattr(outbox_store, "load_records", eio_once)
        transport = make_transport(chat_dir, lock_state=FakeLockState("unlocked"))
        start_without_poll_thread(transport, RecordingHooks())
        assert transport.sink_for("owner").flush()
        assert path.exists()                                   # not moved aside, not deleted
        assert not [n for n in os.listdir(str(chat_dir)) if n.startswith("pending-writes.unreadable-")]
        assert no_quarantine_imessage == []
        transport._become_active()                             # the next activation retries
        assert transport.sink_for("owner").flush()
        assert "ZZSAVED" in [e.get("body") for e in raw_events(chat_dir)]
        transport.stop()


class TestN48NewReportsAFailedSave:
    def test_r6_n48_new_says_when_the_lock_could_not_be_saved(self):
        state = {"session_id": "s", "turn_count": 3}
        persist = MagicMock(return_value=False)
        lock_manager = LockManager(persist)
        lock_manager.restore_from_state({"unlock_timestamp": time.time()})
        router = CommandRouter(state, lock_manager, persist, Path("/nonexistent-workspace"))
        reply = router.handle("/new")
        assert reply.startswith(NEW_RESPONSE_TEXT) and reply != NEW_RESPONSE_TEXT
        assert "could not be saved" in reply
        assert lock_manager.is_locked                          # the relock itself is unchanged
