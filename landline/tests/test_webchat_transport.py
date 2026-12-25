"""``WebChatTransport``: drain / commit / release, the /pause fast path, inert start."""

import os
import threading
import time

import pytest

from landline.tests.webchat_helpers import make_chat_dir, spool_filename, write_spool_file
from landline.transport.base import InboundKind, TransportContext, TransportHooks
from landline.tests.webchat_helpers import read_events
from landline.transport.webchat import spool, spool_disposal
from landline.transport.webchat.capabilities import OWNER_CONVERSATION_ID, SENDER_IDENTITY
from landline.transport.webchat.transport import WebChatTransport

FAST_POLL_MS = 50
WAIT_TIMEOUT_SECONDS = 5.0


class RecordingHooks:
    def __init__(self):
        self.pauses = []
        self.wakes = threading.Event()
        self.wake_count = 0
        self.owner_notices = []

    def as_hooks(self):
        return TransportHooks(wake=self.wake, request_pause=self.pauses.append,
                              notify_owner=lambda name, text: self.owner_notices.append((name, text)))

    def wake(self):
        self.wake_count += 1
        self.wakes.set()


def make_transport(chat_dir, poll_ms=FAST_POLL_MS, lock_state=None):
    return WebChatTransport(
        TransportContext(state={}, persist_state=lambda s: None, lock_state=lock_state),
        chat_dir=chat_dir, poll_ms=poll_ms)


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


@pytest.fixture
def started(chat_dir):
    """A started transport with a slow poll thread (tests call poll_once directly)."""
    transport = make_transport(chat_dir, poll_ms=2000)
    hooks = RecordingHooks()
    transport.start(hooks.as_hooks())
    yield transport, hooks
    transport.stop()


def wait_for(predicate):
    deadline = time.time() + WAIT_TIMEOUT_SECONDS
    while not predicate():
        if time.time() > deadline:
            raise AssertionError("condition never became true")
        time.sleep(0.01)


class TestDrainMapping:
    @pytest.mark.parametrize("kind,text,expected_kind,expected_text", [
        ("text", "hello", InboundKind.TEXT, "hello"),
        ("text", "/status", InboundKind.COMMAND, "/status"),
        ("text", "/pause", InboundKind.PAUSE, "/pause"),
        ("text", "   ", InboundKind.UNSUPPORTED, None),
        ("pause", None, InboundKind.PAUSE, "/pause"),
        ("unlock", "secret words", InboundKind.UNLOCK_ATTEMPT, "secret words"),
    ])
    def test_kind_mapping(self, started, chat_dir, kind, text, expected_kind, expected_text):
        transport, _ = started
        write_spool_file(chat_dir, "client0001", kind=kind, text=text)
        (item,) = transport.drain()
        assert item.kind is expected_kind
        assert item.text == expected_text
        assert item.item_id == spool_filename("client0001")[:-5]
        assert item.ack_ref == "client0001"
        assert item.conversation_id == OWNER_CONVERSATION_ID
        assert item.sender_identity == SENDER_IDENTITY
        assert item.transport_name == "webchat"
        # An unlock must be recent (n25), so the helper stamps it with the current time.
        expected_received_at = time.time() if kind == "unlock" else 1797800000.0
        assert item.received_at_epoch == pytest.approx(expected_received_at, abs=60)

    def test_oldest_first(self, started, chat_dir):
        transport, _ = started
        write_spool_file(chat_dir, "later00001", epoch_ms=1797800000005)
        write_spool_file(chat_dir, "early00001", epoch_ms=1797800000001)
        assert [item.ack_ref for item in transport.drain()] == ["early00001", "later00001"]

    def test_malformed_files_rejected_with_count_only(self, started, chat_dir, tmp_path):
        transport, _ = started
        write_spool_file(chat_dir, "goodgood01", text="keep me")
        write_spool_file(chat_dir, "badbad0001", raw_bytes=b"{nope")
        items = transport.drain()
        assert [item.ack_ref for item in items] == ["goodgood01"]
        (record,) = os.listdir(str(chat_dir / "inbound" / "rejected"))
        assert "badbad0001" not in record
        daemon_log = (tmp_path / "daemon.log").read_text()
        assert "rejected 1 malformed spool file(s)" in daemon_log
        assert "keep me" not in daemon_log


class TestCommitRelease:
    def test_in_flight_files_are_not_handed_out_twice(self, started, chat_dir):
        transport, _ = started
        write_spool_file(chat_dir, "client0001")
        assert len(transport.drain()) == 1
        assert transport.drain() == []
        assert not transport.has_pending()

    def test_commit_unlinks(self, started, chat_dir):
        transport, _ = started
        path = write_spool_file(chat_dir, "client0001")
        (item,) = transport.drain()
        transport.commit_item(item)
        assert not path.exists()
        assert transport.drain() == []

    def test_release_redelivers(self, started, chat_dir):
        transport, _ = started
        write_spool_file(chat_dir, "client0001")
        (item,) = transport.drain()
        transport.release_items([item])
        assert transport.has_pending()
        assert [again.item_id for again in transport.drain()] == [item.item_id]

    def test_has_pending_sees_new_file(self, started, chat_dir):
        transport, _ = started
        assert not transport.has_pending()
        write_spool_file(chat_dir, "client0001")
        assert transport.has_pending()

    def test_fetch_media_returns_none_for_a_non_media_ref(self, started):
        # Real fetches: test_webchat_media_fetch.py.
        transport, _ = started
        assert transport.fetch_media(None, "x") is None


class TestPauseFastPath:
    def test_pause_file_requests_pause_once_and_wakes(self, started, chat_dir):
        transport, hooks = started
        write_spool_file(chat_dir, "pause00001", kind="pause")
        transport.poll_once()
        transport.poll_once()
        assert hooks.pauses == ["webchat"]
        assert hooks.wake_count == 1
        # drain after the poller already signaled: no second request.
        transport.drain()
        assert hooks.pauses == ["webchat"]

    def test_pause_text_requests_pause(self, started, chat_dir):
        transport, hooks = started
        write_spool_file(chat_dir, "pause00002", text="/pause please")
        transport.poll_once()
        assert hooks.pauses == ["webchat"]

    def test_plain_text_only_wakes(self, started, chat_dir):
        transport, hooks = started
        write_spool_file(chat_dir, "text000001", text="pause is just a word")
        transport.poll_once()
        assert hooks.pauses == []
        assert hooks.wake_count == 1

    def test_drain_signals_a_pause_the_poller_missed(self, started, chat_dir):
        transport, hooks = started
        write_spool_file(chat_dir, "pause00003", kind="pause")
        (item,) = transport.drain()
        assert item.kind is InboundKind.PAUSE
        assert hooks.pauses == ["webchat"]
        transport.poll_once()
        assert hooks.pauses == ["webchat"]

    def test_poll_thread_requests_pause_without_drain(self, chat_dir):
        transport = make_transport(chat_dir, poll_ms=FAST_POLL_MS)
        hooks = RecordingHooks()
        transport.start(hooks.as_hooks())
        try:
            write_spool_file(chat_dir, "pause00004", kind="pause")
            assert hooks.wakes.wait(WAIT_TIMEOUT_SECONDS)
            wait_for(lambda: hooks.pauses == ["webchat"])
        finally:
            transport.stop()
        assert not transport._poll_thread.is_alive()


class TestInert:
    def test_world_readable_chat_dir_stays_inert(self, tmp_path):
        chat_dir = tmp_path / "chat"
        chat_dir.mkdir()
        os.chmod(str(chat_dir), 0o755)
        transport = make_transport(chat_dir)
        hooks = RecordingHooks()
        transport.start(hooks.as_hooks())
        assert transport.is_inert
        assert transport._poll_thread.is_alive()   # r2 S7: keeps re-checking while inert
        assert transport.drain() == []
        assert not transport.has_pending()
        transport.check_health()
        transport.stop()
        assert "web chat is inert" in (tmp_path / "daemon.log").read_text()

    def test_unwritable_parent_stays_inert(self, tmp_path):
        locked_parent = tmp_path / "locked"
        locked_parent.mkdir()
        os.chmod(str(locked_parent), 0o500)
        try:
            transport = make_transport(locked_parent / "chat")
            transport.start(RecordingHooks().as_hooks())
            assert transport.is_inert
        finally:
            os.chmod(str(locked_parent), 0o700)

    def test_check_health_restarts_dead_poll_thread(self, started):
        transport, _ = started
        transport._stop_event.set()
        transport._poll_thread.join(timeout=WAIT_TIMEOUT_SECONDS)
        transport._stop_event.clear()
        transport.check_health()
        assert transport._poll_thread.is_alive()


def test_sink_is_cached_per_conversation(started):
    transport, _ = started
    sink = transport.sink_for(transport.owner_conversation_id())
    assert sink is transport.sink_for("owner")
    assert sink.conversation_key == "webchat:owner"


class TestCommitDurability:
    def test_fsync_failure_after_unlink_is_logged_not_raised(self, started, chat_dir, tmp_path):
        transport, _ = started
        path = write_spool_file(chat_dir, "client0001")
        (item,) = transport.drain()
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(spool_disposal, "fsync_dir", _raise_os_error)
            transport.commit_item(item)
        assert not path.exists()
        assert transport.drain() == []
        assert "fsync failed after commit: OSError" in (tmp_path / "daemon.log").read_text()

    def test_unlink_failure_still_raises(self, started, chat_dir):
        transport, _ = started
        write_spool_file(chat_dir, "client0001")
        (item,) = transport.drain()
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(spool_disposal.os, "unlink", _raise_os_error)
            with pytest.raises(OSError):
                transport.commit_item(item)

    def test_rejected_files_leave_records_only_and_rejected_dir_is_capped(self, started, chat_dir):
        transport, _ = started
        rejected_dir = chat_dir / "inbound" / "rejected"
        for index in range(spool.MAX_REJECTED_FILES):
            old = rejected_dir / ("old%03d.json" % index)
            old.write_text("x")
            os.utime(str(old), (1000 + index, 1000 + index))
        write_spool_file(chat_dir, "unlock0001", kind="unlock", text="pass words",
                         payload_overrides={"v": 9})
        write_spool_file(chat_dir, "badtext001", payload_overrides={"v": 9})
        assert transport.drain() == []
        names = os.listdir(str(rejected_dir))
        assert len(names) == spool.MAX_REJECTED_FILES
        assert not any("unlock0001" in name or "badtext001" in name for name in names)
        for name in names:
            assert b"pass words" not in (rejected_dir / name).read_bytes()
        assert spool.list_spool_names(chat_dir / "inbound") == []


def _raise_os_error(*args, **kwargs):
    raise OSError("boom")


class FakeLockState:
    def __init__(self, state="locked"):
        self.state = state
        self.calls = 0

    def __call__(self):
        self.calls += 1
        return self.state


def start_without_poll_thread(transport, hooks=None):
    """Start the transport but drive ``poll_tick`` by hand (no racing thread)."""
    transport._start_poll_thread = lambda: None
    transport.start((hooks or RecordingHooks()).as_hooks())


class TestLockPublishing:
    def test_start_publishes_then_the_poll_tick_publishes_changes_once_per_second(self, chat_dir):
        observed = FakeLockState("locked")
        transport = make_transport(chat_dir, lock_state=observed)
        now = [100.0]
        transport._monotonic = lambda: now[0]
        start_without_poll_thread(transport)
        assert [(e.get("body"), e["meta"]["lock"]) for e in read_events(chat_dir)] == [
            (None, "locked")]
        observed.state = "unlocked"
        now[0] += 0.5
        transport.poll_tick()
        assert observed.calls == 1   # rate limited
        now[0] += 0.6
        transport.poll_tick()
        transport.poll_tick()
        assert observed.calls == 2
        events = read_events(chat_dir)
        assert events[-1]["meta"]["lock"] == "unlocked" and "body" not in events[-1]
        now[0] += 5
        transport.poll_tick()
        assert len(read_events(chat_dir)) == 2   # unchanged: nothing new

    def test_r1_s3_unlock_shows_within_1_5_s_from_the_real_poll_thread(self, chat_dir):
        observed = FakeLockState("locked")
        transport = make_transport(chat_dir, poll_ms=FAST_POLL_MS, lock_state=observed)
        transport.start(RecordingHooks().as_hooks())
        try:
            observed.state = "unlocked"
            changed_at = time.monotonic()
            wait_for(lambda: any(e.get("meta", {}).get("lock") == "unlocked" for e in read_events(chat_dir)))
            assert time.monotonic() - changed_at < 1.5
        finally:
            transport.stop()

    def test_r1_s3_text_never_counts_as_published(self, chat_dir):
        from landline.config import UNLOCKED_REPLY
        observed = FakeLockState("locked")
        transport = make_transport(chat_dir, lock_state=observed)
        now = [100.0]
        transport._monotonic = lambda: now[0]
        start_without_poll_thread(transport)
        transport.sink_for("owner").send_text(UNLOCKED_REPLY)
        observed.state = "unlocked"
        now[0] += 2
        transport.poll_tick()
        events = read_events(chat_dir)
        assert [e["type"] for e in events] == ["notice", "bubble_final", "notice"]
        assert events[-1]["meta"]["lock"] == "unlocked"

    def test_raising_observer_is_contained(self, chat_dir, tmp_path):
        def broken():
            raise RuntimeError("no")
        transport = make_transport(chat_dir, lock_state=broken)
        start_without_poll_thread(transport)
        assert read_events(chat_dir) == []
        assert "lock state publish failed: RuntimeError" in (tmp_path / "daemon.log").read_text()

    def test_no_hook_publishes_nothing(self, started, chat_dir):
        transport, _ = started
        transport.poll_tick()
        assert read_events(chat_dir) == []


class TestR1Upkeep:
    def test_r1_s4_start_closes_turns_left_open(self, chat_dir):
        from landline.transport.webchat import event_log
        event_log.append_event(chat_dir, "turn_start", "webchat", turn_id="abcabcabcabc")
        transport = make_transport(chat_dir)
        start_without_poll_thread(transport)
        last = read_events(chat_dir)[-1]
        assert (last["type"], last["turn_id"], last["meta"]) == (
            "turn_end", "abcabcabcabc", {"reason": "restart"})

    def test_r1_n11_loosened_dir_makes_the_transport_inert(self, chat_dir, tmp_path):
        transport = make_transport(chat_dir)
        now = [100.0]
        transport._monotonic = lambda: now[0]
        start_without_poll_thread(transport)
        write_spool_file(chat_dir, "client0001")
        os.chmod(str(chat_dir), 0o755)
        try:
            now[0] += 5
            transport.poll_tick()
            assert not transport.is_inert   # checked at most every 10 s
            now[0] += 6
            transport.poll_tick()
            assert transport.is_inert
            assert transport.drain() == []
        finally:
            os.chmod(str(chat_dir), 0o700)
        assert "web chat is inert" in (tmp_path / "daemon.log").read_text()

    def test_r1_n11_loosened_inbound_dir_also_counts(self, chat_dir):
        transport = make_transport(chat_dir)
        now = [100.0]
        transport._monotonic = lambda: now[0]
        start_without_poll_thread(transport)
        os.chmod(str(chat_dir / "inbound"), 0o755)
        now[0] += 11
        transport.poll_tick()
        assert transport.is_inert

    def test_r1_b1_unexpected_per_file_error_is_contained(self, started, chat_dir):
        transport, _ = started
        write_spool_file(chat_dir, "goodgood01", epoch_ms=1797800000002)
        write_spool_file(chat_dir, "poison0001", epoch_ms=1797800000001)
        from landline.transport.webchat import drain_scan as drain_scan_module
        real_map = drain_scan_module.item_from_message

        def explode_on_poison(message):
            if message.client_msg_id == "poison0001":
                raise RuntimeError("boom")
            return real_map(message)

        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(drain_scan_module, "item_from_message", explode_on_poison)
            items = transport.drain()
        assert [item.ack_ref for item in items] == ["goodgood01"]
        assert spool_filename("poison0001") not in spool.list_spool_names(chat_dir / "inbound")


class TestR2S7Privacy:
    def make(self, chat_dir, lock_state=None):
        observed = lock_state or FakeLockState("unlocked")
        transport = make_transport(chat_dir, lock_state=observed)
        now = [100.0]
        transport._monotonic = lambda: now[0]
        hooks = RecordingHooks()
        start_without_poll_thread(transport, hooks)
        return transport, hooks, now

    def test_r2_s7_transient_error_is_retried_not_inert(self, chat_dir):
        import errno
        transport, hooks, now = self.make(chat_dir)
        real_lstat = os.lstat
        fired = []

        def one_bad_lstat(path, *args, **kwargs):
            if str(path).endswith("inbound") and not fired:
                fired.append(1)
                raise OSError(errno.EIO, "I/O error")
            return real_lstat(path, *args, **kwargs)

        now[0] += 11
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(spool.os, "lstat", one_bad_lstat)
            transport.poll_tick()
        assert fired and not transport.is_inert
        assert transport._last_privacy_check_at is None      # re-checked on the very next tick
        transport.poll_tick()
        assert not transport.is_inert
        assert hooks.owner_notices == []

    def test_r2_s7_refusal_goes_inert_publishes_locked_and_tells_the_owner_once(self, chat_dir):
        transport, hooks, now = self.make(chat_dir)
        os.chmod(str(chat_dir / "inbound"), 0o755)
        try:
            now[0] += 11
            transport.poll_tick()
            now[0] += 3
            transport.poll_tick()
            assert transport.is_inert
            assert len(hooks.owner_notices) == 1 and hooks.owner_notices[0][0] == "webchat"
            locks = [e["meta"]["lock"] for e in read_events(chat_dir) if "lock" in e.get("meta", {})]
            assert locks == ["unlocked", "locked"]
        finally:
            os.chmod(str(chat_dir / "inbound"), 0o700)

    def test_r2_s7_recovers_when_private_again(self, chat_dir):
        transport, hooks, now = self.make(chat_dir)
        os.chmod(str(chat_dir / "inbound"), 0o755)
        now[0] += 11
        transport.poll_tick()
        assert transport.is_inert
        os.chmod(str(chat_dir / "inbound"), 0o700)
        write_spool_file(chat_dir, "client0001", text="after the fix")
        now[0] += 2.5
        transport.poll_tick()
        assert not transport.is_inert
        assert [item.ack_ref for item in transport.drain()] == ["client0001"]
        locks = [e["meta"]["lock"] for e in read_events(chat_dir) if "lock" in e.get("meta", {})]
        assert locks == ["unlocked", "locked", "unlocked"]   # real state re-published

    def test_r2_s7_drain_refuses_a_loosened_spool_at_once(self, chat_dir):
        transport, hooks, now = self.make(chat_dir)
        write_spool_file(chat_dir, "client0001", text="typed while 0755")
        os.chmod(str(chat_dir / "inbound"), 0o755)
        try:
            assert transport.drain() == []            # no 10 s window: nothing is read
            transport.poll_tick()                     # the poll thread confirms at once
            assert transport.is_inert
        finally:
            os.chmod(str(chat_dir / "inbound"), 0o700)

    def test_r2_s7_inert_at_start_recovers_and_repairs_turns(self, tmp_path):
        from landline.transport.webchat import event_log
        chat_dir = make_chat_dir(tmp_path)
        event_log.append_event(chat_dir, "turn_start", "webchat", turn_id="abcabcabcabc")
        os.chmod(str(chat_dir), 0o755)
        transport, hooks, now = self.make(chat_dir)
        transport._owner_notice_thread.join(5)   # r4 n33: the start-path notice is sent off the main loop
        assert transport.is_inert and len(hooks.owner_notices) == 1
        os.chmod(str(chat_dir), 0o700)
        now[0] += 2.5
        transport.poll_tick()
        assert not transport.is_inert
        assert any(e["type"] == "turn_end" and e.get("meta") == {"reason": "restart"}
                   for e in read_events(chat_dir))

    def test_r2_s7_brief_refusal_during_creation_is_not_inert(self, chat_dir):
        transport, hooks, now = self.make(chat_dir)
        os.chmod(str(chat_dir / "inbound"), 0o755)          # another process mid-mkdir/chmod
        timer = threading.Timer(0.1, os.chmod, (str(chat_dir / "inbound"), 0o700))
        timer.start()
        now[0] += 11
        transport.poll_tick()
        timer.join()
        assert not transport.is_inert
        assert hooks.owner_notices == []

    def test_r2_s7_dirs_are_created_private_in_one_step(self, tmp_path):
        from landline.transport.webchat import upkeep
        chat_dir = tmp_path / "fresh" / "chat"
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(spool.os, "chmod", lambda *a, **k: None)   # no fix-up chmod at all
            upkeep.precreate_private_dir(chat_dir)
            spool.ensure_spool_dirs(chat_dir)
        for path in (chat_dir, chat_dir / "inbound", chat_dir / "inbound" / ".tmp"):
            assert os.stat(str(path)).st_mode & 0o077 == 0
