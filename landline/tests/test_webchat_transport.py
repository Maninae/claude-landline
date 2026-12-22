"""``WebChatTransport``: drain / commit / release, the /pause fast path, inert start."""

import os
import threading
import time

import pytest

from landline.tests.webchat_helpers import make_chat_dir, spool_filename, write_spool_file
from landline.transport.base import InboundKind, TransportContext, TransportHooks
from landline.transport.webchat import spool
from landline.transport.webchat.capabilities import OWNER_CONVERSATION_ID, SENDER_IDENTITY
from landline.transport.webchat.transport import WebChatTransport

FAST_POLL_MS = 50
WAIT_TIMEOUT_SECONDS = 5.0


class RecordingHooks:
    def __init__(self):
        self.pauses = []
        self.wakes = threading.Event()
        self.wake_count = 0

    def as_hooks(self):
        return TransportHooks(wake=self.wake, request_pause=self.pauses.append)

    def wake(self):
        self.wake_count += 1
        self.wakes.set()


def make_transport(chat_dir, poll_ms=FAST_POLL_MS):
    return WebChatTransport(TransportContext(state={}, persist_state=lambda s: None),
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
        assert item.received_at_epoch == pytest.approx(1797800000.0)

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
        rejected = os.listdir(str(chat_dir / "inbound" / "rejected"))
        assert rejected == [spool_filename("badbad0001")]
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

    def test_fetch_media_returns_none(self, started):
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
        assert transport._poll_thread is None
        assert transport.drain() == []
        assert not transport.has_pending()
        transport.check_health()
        transport.stop()
        assert "web chat stays inert" in (tmp_path / "daemon.log").read_text()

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
