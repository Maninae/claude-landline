"""Tests for ``landline.transport.telegram.adapter.TelegramTransport`` and ``health``."""

import threading
import time
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest

from landline import config
from landline.tests.conftest import FAKE_BOT_TOKEN, FAKE_CHAT_ID, make_telegram_update
from landline.transport.base import InboundKind, MediaRef, TransportContext, TransportHooks
from landline.transport.telegram import adapter as adapter_mod
from landline.transport.telegram import health as health_mod
from landline.transport.telegram.adapter import TelegramTransport
from landline.transport.telegram.health import NetworkOutageLatch
from landline.transport.telegram.poller import BackgroundPoller

KEYCHAIN = {"telegram-bot-token": FAKE_BOT_TOKEN, "telegram-chat-id": FAKE_CHAT_ID}


def _make_transport(state=None, guard=None, keychain=None, poller_factory=None):
    """Build a TelegramTransport with mock senders; returns (transport, mocks)."""
    values = KEYCHAIN if keychain is None else keychain
    context = TransportContext(
        state={"last_update_id": 0} if state is None else state,
        persist_state=MagicMock(),
    )
    mocks = {
        "context": context,
        "send_response": MagicMock(),
        "send_typing": MagicMock(),
        "send_html": MagicMock(),
        "guard": guard if guard is not None else MagicMock(return_value=True),
        "reject": MagicMock(),
    }
    with patch.object(adapter_mod, "keychain_get", side_effect=lambda s, *a, **k: values.get(s)):
        transport = TelegramTransport(
            context, mocks["send_response"], mocks["send_typing"], mocks["send_html"],
            mocks["guard"], mocks["reject"], poller_factory=poller_factory,
        )
    return transport, mocks


def _hooks():
    return TransportHooks(wake=MagicMock(), request_pause=MagicMock())


class TestInit:
    def test_reads_keychain(self):
        transport, _ = _make_transport()
        assert transport.token == FAKE_BOT_TOKEN
        assert transport.owner_conversation_id() == FAKE_CHAT_ID

    @pytest.mark.parametrize("missing", ["telegram-bot-token", "telegram-chat-id"])
    def test_missing_secret_is_fatal(self, missing):
        values = {k: v for k, v in KEYCHAIN.items() if k != missing}
        with patch.object(adapter_mod, "log") as mock_log, pytest.raises(SystemExit) as exc:
            _make_transport(keychain=values)
        assert exc.value.code == 1
        mock_log.assert_called_once_with("FATAL: Missing telegram-bot-token or telegram-chat-id in Keychain")

    def test_capabilities(self):
        transport, _ = _make_transport()
        caps = transport.capabilities
        assert transport.name == "telegram"
        assert (caps.max_message_chars, caps.markup, caps.renders_tables, caps.streams_deltas,
                caps.supports_ack_reactions, caps.can_send_media, caps.push_when_away) == (
            4096, "telegram_html", False, False, True, False, False,
        )


class TestItemsFromUpdates:
    def test_text_becomes_item(self):
        transport, mocks = _make_transport()
        items = transport.items_from_updates([make_telegram_update(5, "hi")])
        assert [i.kind for i in items] == [InboundKind.TEXT]
        assert mocks["context"].state["last_update_id"] == 0  # items are not committed

    def test_edit_and_no_message_commit_silently(self):
        transport, mocks = _make_transport()
        with patch.object(adapter_mod, "log") as mock_log:
            items = transport.items_from_updates([
                make_telegram_update(5, "x", is_edit=True),
                {"update_id": 6},
            ])
        assert items == []
        assert mocks["context"].state["last_update_id"] == 6
        mock_log.assert_not_called()
        mocks["guard"].assert_not_called()

    def test_missing_chat_id_logged_and_committed(self):
        transport, mocks = _make_transport()
        with patch.object(adapter_mod, "log") as mock_log:
            transport.items_from_updates([{"update_id": 9, "message": {"text": "hi", "from": {"id": 1}}}])
        mock_log.assert_called_once_with("Dropping message with missing chat.id: update fields=['text', 'from']")
        assert mocks["context"].state["last_update_id"] == 9

    def test_missing_from_id_logged_and_committed_without_reject(self):
        transport, mocks = _make_transport()
        with patch.object(adapter_mod, "log") as mock_log:
            items = transport.items_from_updates([{"update_id": 9, "message": {"text": "hi", "chat": {"id": 77}}}])
        assert items == []
        mock_log.assert_called_once_with("Dropping message with missing from.id: chat_id=77, update_id=9")
        mocks["guard"].assert_not_called()
        mocks["reject"].assert_not_called()
        assert mocks["context"].state["last_update_id"] == 9

    def test_unauthorized_logged_committed_then_rejected(self):
        order = []
        guard = MagicMock(return_value=False)
        transport, mocks = _make_transport(guard=guard)
        mocks["context"].persist_state.side_effect = lambda s: order.append("commit")
        mocks["reject"].side_effect = lambda *a: order.append("reject")
        update = make_telegram_update(12, "hi", chat_id="-100500", from_id=999)
        with patch.object(adapter_mod, "log") as mock_log:
            items = transport.items_from_updates([update])
        assert items == []
        guard.assert_called_once_with(999)
        mock_log.assert_called_once_with("Rejected message from unauthorized user: from_id=999, chat_id=-100500")
        mocks["reject"].assert_called_once_with(FAKE_BOT_TOKEN, "-100500")
        assert order == ["commit", "reject"]

    def test_guard_receives_int_from_id(self):
        transport, mocks = _make_transport()
        transport.items_from_updates([{"update_id": 1, "message": {"chat": {"id": 5}, "from": {"id": 42}, "text": "x"}}])
        mocks["guard"].assert_called_once_with(42)

    def test_r1_n8_string_from_id_never_reaches_the_guard(self):
        transport, mocks = _make_transport()
        transport.items_from_updates([{"update_id": 1, "message": {"chat": {"id": 5}, "from": {"id": "42"}, "text": "x"}}])
        mocks["guard"].assert_not_called()

    def test_order_preserved_and_skips_interleaved(self):
        guard = MagicMock(side_effect=lambda uid: uid != 666)
        transport, mocks = _make_transport(guard=guard)
        items = transport.items_from_updates([
            make_telegram_update(1, "a"),
            make_telegram_update(2, "edit", is_edit=True),
            make_telegram_update(3, "/pause"),
            make_telegram_update(4, "spam", from_id=666),
            make_telegram_update(5, "/new"),
        ])
        assert [(i.item_id, i.kind) for i in items] == [
            ("1", InboundKind.TEXT), ("3", InboundKind.PAUSE), ("5", InboundKind.COMMAND),
        ]
        # Skips 2 and 4 settle, but the cursor waits below outstanding item 1.
        assert mocks["context"].state["last_update_id"] == 0
        for item in items:
            transport.commit_item(item)
        assert mocks["context"].state["last_update_id"] == 5

    def test_stops_after_signal_stop(self):
        transport, mocks = _make_transport()
        transport.signal_stop()
        items = transport.items_from_updates([make_telegram_update(1, "a"), {"update_id": 2}])
        assert items == []
        assert mocks["context"].state["last_update_id"] == 0

    def test_skip_sends_no_wire_traffic(self):
        transport, mocks = _make_transport(guard=MagicMock(return_value=False))
        transport.items_from_updates([make_telegram_update(1, "hi")])
        mocks["send_response"].assert_not_called()
        mocks["send_html"].assert_not_called()


class TestCommit:
    def test_advances_persists_and_notifies_poller(self):
        poller = MagicMock()
        transport, mocks = _make_transport(state={"last_update_id": 10})
        transport._poller = poller
        item = transport.items_from_updates([make_telegram_update(15, "hi")])[0]
        transport.commit_item(item)
        assert mocks["context"].state["last_update_id"] == 15
        mocks["context"].persist_state.assert_called_once_with(mocks["context"].state)
        poller.advance_processed_cursor.assert_called_once_with(15)

    def test_never_moves_backward_but_still_notifies_poller(self):
        poller = MagicMock()
        transport, mocks = _make_transport(state={"last_update_id": 20})
        transport._poller = poller
        item = transport.items_from_updates([make_telegram_update(15, "hi")])[0]
        transport.commit_item(item)
        assert mocks["context"].state["last_update_id"] == 20
        mocks["context"].persist_state.assert_not_called()
        poller.advance_processed_cursor.assert_called_once_with(15)

    def test_missing_cursor_key_treated_as_zero(self):
        transport, mocks = _make_transport(state={})
        transport.items_from_updates([{"update_id": 3}])
        assert mocks["context"].state["last_update_id"] == 3

    def test_commit_without_poller(self):
        transport, mocks = _make_transport()
        transport.items_from_updates([{"update_id": 3}])
        assert mocks["context"].state["last_update_id"] == 3


class TestReleaseDrainPending:
    def test_release_discards_dedup_ids(self):
        poller = MagicMock()
        transport, _ = _make_transport()
        transport._poller = poller
        items = transport.items_from_updates([make_telegram_update(7, "a"), make_telegram_update(8, "b")])
        transport.release_items(items)
        poller.discard_queued_ids.assert_called_once_with([7, 8])

    def test_release_empty_is_noop(self):
        poller = MagicMock()
        transport, _ = _make_transport()
        transport._poller = poller
        transport.release_items([])
        poller.discard_queued_ids.assert_not_called()

    def test_release_lets_real_poller_requeue(self):
        """End to end on the real dedup set: a released id is no longer blocked."""
        poller = BackgroundPoller(token="t", initial_last_processed_update_id=0)
        poller.load_dedup_ids([7, 8])
        transport, _ = _make_transport()
        transport._poller = poller
        item = transport.items_from_updates([make_telegram_update(7, "a")])[0]
        transport.release_items([item])
        assert poller.snapshot_dedup_ids() == [8]

    def test_drain_runs_items_from_updates(self):
        poller = MagicMock()
        poller.drain.return_value = [make_telegram_update(1, "a"), {"update_id": 2}]
        transport, _ = _make_transport()
        transport._poller = poller
        items = transport.drain()
        poller.drain.assert_called_once_with()
        assert [i.item_id for i in items] == ["1"]

    def test_drain_and_pending_before_start(self):
        transport, _ = _make_transport()
        assert transport.drain() == []
        assert transport.has_pending() is False

    def test_has_pending_delegates(self):
        poller = MagicMock()
        poller.has_pending.return_value = True
        transport, _ = _make_transport()
        transport._poller = poller
        assert transport.has_pending() is True


class TestFetchMedia:
    def test_omits_none_kwargs(self):
        transport, _ = _make_transport()
        with patch.object(adapter_mod, "download_file", return_value="/x/y") as mock_dl:
            path = transport.fetch_media(MediaRef(ref="fid", source_field="photo"), "a.jpg")
        assert path == "/x/y"
        mock_dl.assert_called_once_with(FAKE_BOT_TOKEN, "fid", "a.jpg")

    def test_passes_target_dir_and_cap(self):
        transport, _ = _make_transport()
        with patch.object(adapter_mod, "download_file", return_value=None) as mock_dl:
            path = transport.fetch_media(MediaRef(ref="fid", source_field="document"), "a.pdf",
                                         target_dir=Path("/d"), size_cap=10)
        assert path is None
        mock_dl.assert_called_once_with(FAKE_BOT_TOKEN, "fid", "a.pdf", target_dir=Path("/d"), size_cap=10)


class TestSinkFor:
    def test_constructor_args_and_cache(self):
        transport, mocks = _make_transport()
        with patch.object(adapter_mod, "TelegramSink",
                          side_effect=lambda *a: MagicMock(args=a)) as sink_cls:
            first = transport.sink_for("55")
            assert transport.sink_for("55") is first
            transport.sink_for("66")
        assert sink_cls.call_args_list == [
            call(FAKE_BOT_TOKEN, "55", mocks["send_response"], mocks["send_html"], mocks["send_typing"]),
            call(FAKE_BOT_TOKEN, "66", mocks["send_response"], mocks["send_html"], mocks["send_typing"]),
        ]

    def test_builds_and_caches_sink(self):
        from landline.transport.telegram import sink as sink_mod
        transport, mocks = _make_transport()
        sink = transport.sink_for(FAKE_CHAT_ID)
        assert isinstance(sink, sink_mod.TelegramSink)
        assert transport.sink_for(FAKE_CHAT_ID) is sink
        assert transport.sink_for("999") is not sink
        assert sink.conversation_id == FAKE_CHAT_ID


class TestLifecycle:
    def test_start_reclaims_then_starts_replayer_and_poller(self):
        order = []
        poller = MagicMock()
        poller.start.side_effect = lambda: order.append("poller.start")
        factory = MagicMock(side_effect=lambda **kw: order.append("poller.new") or poller)
        transport, _ = _make_transport(state={"last_update_id": 41}, poller_factory=factory)
        replayer = MagicMock()
        replayer.start.side_effect = lambda: order.append("replayer.start")
        with patch.object(adapter_mod.outbound_spool, "ensure_spool_dir",
                          side_effect=lambda: order.append("ensure")), \
             patch.object(adapter_mod.outbound_spool, "startup_reclaim_orphaned_inflight",
                          side_effect=lambda: order.append("reclaim") or 2), \
             patch.object(adapter_mod, "OutboundSpoolReplayer", return_value=replayer) as mock_replayer_cls, \
             patch.object(adapter_mod, "log") as mock_log:
            transport.start(_hooks())
        assert order == ["ensure", "reclaim", "poller.new", "replayer.start", "poller.start"]
        assert mock_log.call_args_list == [
            call("Reclaimed 2 orphaned inflight spool file(s) from previous run"),
            call("Background poller started"),
        ]
        kwargs = factory.call_args.kwargs
        assert kwargs["token"] == FAKE_BOT_TOKEN
        assert kwargs["initial_last_processed_update_id"] == 41
        assert kwargs["on_update_queued"] == transport._on_update_queued
        assert kwargs["on_network_error"] == transport._network_latch.on_network_error
        assert kwargs["on_network_recovered"] == transport._network_latch.on_network_recovered
        mock_replayer_cls.assert_called_once_with(send_fn=transport._spool_replay_send)

    def test_start_without_orphans_logs_no_reclaim(self):
        transport, _ = _make_transport(poller_factory=MagicMock())
        with patch.object(adapter_mod.outbound_spool, "startup_reclaim_orphaned_inflight", return_value=0), \
             patch.object(adapter_mod, "OutboundSpoolReplayer"), \
             patch.object(adapter_mod, "log") as mock_log:
            transport.start(_hooks())
        mock_log.assert_called_once_with("Background poller started")

    def test_default_factory_resolved_at_call_time(self):
        transport, _ = _make_transport()
        with patch.object(adapter_mod, "BackgroundPoller") as mock_cls, \
             patch.object(adapter_mod, "OutboundSpoolReplayer"):
            transport.start(_hooks())
        mock_cls.assert_called_once()
        mock_cls.return_value.start.assert_called_once()

    def test_signal_stop_does_not_join(self):
        transport, _ = _make_transport()
        transport._poller = MagicMock()
        transport._spool_replayer = MagicMock()
        transport.signal_stop()
        transport._poller.signal_stop.assert_called_once()
        transport._poller.stop.assert_not_called()
        transport._spool_replayer.stop.assert_called_once()

    def test_stop_joins_poller_and_stops_replayer(self):
        transport, _ = _make_transport()
        transport._poller = MagicMock()
        transport._spool_replayer = MagicMock()
        transport.stop()
        transport._poller.stop.assert_called_once_with()
        transport._spool_replayer.stop.assert_called_once()

    def test_stop_before_start_is_safe(self):
        transport, _ = _make_transport()
        transport.signal_stop()
        transport.stop()

    def test_spool_replay_send_single_chunk_attempt(self):
        transport, _ = _make_transport()
        with patch.object(adapter_mod, "_send_chunk", return_value=(False, 502, 3)) as mock_chunk:
            result = transport._spool_replay_send("55", "body", True, "lbl")
        assert result == (False, 502)
        mock_chunk.assert_called_once_with(FAKE_BOT_TOKEN, "55", "body", True)


class TestPauseFastPath:
    def _started(self, guard=None):
        transport, mocks = _make_transport(guard=guard)
        hooks = _hooks()
        transport._hooks = hooks
        return transport, mocks, hooks

    @pytest.mark.parametrize("text", ["/pause", " /PAUSE ", "/pause now"])
    def test_authorized_pause_requests_then_wakes(self, text):
        transport, mocks, hooks = self._started()
        order = []
        hooks.request_pause.side_effect = lambda name: order.append(("pause", name))
        hooks.wake.side_effect = lambda: order.append("wake")
        with patch.object(adapter_mod, "log") as mock_log:
            transport._on_update_queued(make_telegram_update(1, text))
        assert order == [("pause", "telegram"), "wake"]
        mock_log.assert_called_once_with("/pause detected — requesting interrupt")
        mocks["guard"].assert_called_once_with(int(FAKE_CHAT_ID))

    def test_unauthorized_pause_only_wakes(self):
        transport, _, hooks = self._started(guard=MagicMock(return_value=False))
        transport._on_update_queued(make_telegram_update(1, "/pause", from_id=999))
        hooks.request_pause.assert_not_called()
        hooks.wake.assert_called_once()

    def test_anonymous_pause_only_wakes(self):
        transport, mocks, hooks = self._started()
        transport._on_update_queued({"update_id": 1, "message": {"chat": {"id": 1}, "text": "/pause"}})
        hooks.request_pause.assert_not_called()
        mocks["guard"].assert_not_called()
        hooks.wake.assert_called_once()

    @pytest.mark.parametrize("update", [
        make_telegram_update(1, "hello"),
        make_telegram_update(1, "/paused"),
        {"update_id": 2},
        {"update_id": 3, "message": {"photo": [{"file_id": "x"}]}},
    ])
    def test_non_pause_only_wakes_without_guard(self, update):
        transport, mocks, hooks = self._started()
        transport._on_update_queued(update)
        hooks.request_pause.assert_not_called()
        mocks["guard"].assert_not_called()
        hooks.wake.assert_called_once()

    def test_guard_error_still_wakes_and_propagates(self):
        transport, _, hooks = self._started(guard=MagicMock(side_effect=RuntimeError("boom")))
        with pytest.raises(RuntimeError):
            transport._on_update_queued(make_telegram_update(1, "/pause"))
        hooks.wake.assert_called_once()
        hooks.request_pause.assert_not_called()

    def test_before_start_is_noop(self):
        transport, _ = _make_transport()
        transport._on_update_queued(make_telegram_update(1, "/pause"))

    def test_wake_fires_after_update_is_queued_on_real_poller(self):
        """The real poller queues before the callback, so a woken core always finds the update."""
        transport, _ = _make_transport()
        seen = []
        done = threading.Event()

        def wake():
            seen.append(transport._poller.has_pending())
            done.set()

        hooks = TransportHooks(wake=wake, request_pause=MagicMock())
        responses = iter([{"ok": True, "result": [make_telegram_update(1, "hi")]}])

        def fake_get_updates(token, offset):
            try:
                return next(responses)
            except StopIteration:
                time.sleep(0.05)
                return {"ok": True, "result": []}

        with patch("landline.transport.telegram.poller._telegram_api_get_updates", side_effect=fake_get_updates), \
             patch.object(adapter_mod, "OutboundSpoolReplayer"):
            transport.start(hooks)
            try:
                assert done.wait(5)
            finally:
                transport._poller.stop(join_timeout=2)
        assert seen == [True]
        assert [i.item_id for i in transport.drain()] == ["1"]


class TestNetworkOutageLatch:
    def test_fires_once_per_outage(self):
        latch = NetworkOutageLatch()
        with patch.object(health_mod, "send_network_alert") as mock_alert:
            latch.on_network_error(config.POLL_ERROR_ALERT_AFTER - 1)
            assert mock_alert.call_count == 0
            assert latch.outage_start_at is not None
            latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 1)
            latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 30)
        mock_alert.assert_called_once_with(config.POLL_ERROR_ALERT_AFTER + 1)

    def test_outage_start_anchored_once(self):
        latch = NetworkOutageLatch()
        with patch.object(health_mod.time, "time", return_value=1000.0):
            latch.on_network_error(10)
        with patch.object(health_mod.time, "time", return_value=2000.0):
            latch.on_network_error(20)
        assert latch.outage_start_at == 990.0

    def test_negative_outage_clamped(self):
        latch = NetworkOutageLatch()
        with patch.object(health_mod.time, "time", return_value=1000.0):
            latch.on_network_error(-5)
        assert latch.outage_start_at == 1000.0

    def test_recovery_resets(self):
        latch = NetworkOutageLatch()
        with patch.object(health_mod, "send_network_alert") as mock_alert:
            latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 1)
            latch.on_network_recovered()
            assert latch.outage_start_at is None and latch.alert_sent_at is None
            latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 5)
        assert mock_alert.call_count == 2

    def test_floor_allows_refire_after_interval(self):
        latch = NetworkOutageLatch()
        with patch.object(health_mod, "send_network_alert") as mock_alert:
            with patch.object(health_mod.time, "time", return_value=1000.0):
                latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 1)
            with patch.object(health_mod.time, "time",
                              return_value=1000.0 + config.NETWORK_ALERT_MIN_INTERVAL_SECONDS - 1):
                latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 2)
            with patch.object(health_mod.time, "time",
                              return_value=1000.0 + config.NETWORK_ALERT_MIN_INTERVAL_SECONDS):
                latch.on_network_error(config.POLL_ERROR_ALERT_AFTER + 3)
        assert mock_alert.call_count == 2


def _stale_real_poller(cursor=0, dedup=(), queued=()):
    """An unstarted real BackgroundPoller that reports a stale last poll."""
    poller = BackgroundPoller(token="t", initial_last_processed_update_id=cursor)
    poller.load_dedup_ids(list(dedup))
    poller.preload_queue(list(queued))
    poller._last_successful_poll_at = time.time() - config.POLL_STALE_ALERT_THRESHOLD_SECONDS - 60
    return poller


class TestCheckHealth:
    def test_noop_without_poller(self):
        transport, _ = _make_transport()
        transport.check_health()
        assert transport._poller_stale_recovery_count == 0

    def test_noop_when_fresh(self):
        factory = MagicMock()
        transport, _ = _make_transport(poller_factory=factory)
        old = MagicMock()
        old.last_successful_poll.return_value = time.time()
        transport._poller = old
        transport.check_health()
        factory.assert_not_called()
        assert transport._poller is old

    def test_swap_preserves_cursor_dedup_queue_and_outage(self):
        new_poller = MagicMock()
        new_poller.preload_queue.return_value = 2
        factory = MagicMock(return_value=new_poller)
        transport, _ = _make_transport(poller_factory=factory)
        queued = [{"update_id": 101, "message": {"text": "one"}}, {"update_id": 102, "message": {"text": "two"}}]
        old = _stale_real_poller(cursor=100, dedup=[99, 101], queued=queued)
        transport._poller = old
        transport._network_latch.outage_start_at = 555.0
        with patch.object(adapter_mod, "log") as adapter_log, patch.object(health_mod, "log") as health_log:
            transport.check_health()
        assert old._stop.is_set()
        kwargs = factory.call_args.kwargs
        assert kwargs["initial_last_processed_update_id"] == 100
        assert kwargs["initial_network_failure_start_at"] == 555.0
        assert kwargs["on_update_queued"] == transport._on_update_queued
        new_poller.load_dedup_ids.assert_called_once_with([99, 101, 101, 102])
        new_poller.preload_queue.assert_called_once_with(queued)
        new_poller.start.assert_called_once_with()
        assert transport._poller is new_poller
        assert transport._poller_stale_recovery_count == 1
        stall_line = adapter_log.call_args_list[0][0][0]
        assert stall_line.startswith("Poller stall detected (last successful poll ")
        assert stall_line.endswith("s ago) — replacing in-process")
        health_log.assert_called_once_with("Poller swap: forwarded 2 in-flight update(s) from old poller's queue")
        assert adapter_log.call_args_list[1][0][0].startswith("Poller replaced (reason=stale for ")
        assert adapter_log.call_args_list[1][0][0].endswith("s, recovery #1)")

    def test_swap_with_empty_queue_logs_no_forward(self):
        factory = MagicMock()
        transport, _ = _make_transport(poller_factory=factory)
        transport._poller = _stale_real_poller(dedup=[1])
        with patch.object(health_mod, "log") as health_log:
            transport.check_health()
        health_log.assert_not_called()
        factory.return_value.preload_queue.assert_not_called()
        factory.return_value.load_dedup_ids.assert_called_once_with([1])

    def test_new_poller_installed_before_start(self):
        transport, _ = _make_transport()
        new_poller = MagicMock()
        new_poller.start.side_effect = lambda: seen.append(transport._poller is new_poller)
        seen = []
        transport._poller_factory = MagicMock(return_value=new_poller)
        transport._poller = _stale_real_poller()
        transport.check_health()
        assert seen == [True]

    def test_rate_limited(self):
        factory = MagicMock()
        transport, _ = _make_transport(poller_factory=factory)
        transport._poller = _stale_real_poller()
        transport.check_health()
        factory.return_value.last_successful_poll.return_value = 0.0
        transport.check_health()
        assert factory.call_count == 1
        assert transport._poller_stale_recovery_count == 1

    def test_commit_after_swap_reaches_new_poller(self):
        new_poller = MagicMock()
        transport, _ = _make_transport(poller_factory=MagicMock(return_value=new_poller))
        transport._poller = _stale_real_poller()
        transport.check_health()
        transport.items_from_updates([{"update_id": 7}])
        new_poller.advance_processed_cursor.assert_called_once_with(7)

    def test_alert_fires_once_across_swaps(self):
        """The latch survives swaps: replacement pollers share the transport's latch callbacks."""
        factory = MagicMock()
        transport, _ = _make_transport(poller_factory=factory)
        with patch.object(health_mod, "send_network_alert") as mock_alert:
            for extra in (5, 30, 60):
                transport._poller = _stale_real_poller()
                transport._poller_stale_check_last_at = 0.0
                transport.check_health()
                factory.call_args.kwargs["on_network_error"](config.POLL_ERROR_ALERT_AFTER + extra)
        assert factory.call_count == 3
        assert mock_alert.call_count == 1
        assert factory.call_args.kwargs["initial_network_failure_start_at"] is not None


class TestDrainRobustness:
    """Triage failures are contained per update; stranger floods are bounded."""

    def test_triage_failure_releases_that_update_and_keeps_the_rest(self):
        transport, mocks = _make_transport()
        transport._poller = MagicMock()
        mocks["context"].persist_state.side_effect = [OSError("disk full"), None, None]
        updates = [
            make_telegram_update(5, "edited", is_edit=True),
            make_telegram_update(6, "hello"),
        ]
        with patch.object(adapter_mod, "log") as mock_log:
            items = transport.items_from_updates(updates)
        assert [item.item_id for item in items] == ["6"]
        transport._poller.discard_queued_ids.assert_called_once_with([5])
        logged = " ".join(str(c.args[0]) for c in mock_log.call_args_list)
        assert "releasing for re-delivery" in logged
        assert "edited" not in logged and "hello" not in logged

    def test_reject_replies_are_capped_per_drain(self):
        transport, mocks = _make_transport(guard=MagicMock(return_value=False))
        updates = [make_telegram_update(i, "spam", from_id=999) for i in range(1, config.MAX_QUEUED_UPDATES + 6)]
        items = transport.items_from_updates(updates)
        assert items == []
        assert mocks["reject"].call_count == config.MAX_QUEUED_UPDATES
        assert mocks["context"].state["last_update_id"] == config.MAX_QUEUED_UPDATES + 5

    def test_skips_do_not_count_toward_the_owner_item_budget(self):
        guard = MagicMock(side_effect=lambda user_id: user_id != 999)
        transport, _ = _make_transport(guard=guard)
        updates = [make_telegram_update(i, "msg %d" % i) for i in range(1, config.MAX_QUEUED_UPDATES + 1)]
        updates.append(make_telegram_update(100, "edit", is_edit=True))
        updates.append(make_telegram_update(101, "stranger", from_id=999))
        items = transport.items_from_updates(updates)
        assert len(items) == config.MAX_QUEUED_UPDATES
