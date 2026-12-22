"""Security audit round 1 (Landline): one regression test per finding, named after its id.

Web-chat-specific fixes (spool, sink, transport upkeep) are tested next to
their modules (``test_webchat_*.py``, ``test_r1_*`` names); this file holds the
core and Telegram ones.
"""

import time
from unittest.mock import MagicMock, patch

import pytest

from landline.config import MAX_QUEUED_UPDATES
from landline.orchestrator.daemon import DEAD_LETTER_NOTICE
from landline.tests.conftest import FAKE_CHAT_ID, FAKE_UNLOCK_PASSPHRASE, make_telegram_update
from landline.tests.fake_transport import FAKE_OWNER_CONVERSATION, FakeTransport, make_item
from landline.tests.test_core_without_telegram import _unlock, core  # noqa: F401 (fixture)
from landline.tests.test_telegram_adapter import _hooks, _make_transport
from landline.transport.base import InboundKind
from landline.transport.telegram.guard import is_allowed

SECOND_TRANSPORT = "second"


def add_second_transport(daemon):
    second = FakeTransport(name=SECOND_TRANSPORT, owner="second-owner")
    daemon._transports[SECOND_TRANSPORT] = second
    return second


class TestB1PoisonIsolation:
    def test_r1_b1_poison_item_never_blocks_the_other_transport(self, core, tmp_path):
        daemon, transport, run_claude = core
        _unlock(daemon)
        second = add_second_transport(daemon)
        poison = make_item("p1", kind=InboundKind.COMMAND, text="/poison",
                           transport_name=SECOND_TRANSPORT, conversation_id="second-owner", ack_ref=None)
        healthy = make_item("h1", text="hello from the owner")
        real_handle = daemon._command_router.handle

        def handle(text):
            if text == "/poison":
                raise RuntimeError("secret words")
            return real_handle(text)

        with patch.object(daemon._command_router, "handle", side_effect=handle):
            daemon._run_one_batch([poison, healthy])
        assert transport.committed_ids() == ["h1"]                # healthy one went through
        assert "hello from the owner" in run_claude.call_args.kwargs["message"]
        assert second.released_ids() == []
        assert second.committed_ids() == ["p1"]                    # dead-lettered after 3 solo tries
        assert second.texts_sent("second-owner") == [DEAD_LETTER_NOTICE]
        assert transport.texts_sent() == []                        # nothing to the primary owner
        daemon_log = (tmp_path / "daemon.log").read_text()
        assert "Dead-lettering item second:p1" in daemon_log
        assert "secret words" not in daemon_log

    def test_r1_b1_doctor_commits_before_it_launches(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True   # reply cannot be delivered
        doctor = make_item("d1", kind=InboundKind.COMMAND, text="/doctor check it", ack_ref=None)
        with patch("landline.runtime.commands.DOCTOR_SCRIPT", "/bin/echo"), \
             patch("landline.runtime.commands.subprocess.Popen") as popen:
            for _ in range(3):
                daemon._run_one_batch([doctor])
                if transport.committed_ids():
                    break
        assert popen.call_count == 1
        assert transport.committed_ids() == ["d1"]
        events = [event for event, _, _ in transport.events if event in ("commit", "send_text")]
        assert events[:2] == ["commit", "send_text"]

    def test_r1_b1_custom_command_commits_before_it_launches(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        transport.sink_for(FAKE_OWNER_CONVERSATION).fail_send_text = True
        item = make_item("c1", kind=InboundKind.COMMAND, text="/deploy now", ack_ref=None)
        with patch("landline.runtime.commands.CUSTOM_COMMANDS", {"/deploy": "/bin/echo"}), \
             patch("landline.runtime.commands.subprocess.Popen") as popen:
            for _ in range(3):
                daemon._run_one_batch([item])
                if transport.committed_ids():
                    break
        assert popen.call_count == 1
        assert transport.committed_ids() == ["c1"]


    def test_r1_b1_innocent_leftover_is_not_charged(self, core):
        """A launching command commits, then its reply fails: the other item must still run."""
        daemon, transport, run_claude = core
        _unlock(daemon)
        second = add_second_transport(daemon)
        second.sink_for("second-owner").fail_send_text = True
        doctor = make_item("d1", kind=InboundKind.COMMAND, text="/doctor x", ack_ref=None,
                           transport_name=SECOND_TRANSPORT, conversation_id="second-owner")
        healthy = make_item("h1", text="owner text")
        with patch("landline.runtime.commands.DOCTOR_SCRIPT", "/bin/echo"), \
             patch("landline.runtime.commands.subprocess.Popen") as popen:
            daemon._run_one_batch([doctor, healthy])
        assert popen.call_count == 1
        assert second.committed_ids() == ["d1"]
        assert transport.committed_ids() == ["h1"]
        assert transport.released_ids() == []


class TestS1ExpiryBeforeCommands:
    def test_r1_s1_expired_unlock_blocks_doctor_through_the_daemon(self, core):
        daemon, transport, _ = core
        _unlock(daemon)
        daemon._lock_manager._state["unlock_timestamp"] = time.time() - 10 ** 7
        with patch("landline.runtime.commands.DOCTOR_SCRIPT", "/bin/echo"), \
             patch("landline.runtime.commands.subprocess.Popen") as popen:
            daemon._process_item_batch([make_item(1, kind=InboundKind.COMMAND, text="/doctor x", ack_ref=None)])
        popen.assert_not_called()
        assert "after unlock" in transport.texts_sent()[0]


class TestS2OwnerChatOnly:
    def test_r1_s2_owner_in_another_chat_is_committed_silently(self, tmp_path):
        transport, mocks = _make_transport()
        items = transport.items_from_updates([
            make_telegram_update(5, "hi from a group", chat_id="-100777", from_id=int(FAKE_CHAT_ID)),
            make_telegram_update(6, "hi from home"),
        ])
        assert [item.item_id for item in items] == ["6"]
        assert mocks["context"].state["last_update_id"] == 5   # the skip committed itself
        mocks["reject"].assert_not_called()
        daemon_log = (tmp_path / "daemon.log").read_text()
        assert "non-owner chat: chat_id=-100777" in daemon_log
        assert "hi from a group" not in daemon_log

    def test_r1_s2_pause_from_another_chat_does_not_interrupt(self):
        transport, _ = _make_transport()
        hooks = _hooks()
        transport._hooks = hooks
        transport._on_update_queued(make_telegram_update(7, "/pause", chat_id="-100777",
                                                         from_id=int(FAKE_CHAT_ID)))
        hooks.request_pause.assert_not_called()
        hooks.wake.assert_called_once()
        transport._on_update_queued(make_telegram_update(8, "/pause"))
        hooks.request_pause.assert_called_once_with("telegram")


class TestN7LockedTextsCount:
    def test_r1_n7_ordinary_locked_texts_count_as_failed_guesses(self, core):
        daemon, _, _ = core
        daemon._process_item_batch([make_item(1, text="just chatting")])
        assert daemon._lock_manager._failed_unlock_attempts == 1
        daemon._process_item_batch([make_item(2, text=FAKE_UNLOCK_PASSPHRASE)])
        assert not daemon._lock_manager.is_locked
        assert "COUNTS as a failed guess" in type(daemon._lock_manager).try_silent_unlock.__doc__


class TestN8RealIntIdsOnly:
    @pytest.mark.parametrize("bad_id", [123.0, 123.9, True, "123.0", " 123", None, [123]])
    def test_r1_n8_guard_refuses_non_int_ids(self, bad_id):
        with patch("landline.transport.telegram.guard.keychain_get_status", return_value=("123,1", "ok")):
            assert is_allowed(bad_id) is False

    def test_r1_n8_guard_still_accepts_ints_and_digit_strings(self):
        with patch("landline.transport.telegram.guard.keychain_get_status", return_value=("123", "ok")):
            assert is_allowed(123) is True
            assert is_allowed("123") is True


class TestN10OverflowNotices:
    def test_r1_n10_every_transport_that_lost_items_is_told(self, core):
        daemon, transport, _ = core
        second = add_second_transport(daemon)
        items = [make_item(i, text="x") for i in range(MAX_QUEUED_UPDATES)]
        items += [make_item("s%d" % i, text="y", transport_name=SECOND_TRANSPORT,
                            conversation_id="second-owner") for i in range(3)]
        kept = daemon._apply_overflow_cap(items)
        assert len(kept) == MAX_QUEUED_UPDATES
        assert len(transport.texts_sent(FAKE_OWNER_CONVERSATION)) == 1
        assert second.texts_sent("second-owner") == transport.texts_sent(FAKE_OWNER_CONVERSATION)
        assert second.committed_ids() == ["s0", "s1", "s2"]

    def test_r1_n10_failure_log_line_is_capped(self, core, tmp_path):
        daemon, transport, _ = core
        sink = transport.sink_for(FAKE_OWNER_CONVERSATION)
        sink.send_text = MagicMock(side_effect=RuntimeError("x" * 20000))
        daemon._apply_overflow_cap([make_item(i, text="x") for i in range(MAX_QUEUED_UPDATES + 1)])
        lines = [line for line in (tmp_path / "daemon.log").read_text().splitlines() if "overflow" in line]
        assert lines and all(len(line) < 600 for line in lines)
        assert transport.committed_ids() == []


class TestR1OrderedSettlementTelegram:
    """Decision after round 1: no later Telegram update commits past an earlier unsettled one."""

    def build(self):
        from landline.tests.conftest import make_telegram_daemon, telegram_transport_of
        poller = MagicMock()
        poller.drain.return_value = []
        daemon = make_telegram_daemon(MagicMock(), poller_factory=lambda **kw: poller)
        transport = telegram_transport_of(daemon)
        transport.start(_hooks())
        cursor_values = []
        transport._context.persist_state = lambda state: cursor_values.append(state["last_update_id"])
        _unlock(daemon)
        return daemon, transport, poller, cursor_values

    def run_updates(self, daemon, transport, updates, failing_text, failures):
        items = transport.items_from_updates(updates)
        real_handle = daemon._command_router.handle
        remaining = {"count": failures}

        def handle(text):
            if text == failing_text and remaining["count"] > 0:
                remaining["count"] -= 1
                raise RuntimeError("boom")
            return real_handle(text)

        with patch.object(daemon._command_router, "handle", side_effect=handle), \
             patch("landline.orchestrator.daemon.save_state"):
            daemon._run_one_batch(items)

    def test_r1_ordered_earlier_poison_dead_lettered_before_later_commits(self):
        daemon, transport, poller, cursor_values = self.build()
        send_response = transport._send_response
        self.run_updates(daemon, transport,
                         [make_telegram_update(11, "/bogus1"), make_telegram_update(12, "/bogus2")],
                         failing_text="/bogus1", failures=99)
        assert cursor_values == [11, 12]            # never 12 before 11
        assert daemon.state["last_update_id"] == 12
        poller.discard_queued_ids.assert_not_called()
        notices = [c.args[2] for c in send_response.call_args_list if c.args[2] == DEAD_LETTER_NOTICE]
        assert notices == [DEAD_LETTER_NOTICE]

    def test_r1_ordered_later_command_cannot_skip_an_earlier_failing_text(self):
        daemon, transport, poller, cursor_values = self.build()
        # Commands run before texts, so 22 commits first; the cursor must wait for 21.
        cursor_while_21_unsettled = []

        def failing_dispatch(*args, **kwargs):
            cursor_while_21_unsettled.append(daemon.state.get("last_update_id", 0))
            raise RuntimeError("x")

        with patch.object(daemon, "_inject_and_dispatch", side_effect=failing_dispatch):
            self.run_updates(daemon, transport,
                             [make_telegram_update(21, "hello"), make_telegram_update(22, "/bogus")],
                             failing_text=None, failures=0)
        assert cursor_while_21_unsettled == [0, 0, 0, 0]   # batch + 3 solo tries; cursor waits
        # 22's commit is persisted as settled-ahead (r2 S5) without moving the
        # cursor; the cursor then jumps once, only after 21 settled.
        assert cursor_values == [0, 22]
        assert not transport._cursor.is_outstanding(21)
        replies = [c.args[2] for c in transport._send_response.call_args_list]
        assert replies == ["Unknown command: /bogus", DEAD_LETTER_NOTICE]

    def test_r1_ordered_transient_failure_then_both_in_order(self):
        daemon, transport, poller, cursor_values = self.build()
        send_response = transport._send_response
        self.run_updates(daemon, transport,
                         [make_telegram_update(31, "/bogus1"), make_telegram_update(32, "/bogus2")],
                         failing_text="/bogus1", failures=1)
        assert cursor_values == [31, 32]
        replies = [c.args[2] for c in send_response.call_args_list]
        assert replies == ["Unknown command: /bogus1", "Unknown command: /bogus2"]
        assert DEAD_LETTER_NOTICE not in replies
