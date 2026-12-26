"""Audit round 2 nits: unlock/pass anywhere in a command word, no photo copy for a dropped
message, the pinned restart route never outliving its continuation, and a stopped task.
"Primary" plays Telegram and "other" the web chat in the restart tests. Synthetic content."""

import os
import time
from unittest.mock import patch

import pytest

from landline.claude.pump import StreamPump
from landline.config import RESTART_CONTINUATION_MAX_ATTEMPTS
from landline.orchestrator import restart as restart_module
from landline.runtime.owner_mirror import mirrored_command_text
from landline.tests.fake_transport import make_item
from landline.tests.test_conversation_routing import (  # noqa: F401
    dispatched_sink,
    two_transport_core,
    write_trigger,
)
from landline.tests.test_mirror_media import synthetic_jpeg
from landline.tests.test_pump_cli_captures import FIXTURE, replay
from landline.tests.webchat_helpers import make_chat_dir
from landline.transport.base import MirroredAttachment, MirroredOwnerMessage
from landline.transport.webchat import telegram_mirror as telegram_mirror_module
from landline.transport.webchat.sink import WebChatSink
from landline.transport.webchat.telegram_mirror import TelegramMirror

TELEGRAM_ROUTE = {"transport": "primary", "conversation_id": "p-owner"}


# n1: a word with "unlock" or "pass" ANYWHERE mirrors as the fixed placeholder.

@pytest.mark.parametrize("typed", [
    "/passSECRETunlock", "/pass_hunter2_unlock now", "/passcodeSECRETunlockdoor",
    "/unlock:pw", "/unlockpw", "/UNLOCK hunter2", "/pass", "/setpassword=x", "/xunlockx",
])
def test_unlock_or_pass_anywhere_in_the_word_mirrors_the_placeholder(typed):
    assert mirrored_command_text(typed) == "/command"


# n6: a mirrored message dropped by the queue bound never copies its photo.

def test_a_dropped_photo_message_copies_nothing(tmp_path):
    chat_dir = make_chat_dir(tmp_path)
    sink = WebChatSink(chat_dir, "owner")
    mirror = TelegramMirror(sink, chat_dir, lambda: "unlocked", lambda: False)
    photo = tmp_path / "cached.jpg"
    photo.write_bytes(synthetic_jpeg())
    os.chmod(str(photo), 0o600)
    with patch.object(sink.writer, "_ensure_thread"), \
            patch.object(telegram_mirror_module, "MIRROR_MAX_PENDING_WRITES", 1):
        sink.send_text("a stuck web reply")        # the queue is now at the bound
        mirror.owner_message("telegram:1", MirroredOwnerMessage(
            mirror_id="tg-1", text=None, attachments=(MirroredAttachment("photo", local_path=str(photo)),)))
    assert sink.writer.pending_count == 1
    assert not (chat_dir / "media").exists() or [n for n in os.listdir(str(chat_dir / "media")) if n != ".tmp"] == []
    sink.writer.stop()


# n7: the pin is dropped whenever its continuation is consumed, replaced, poisoned or removed.

def locked_start_with_a_telegram_continuation(build, tmp_path):
    write_trigger(tmp_path, "telegram-asked restart finished")
    daemon = build({"last_update_id": 0, "last_turn_route": dict(TELEGRAM_ROUTE)})
    daemon._lock_manager._lock_state = "locked"
    restart_module.handle_restart_continuation(daemon)
    assert daemon.state["restart_continuation_route"] == TELEGRAM_ROUTE
    daemon._lock_manager._lock_state = "unlocked"
    daemon._lock_manager._state["unlock_timestamp"] = time.time()
    return daemon


def web_asked_restart_goes_to(daemon, build, tmp_path, run_claude):
    daemon._process_item_batch([make_item(7, text="deploy please", transport_name="other", conversation_id="o-owner")])
    write_trigger(tmp_path, "web-asked deploy finished")   # the deploy script overwrites the trigger
    restarted = build(dict(daemon.state))
    run_claude.reset_mock()
    restart_module.handle_restart_continuation(restarted)
    return dispatched_sink(run_claude).transport_name, restarted


def test_a_replaced_trigger_ignores_the_old_pin(two_transport_core, tmp_path):  # noqa: F811
    build, primary, other, run_claude, _ = two_transport_core
    daemon = locked_start_with_a_telegram_continuation(build, tmp_path)
    transport_name, restarted = web_asked_restart_goes_to(daemon, build, tmp_path, run_claude)
    assert transport_name == "other"
    assert "restart_continuation_route" not in restarted.state


def test_a_poisoned_trigger_drops_the_pin(two_transport_core, tmp_path):  # noqa: F811
    build, primary, other, run_claude, _ = two_transport_core
    daemon = locked_start_with_a_telegram_continuation(build, tmp_path)
    with patch.object(daemon, "_inject_and_dispatch", side_effect=RuntimeError("boom")):
        for _ in range(RESTART_CONTINUATION_MAX_ATTEMPTS):
            with pytest.raises(RuntimeError):
                restart_module.handle_restart_continuation(daemon)
    assert "restart_continuation_route" not in daemon.state
    assert web_asked_restart_goes_to(daemon, build, tmp_path, run_claude)[0] == "other"


@pytest.mark.parametrize("how", ["emptied", "removed"])
def test_an_emptied_or_removed_trigger_drops_the_pin(two_transport_core, tmp_path, how):  # noqa: F811
    build, primary, other, run_claude, _ = two_transport_core
    daemon = locked_start_with_a_telegram_continuation(build, tmp_path)
    trigger = tmp_path / "cache" / "restart-continuation.txt"
    if how == "emptied":
        trigger.write_text("")
    else:
        trigger.unlink()
    restart_module.handle_restart_continuation(daemon)
    assert "restart_continuation_route" not in daemon.state
    assert web_asked_restart_goes_to(daemon, build, tmp_path, run_claude)[0] == "other"


def test_the_same_kept_trigger_still_uses_its_pin(two_transport_core, tmp_path):  # noqa: F811
    build, primary, other, run_claude, _ = two_transport_core
    daemon = locked_start_with_a_telegram_continuation(build, tmp_path)
    daemon._process_item_batch([make_item(8, text="hi", transport_name="other", conversation_id="o-owner")])
    restart_module.handle_restart_continuation(daemon)   # same payload as when it was pinned
    assert dispatched_sink(run_claude) is primary.sink_for("p-owner")
    assert "restart_continuation_route" not in daemon.state


# n8: a task stopped by a turn owes no report (real capture "kill").

def test_a_stopped_task_leaves_nothing_queued():
    _, handles, left = replay(FIXTURE["orderings"]["kill"])
    assert left == 0 and all(handle.done.is_set() for _, handle in handles)
    assert StreamPump is not None
