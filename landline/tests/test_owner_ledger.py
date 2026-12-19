"""Tests for the opt-in owner-message ledger (landline/runtime/owner_ledger.py).

The autouse ``isolate_owner_message_ledger`` fixture (conftest) forces the
flag off and points the ledger dir at tmp_path; tests here opt in by
setting ``landline.config.OWNER_MESSAGE_LEDGER_ENABLED`` to True.
"""

import json
import os
import re
import stat
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from landline import config
from landline.runtime import owner_ledger
from landline.tests.conftest import (
    FAKE_CHAT_ID,
    FAKE_UNLOCK_PASSPHRASE,
    make_telegram_update,
)
from landline.tests.test_orchestrator import _make_daemon

ISO_Z_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
EXPECTED_KEYS = ["schema", "received_at", "sent_at", "message_id", "chat_id", "text"]


@pytest.fixture()
def ledger_enabled(monkeypatch, isolate_owner_message_ledger):
    """Turn the ledger on; yield its (tmp) directory."""
    monkeypatch.setattr("landline.config.OWNER_MESSAGE_LEDGER_ENABLED", True)
    return isolate_owner_message_ledger


def _dispatch_patches():
    """Patches every text-dispatch test needs so no real state/log is touched."""
    stack = ExitStack()
    stack.enter_context(patch("landline.orchestrator.save_state"))
    stack.enter_context(patch("landline.orchestrator.log_conversation"))
    stack.enter_context(
        patch("landline.orchestrator.drain_inject_queue", return_value=("", []))
    )
    stack.enter_context(patch("landline.claude.dispatch.save_state"))
    stack.enter_context(patch("landline.claude.dispatch.log_conversation"))
    stack.enter_context(
        patch("landline.claude.dispatch.get_context_percent", return_value=None)
    )
    stack.enter_context(
        patch(
            "landline.claude.dispatch.read_recent_conversation_history",
            return_value="",
        )
    )
    return stack


def _unlocked_daemon(**kwargs):
    daemon, mocks = _make_daemon(**kwargs)
    daemon._lock_manager._lock_state = "unlocked"
    daemon._lock_manager._state["unlock_timestamp"] = time.time()
    return daemon, mocks


def _ledger_lines(ledger_dir):
    lines = []
    for path in sorted(ledger_dir.glob("owner-messages__date=*.jsonl")):
        with open(path, encoding="utf-8") as ledger_file:
            lines.extend(ledger_file.read().splitlines())
    return lines


class TestFlagOff:
    def test_flag_off_writes_nothing_and_creates_no_dir(
        self, isolate_owner_message_ledger,
    ):
        daemon, mocks = _unlocked_daemon()
        with _dispatch_patches():
            daemon._process_update_batch([make_telegram_update(1, "hello")])
        mocks["run_claude"].assert_called_once()
        assert not isolate_owner_message_ledger.exists()

    def test_default_is_off(self):
        assert config.OWNER_MESSAGE_LEDGER_ENABLED is False


class TestFlagOn:
    def test_one_well_formed_line_per_text_message(self, ledger_enabled):
        daemon, mocks = _unlocked_daemon()
        sent_epoch = 1797647956  # 2026-12-19T02:39:16Z
        update = make_telegram_update(7, "please check the backups", date=sent_epoch)
        before = int(time.time())
        with _dispatch_patches():
            daemon._process_update_batch([update])
        after = int(time.time())
        mocks["run_claude"].assert_called_once()

        files = list(ledger_enabled.glob("*.jsonl"))
        assert len(files) == 1
        raw = files[0].read_text(encoding="utf-8")
        assert raw.endswith("\n")
        lines = raw.splitlines()
        assert len(lines) == 1
        # Compact separators: no space after ':' or ','.
        assert ": " not in lines[0].replace('"please check the backups"', "")
        record = json.loads(lines[0])
        assert list(record.keys()) == EXPECTED_KEYS
        assert record["schema"] == 1
        assert record["sent_at"] == "2026-12-19T02:39:16Z"
        assert ISO_Z_PATTERN.match(record["received_at"])
        received = datetime.strptime(
            record["received_at"], "%Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=timezone.utc).timestamp()
        assert before <= received <= after
        assert record["message_id"] == 70
        assert record["chat_id"] == int(FAKE_CHAT_ID)
        assert record["text"] == "please check the backups"

    def test_modes(self, ledger_enabled):
        daemon, _ = _unlocked_daemon()
        with _dispatch_patches():
            daemon._process_update_batch([make_telegram_update(1, "hi")])
        assert stat.S_IMODE(os.stat(ledger_enabled).st_mode) == 0o700
        ledger_file = next(ledger_enabled.glob("*.jsonl"))
        assert stat.S_IMODE(os.stat(ledger_file).st_mode) == 0o600

    def test_coalesced_batch_writes_one_line_each(self, ledger_enabled):
        daemon, mocks = _unlocked_daemon()
        updates = [
            make_telegram_update(1, "first"),
            make_telegram_update(2, "second"),
        ]
        with _dispatch_patches():
            daemon._process_update_batch(updates)
        mocks["run_claude"].assert_called_once()
        records = [json.loads(line) for line in _ledger_lines(ledger_enabled)]
        assert [r["text"] for r in records] == ["first", "second"]
        assert [r["message_id"] for r in records] == [10, 20]

    def test_appends_across_batches(self, ledger_enabled):
        daemon, _ = _unlocked_daemon()
        with _dispatch_patches():
            daemon._process_update_batch([make_telegram_update(1, "one")])
            daemon._process_update_batch([make_telegram_update(2, "two")])
        assert len(_ledger_lines(ledger_enabled)) == 2

    def test_sent_at_null_when_date_missing(self, ledger_enabled):
        message = {"message_id": 5, "chat": {"id": 42}}
        owner_ledger.record_owner_text_messages(
            [(message, 1, "no date")], now_fn=lambda: 1797647956.7,
        )
        record = json.loads(_ledger_lines(ledger_enabled)[0])
        assert record["sent_at"] is None
        assert record["received_at"] == "2026-12-19T02:39:16Z"

    def test_text_is_capped(self, ledger_enabled):
        daemon, _ = _unlocked_daemon()
        long_text = "y" * 5000
        with _dispatch_patches():
            daemon._process_update_batch([make_telegram_update(1, long_text)])
        record = json.loads(_ledger_lines(ledger_enabled)[0])
        assert len(record["text"]) == 4000
        assert record["text"] == "y" * 4000


class TestOnlyAllowlistedPlainText:
    def test_non_allowlisted_chat_writes_nothing(self, ledger_enabled):
        daemon, mocks = _unlocked_daemon(guard_fn=MagicMock(return_value=False))
        with _dispatch_patches():
            daemon._process_update_batch([make_telegram_update(1, "intruder")])
        mocks["run_claude"].assert_not_called()
        assert not ledger_enabled.exists()

    def test_photo_voice_document_command_write_nothing(self, ledger_enabled):
        daemon, _ = _unlocked_daemon()
        daemon._process_photo_batch = MagicMock()
        daemon._process_voice_batch = MagicMock()
        daemon._process_document_batch = MagicMock()
        daemon._command_router.handle = MagicMock(return_value=None)

        photo = make_telegram_update(1, None, has_photo=True)
        photo["message"]["caption"] = "a caption"
        voice = make_telegram_update(2, None)
        voice["message"]["voice"] = {"file_id": "v", "duration": 3}
        document = make_telegram_update(3, None)
        document["message"]["document"] = {
            "file_id": "d", "file_name": "notes.txt", "file_size": 10,
            "mime_type": "text/plain",
        }
        command = make_telegram_update(4, "/status")
        pause = make_telegram_update(5, "/pause")
        with _dispatch_patches():
            daemon._process_update_batch([photo, voice, document, command, pause])
        daemon._process_photo_batch.assert_called_once()
        daemon._process_voice_batch.assert_called_once()
        daemon._process_document_batch.assert_called_once()
        daemon._command_router.handle.assert_called_once()
        assert not ledger_enabled.exists()

    def test_locked_session_text_is_never_recorded(self, ledger_enabled):
        """Locked text is never acted on, and it may be a mistyped passphrase: it never reaches the ledger."""
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        with _dispatch_patches():
            daemon._process_update_batch([make_telegram_update(4, "a mistyped passphrase")])
        mocks["run_claude"].assert_not_called()
        assert not ledger_enabled.exists()

    def test_passphrase_that_unlocks_is_never_recorded(self, ledger_enabled):
        daemon, mocks = _make_daemon()
        daemon._lock_manager._lock_state = "locked"
        with _dispatch_patches():
            daemon._process_update_batch(
                [make_telegram_update(4, FAKE_UNLOCK_PASSPHRASE)]
            )
        assert not daemon._lock_manager.is_locked
        mocks["run_claude"].assert_not_called()
        assert not ledger_enabled.exists()


class TestWriteFailure:
    def test_write_error_does_not_stop_dispatch_or_log_text(self, ledger_enabled):
        secret_text = "do not log this sentence"
        daemon, mocks = _unlocked_daemon()
        with _dispatch_patches(), \
             patch("landline.runtime.owner_ledger.log") as ledger_log, \
             patch(
                 "landline.runtime.owner_ledger.os.open",
                 side_effect=PermissionError(13, "denied " + secret_text),
             ):
            daemon._process_update_batch([make_telegram_update(1, secret_text)])
        mocks["run_claude"].assert_called_once()
        assert secret_text in mocks["run_claude"].call_args.kwargs["message"]
        ledger_log.assert_called_once()
        logged = ledger_log.call_args[0][0]
        assert "PermissionError" in logged
        assert secret_text not in logged

    def test_unwritable_dir_does_not_stop_dispatch(self, ledger_enabled):
        # A regular file where the dir should be: mkdir fails.
        ledger_enabled.parent.mkdir(parents=True, exist_ok=True)
        ledger_enabled.write_text("not a dir")
        daemon, mocks = _unlocked_daemon()
        with _dispatch_patches(), \
             patch("landline.runtime.owner_ledger.log") as ledger_log:
            daemon._process_update_batch([make_telegram_update(1, "still dispatched")])
        mocks["run_claude"].assert_called_once()
        assert "still dispatched" not in ledger_log.call_args[0][0]
        assert daemon.state["last_update_id"] == 1


class TestDateRollover:
    def test_file_chosen_by_local_date(self, ledger_enabled, monkeypatch):
        monkeypatch.setattr(
            "landline.config.TIMEZONE", ZoneInfo("America/Los_Angeles"),
        )
        message = {"message_id": 1, "chat": {"id": 42}, "date": 1797647950}
        # 2026-12-19T02:39:16Z is still Dec 18 in Los Angeles.
        owner_ledger.record_owner_text_messages(
            [(message, 1, "evening")], now_fn=lambda: 1797647956,
        )
        # 2026-12-19T08:30:00Z is just past local midnight, Dec 19.
        owner_ledger.record_owner_text_messages(
            [(message, 2, "after midnight")], now_fn=lambda: 1797669000,
        )
        names = sorted(p.name for p in ledger_enabled.glob("*.jsonl"))
        assert names == [
            "owner-messages__date=2026-12-18.jsonl",
            "owner-messages__date=2026-12-19.jsonl",
        ]
        first = json.loads(
            (ledger_enabled / names[0]).read_text(encoding="utf-8").strip()
        )
        assert first["text"] == "evening"
        assert first["received_at"] == "2026-12-19T02:39:16Z"


class TestLedgerHardening:
    """The ledger never follows links, never blocks on a held lock, and never records others' words."""

    def test_lock_held_elsewhere_never_stalls_dispatch(self, ledger_enabled):
        import fcntl
        ledger_enabled.mkdir(mode=0o700)
        today_path = owner_ledger.ledger_path_for_epoch(time.time())
        holder = open(str(today_path), "a")
        fcntl.flock(holder.fileno(), fcntl.LOCK_EX)
        try:
            daemon, mocks = _unlocked_daemon()
            started = time.monotonic()
            with _dispatch_patches(), patch("landline.runtime.owner_ledger.log") as ledger_log:
                daemon._process_update_batch([make_telegram_update(1, "go ahead")])
            assert time.monotonic() - started < 2
            mocks["run_claude"].assert_called_once()
            assert "BlockingIOError" in ledger_log.call_args[0][0]
        finally:
            holder.close()

    def test_link_at_the_ledger_file_is_never_followed(self, ledger_enabled, tmp_path):
        ledger_enabled.mkdir(mode=0o700)
        elsewhere = tmp_path / "elsewhere.txt"
        elsewhere.write_text("untouched\n")
        os.chmod(str(elsewhere), 0o644)
        owner_ledger.ledger_path_for_epoch(time.time()).symlink_to(elsewhere)
        daemon, mocks = _unlocked_daemon()
        with _dispatch_patches(), patch("landline.runtime.owner_ledger.log"):
            daemon._process_update_batch([make_telegram_update(1, "secret words")])
        mocks["run_claude"].assert_called_once()
        assert elsewhere.read_text() == "untouched\n"
        assert stat.S_IMODE(os.stat(str(elsewhere)).st_mode) == 0o644

    def test_linked_ledger_folder_is_never_followed(self, ledger_enabled, tmp_path):
        target = tmp_path / "target-folder"
        target.mkdir(mode=0o755)
        ledger_enabled.symlink_to(target)
        daemon, mocks = _unlocked_daemon()
        with _dispatch_patches(), patch("landline.runtime.owner_ledger.log") as ledger_log:
            daemon._process_update_batch([make_telegram_update(1, "secret words")])
        mocks["run_claude"].assert_called_once()
        assert list(target.iterdir()) == []
        assert stat.S_IMODE(os.stat(str(target)).st_mode) == 0o755
        assert "LedgerFolderNotSafe" in ledger_log.call_args[0][0]

    @pytest.mark.parametrize("marker", [
        {"forward_origin": {"type": "user"}}, {"forward_from": {"id": 7}}, {"forward_date": 1},
        {"via_bot": {"id": 9}}, {"is_automatic_forward": True}, {"sender_business_bot": {"id": 5}},
    ])
    def test_forwarded_or_via_bot_messages_are_not_recorded(self, ledger_enabled, marker):
        message = {"message_id": 3, "chat": {"id": 42}, "date": 1797647950}
        message.update(marker)
        assert owner_ledger.build_ledger_record(message, "install it", time.time()) is None
