"""Owner-message ledger: append-only JSONL of the owner's inbound text messages.

Opt-in (``owner_message_ledger_enabled`` in ``landline.json``, default off).
An external reader (e.g. a security scan) uses it as evidence of what the
owner actually asked for, independent of the agent's own transcript.

- Path: ``<WORKSPACE>/cache/owner-message-ledger/owner-messages__date=YYYY-MM-DD.jsonl``,
  date = daemon-local (``TIMEZONE``) date at receipt. Dir 0o700, file 0o600.
- One compact JSON object per line, keys exactly: ``schema``, ``received_at``,
  ``sent_at``, ``message_id``, ``chat_id``, ``text`` (capped at
  ``OWNER_MESSAGE_LEDGER_TEXT_MAX_CHARS``). Format is a contract with the
  reader: change it only with a ``schema`` bump.
- Caller (``orchestrator/batch.py:process_text_batch``) passes ONLY plain
  text messages that already passed the allowlist guard. Nothing the
  assistant produced ever reaches this module.
- Forwarded messages and messages sent via a bot are never recorded: they are
  someone else's words, not the owner's.
- Never follows a link: ``cache/`` and the ledger folder must be real
  directories (lstat) and the file is opened with ``O_NOFOLLOW``, so nothing
  can redirect the owner's text elsewhere (or onto a removable volume).
- Never blocks: the file lock is non-blocking; if another process holds it,
  the line is skipped and the error class logged.
- Never raises: a write failure is logged by exception class only (no text,
  no path) and message processing carries on.
- No pruning: one small file per day accumulates; the operator prunes.
- A Telegram re-delivery (cursor not advanced after a crash) can repeat a
  line; readers dedupe on ``(chat_id, message_id)``.
"""

import fcntl
import json
import os
import stat
import time
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple

from landline import config as _config
from landline.runtime.logging import log

LEDGER_FILENAME_PREFIX = "owner-messages__date="
LEDGER_FILENAME_SUFFIX = ".jsonl"
# Telegram fields that mark a message as someone else's words (forwarded, or sent via a bot).
NOT_OWNER_AUTHORED_KEYS = (
    "forward_origin",
    "forward_from",
    "forward_from_chat",
    "forward_sender_name",
    "forward_date",
    "forward_signature",
    "is_automatic_forward",
    "via_bot",
    "sender_business_bot",
)


class LedgerFolderNotSafe(OSError):
    """``cache/`` or the ledger folder is missing, a link, or not a directory."""


def _is_real_directory(path) -> bool:
    """lstat says a directory (a symlink is never followed)."""
    try:
        return stat.S_ISDIR(os.lstat(str(path)).st_mode)
    except OSError:
        return False


def _ensure_ledger_folder(ledger_dir) -> None:
    """Create the ledger folder (0o700) inside a real ``cache/``; refuse links anywhere on the way."""
    if not _is_real_directory(ledger_dir.parent):
        raise LedgerFolderNotSafe("cache folder missing or not a real directory")
    if not os.path.lexists(str(ledger_dir)):
        os.mkdir(str(ledger_dir), _config.OWNER_MESSAGE_LEDGER_DIR_MODE)
    if not _is_real_directory(ledger_dir):
        raise LedgerFolderNotSafe("ledger folder is not a real directory")
    os.chmod(str(ledger_dir), _config.OWNER_MESSAGE_LEDGER_DIR_MODE)


def _utc_iso_seconds(epoch_seconds: float) -> str:
    """Format an epoch as UTC ISO 8601 with a ``Z`` suffix, seconds precision."""
    return datetime.fromtimestamp(int(epoch_seconds), tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def ledger_path_for_epoch(epoch_seconds: float):
    """Return the ledger file path for the daemon-local date of ``epoch_seconds``."""
    local_date = datetime.fromtimestamp(epoch_seconds, tz=_config.TIMEZONE).strftime(
        "%Y-%m-%d"
    )
    return _config.OWNER_MESSAGE_LEDGER_DIR / (
        LEDGER_FILENAME_PREFIX + local_date + LEDGER_FILENAME_SUFFIX
    )


def build_ledger_record(
    message: Dict, text: str, received_at_epoch: float,
) -> Optional[Dict]:
    """Build one ledger record, or None if the message lacks an int id/chat id or is not the owner's own words."""
    if any(key in message for key in NOT_OWNER_AUTHORED_KEYS):
        return None
    message_id = message.get("message_id")
    chat_id = message.get("chat", {}).get("id")
    if isinstance(message_id, bool) or not isinstance(message_id, int):
        return None
    if isinstance(chat_id, bool) or not isinstance(chat_id, int):
        return None
    sent_epoch = message.get("date")
    sent_at = None
    if isinstance(sent_epoch, int) and not isinstance(sent_epoch, bool):
        sent_at = _utc_iso_seconds(sent_epoch)
    return {
        "schema": _config.OWNER_MESSAGE_LEDGER_SCHEMA,
        "received_at": _utc_iso_seconds(received_at_epoch),
        "sent_at": sent_at,
        "message_id": message_id,
        "chat_id": chat_id,
        "text": text[: _config.OWNER_MESSAGE_LEDGER_TEXT_MAX_CHARS],
    }


def record_owner_text_messages(
    text_updates: List[Tuple[Dict, int, str]],
    now_fn: Callable[[], float] = time.time,
) -> None:
    """Append one ledger line per allowlisted plain-text message; never raises.

    Args:
        text_updates: classifier ``(message, update_id, text)`` tuples, all
            already past the allowlist guard and none a slash command.
        now_fn: clock seam for tests; one receipt time is stamped per batch.
    """
    if not _config.OWNER_MESSAGE_LEDGER_ENABLED or not text_updates:
        return
    try:
        received_at_epoch = now_fn()
        records = []
        for message, _update_id, text in text_updates:
            record = build_ledger_record(message, text, received_at_epoch)
            if record is None:
                log("owner ledger: skipped a message (forwarded, via a bot, or without int ids)")
                continue
            records.append(record)
        if not records:
            return
        payload = "".join(
            json.dumps(record, separators=(",", ":")) + "\n" for record in records
        )
        _ensure_ledger_folder(_config.OWNER_MESSAGE_LEDGER_DIR)
        ledger_path = ledger_path_for_epoch(received_at_epoch)
        # Open the folder itself without following a link, then the file relative to it:
        # a folder swapped for a link after the lstat check is still never followed.
        dir_fd = os.open(
            str(ledger_path.parent), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
        )
        try:
            fd = os.open(
                ledger_path.name,
                os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK,
                _config.OWNER_MESSAGE_LEDGER_FILE_MODE,
                dir_fd=dir_fd,
            )
        finally:
            os.close(dir_fd)
        with os.fdopen(fd, "a", encoding="utf-8") as ledger_file:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise LedgerFolderNotSafe("ledger file is not a regular file")
            os.fchmod(fd, _config.OWNER_MESSAGE_LEDGER_FILE_MODE)
            # Non-blocking: a lock held elsewhere must never stall message processing.
            fcntl.flock(ledger_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            ledger_file.write(payload)
    except Exception as ledger_error:
        # Class name only: str(error) can carry the path, and never the text.
        log("owner ledger write failed: %s" % type(ledger_error).__name__)
