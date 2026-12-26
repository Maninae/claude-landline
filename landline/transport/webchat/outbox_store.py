"""The outbox file itself: load, save, append, move aside (stateless I/O).

``pending_writes`` decides WHEN the outbox is saved and replayed; this module
owns HOW the file is read and written, and what it trusts:

- Only our own regular 0600 file within ``MAX_PENDING_FILE_BYTES`` is read,
  opened O_NONBLOCK | O_NOFOLLOW (a planted FIFO or symlink cannot block or
  redirect). A symlink, or an open refused with EACCES / EPERM, is a REFUSAL
  (``OutboxRefused``), like a wrong owner, mode, type or size; any other
  error is a read error (``OSError``, maybe transient).
- Each line must be strict JSON (no NaN) of a type the sink itself writes,
  never carrying ``meta.lock``; a malformed line is skipped and counted. A
  line with ``origin`` must be a mirrored Telegram event (``origin``
  "telegram", types ``MIRROR_RECORD_TYPES``, no web receipt meta keys).
- Saves write a temp file created exclusively (falling back to a unique name
  when the fixed one is occupied) and rename it over the outbox. Saves and
  appends are capped at ``MAX_PENDING_FILE_BYTES``; what does not fit is
  returned as a count (the caller reports it lost).
- A refused file is renamed ``pending-writes.unreadable-<ms>.jsonl``, never deleted.

Python 3.9, stdlib only.
"""

import errno
import json
import os
import secrets
import stat
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from landline.runtime.logging import log
from landline.transport.webchat import event_log

PENDING_WRITES_FILENAME = "pending-writes.jsonl"
PENDING_WRITES_TMP_FILENAME = "pending-writes.jsonl.tmp"
UNREADABLE_OUTBOX_PATTERN = "pending-writes.unreadable-%013d.jsonl"
RECORD_FIELDS = frozenset({"body", "turn_id", "bubble_id", "meta"})
# Only what WebChatSink itself writes may be replayed (never user_msg, never typing).
SINK_RECORD_TYPES = frozenset({"bubble_final", "status", "notice", "turn_start", "turn_end", "ack"})
# Events mirrored from Telegram (``telegram_mirror``) carry their origin; nothing else may.
MIRROR_RECORD_ORIGINS = frozenset({"telegram"})
MIRROR_RECORD_TYPES = frozenset({"user_msg", "bubble_final", "status", "notice"})
# Meta keys a mirrored event never carries (web-only receipts and lock state).
MIRROR_FORBIDDEN_META_KEYS = frozenset({"lock", "client_msg_id", "undelivered", "delivered", "client_msg_ids"})
MAX_PENDING_FILE_BYTES = 128 * 1024 * 1024
# Opening the outbox failed for a reason that will not clear by retrying: refused, not a read error.
REFUSAL_ERRNOS = frozenset({errno.ELOOP, errno.EACCES, errno.EPERM})


class OutboxRefused(Exception):
    """The saved outbox is not our own private regular file, or is too large."""


def pending_path(chat_dir: Path) -> Path:
    return Path(chat_dir) / PENDING_WRITES_FILENAME


def load_records(chat_dir: Path) -> List[Dict[str, Any]]:
    """The valid records of a saved outbox ([] when there is none).

    Raises:
        OutboxRefused, OSError: the file is not trustworthy or not readable.
    """
    path = pending_path(chat_dir)
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return []
    except OSError as open_error:
        if open_error.errno in REFUSAL_ERRNOS:     # a symlink (ELOOP) or a file we may not read
            raise OutboxRefused(errno.errorcode.get(open_error.errno, "refused")) from None
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise OutboxRefused("not our regular file")
        if stat.S_IMODE(info.st_mode) != event_log.CHAT_FILE_MODE:
            raise OutboxRefused("not 0600")
        if info.st_size > MAX_PENDING_FILE_BYTES:
            raise OutboxRefused("too large")
        data = _read_all(fd, MAX_PENDING_FILE_BYTES + 1)
    finally:
        os.close(fd)
    records, skipped = [], 0
    for line in data.splitlines():
        record = _parse_record(line)
        if record is None:
            skipped += 1
        else:
            records.append(record)
    if skipped:
        log("webchat: skipped %d malformed pending-writes line(s)" % skipped)
    return records


def _read_all(fd: int, limit: int) -> bytes:
    chunks, total = [], 0
    while total < limit:
        chunk = os.read(fd, min(1 << 20, limit - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


def _reject_constant(name: str) -> None:
    raise ValueError("non-finite number")


def _parse_record(line: bytes) -> Optional[Dict[str, Any]]:
    try:
        record = json.loads(line.decode("utf-8"), parse_constant=_reject_constant)
    except (UnicodeDecodeError, ValueError, RecursionError):
        return None   # a deeply nested line raises RecursionError: skipped like any malformed line
    if not isinstance(record, dict) or not isinstance(record.get("type"), str):
        return None
    if "origin" in record and not isinstance(record["origin"], str):
        return None
    if "origin" in record:
        if record["origin"] not in MIRROR_RECORD_ORIGINS or record.get("type") not in MIRROR_RECORD_TYPES:
            return None
        meta = record.get("meta")
        if isinstance(meta, dict) and set(meta) & MIRROR_FORBIDDEN_META_KEYS:
            return None
    elif record.get("type") not in SINK_RECORD_TYPES:
        return None
    if set(record) - RECORD_FIELDS - {"type", "origin"}:
        return None
    if any(not isinstance(record.get(key), str) for key in ("body", "turn_id", "bubble_id") if key in record):
        return None
    meta = record.get("meta")
    if "meta" in record and (not isinstance(meta, dict) or "lock" in meta):
        return None
    return record


def encode_records(records: List[Dict[str, Any]], max_bytes: Optional[int] = None) -> Tuple[bytes, int]:
    """The file bytes for ``records``, cut to ``max_bytes`` (default the file cap); returns (data, dropped)."""
    limit = MAX_PENDING_FILE_BYTES if max_bytes is None else max_bytes
    lines, total = [], 0
    for index, record in enumerate(records):
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8", "replace") + b"\n"
        if total + len(line) > limit:
            return b"".join(lines), len(records) - index
        lines.append(line)
        total += len(line)
    return b"".join(lines), 0


def save_records(chat_dir: Path, records: List[Dict[str, Any]]) -> int:
    """Replace the outbox with ``records`` (removed when empty); returns how many did not fit.

    Raises on failure (nothing is replaced then).
    """
    chat_dir = event_log.ensure_chat_dir(Path(chat_dir))   # never write into a non-private dir
    path = pending_path(chat_dir)
    if not records:
        try:
            os.unlink(str(path))
        except FileNotFoundError:
            pass
        return 0
    data, dropped = encode_records(records)
    tmp_path, fd = _create_temp(chat_dir)
    try:
        try:
            _write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(str(tmp_path), str(path))
    except BaseException:
        _unlink_quietly(tmp_path)
        raise
    return dropped


def _create_temp(chat_dir: Path) -> Tuple[Path, int]:
    """A fresh private temp file: the fixed name, or a unique one when that name is occupied.

    Whatever sits at the fixed name (a planted FIFO, a file, a directory) is
    never opened: it is unlinked, and if that fails a unique name is used.
    """
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    tmp_path = chat_dir / PENDING_WRITES_TMP_FILENAME
    try:
        _unlink_quietly(tmp_path, missing_only=False)
        return tmp_path, event_log.open_private_file(tmp_path, flags)
    except OSError:
        unique_path = chat_dir / (PENDING_WRITES_TMP_FILENAME + "-" + secrets.token_hex(6))
        return unique_path, event_log.open_private_file(unique_path, flags)


def _unlink_quietly(path: Path, missing_only: bool = True) -> None:
    """Unlink ``path``; a missing file is fine. Other errors are swallowed unless ``missing_only`` is False."""
    try:
        os.unlink(str(path))
    except FileNotFoundError:
        pass
    except OSError:
        if not missing_only:
            raise


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def append_records(chat_dir: Path, records: List[Dict[str, Any]]) -> int:
    """Append ``records`` to an outbox that exists but could not be read (old lines stay first).

    Returns how many records did not fit under ``MAX_PENDING_FILE_BYTES`` (counted as lost).
    """
    chat_dir = event_log.ensure_chat_dir(Path(chat_dir))
    fd = event_log.open_private_file(pending_path(chat_dir), os.O_WRONLY | os.O_APPEND | os.O_NONBLOCK)
    try:
        room = max(0, MAX_PENDING_FILE_BYTES - os.fstat(fd).st_size)
        data, dropped = encode_records(records, room)
        _write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    return dropped


def move_aside(chat_dir: Path) -> bool:
    """Rename an unreadable or refused outbox so it is kept but never replayed; True on success."""
    target = Path(chat_dir) / (UNREADABLE_OUTBOX_PATTERN % int(time.time() * 1000))
    try:
        os.rename(str(pending_path(chat_dir)), str(target))
        return True
    except OSError as rename_error:
        log("webchat: could not move the unreadable outbox aside: %s" % type(rename_error).__name__)
        return False
