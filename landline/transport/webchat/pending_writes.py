"""The web chat outbox: chat events still queued at stop survive to the next start.

The ordered writer (``background_writer``) is the "sent" point for web
output, so an event still queued when the daemon stops (the log was locked
or unwritable) would otherwise be lost even though its item is committed.

- Every content event is queued as a ``QueuedEvent``: a callable for the
  writer that also knows its own ``record`` (event type + fields). Typing
  events and lock notices (``meta.lock``) have no record: a lock state is
  only ever the core's CURRENT state, published fresh after a replay.
- At stop, ``persist_at_stop`` writes the records of every un-landed event,
  in order, to ``<chat_dir>/pending-writes.jsonl`` (0600; temp file created
  exclusively, then renamed; at most ``MAX_PENDING_FILE_BYTES``). It returns
  how many NEW records could not be saved (the caller raises one health alert).
- At start, ``replay_at_start`` queues the saved records on the owner sink in
  order, then a job that removes the file once they all landed. It runs
  before the open-turn repair.
- A saved file is trusted only when it is our own regular 0600 file (opened
  O_NONBLOCK | O_NOFOLLOW, so a planted FIFO or symlink cannot block or
  redirect), within the size cap, and each line is strict JSON (no NaN) of a
  type the sink itself writes. A REFUSED file is never deleted: it is renamed
  to ``pending-writes.unreadable-<ms>.jsonl`` (one health alert, caller). A
  read error (maybe transient) leaves it in place: replay is tried again at
  the next activation, and a stop appends new records after its lines. A
  malformed line is skipped (counted in the log). The temp file falls back to
  a unique name when the fixed one is occupied (even by a directory).
- A hard kill (SIGKILL, power loss) loses queued events, and one during a
  replay can duplicate events already replayed (``docs/transport.md``).

Python 3.9, stdlib only.
"""

import json
import os
import secrets
import stat
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from landline.runtime.logging import log
from landline.transport.webchat import event_log

PENDING_WRITES_FILENAME = "pending-writes.jsonl"
PENDING_WRITES_TMP_FILENAME = "pending-writes.jsonl.tmp"
UNREADABLE_OUTBOX_PATTERN = "pending-writes.unreadable-%013d.jsonl"
RECORD_FIELDS = frozenset({"body", "turn_id", "bubble_id", "meta"})
# Only what WebChatSink itself writes may be replayed (never user_msg, never typing).
SINK_RECORD_TYPES = frozenset({"bubble_final", "status", "notice", "turn_start", "turn_end", "ack"})
MAX_PENDING_FILE_BYTES = 128 * 1024 * 1024

# replay_at_start outcomes
OUTBOX_ABSENT = "absent"
OUTBOX_REPLAYED = "replayed"
OUTBOX_MOVED_ASIDE = "moved_aside"     # unreadable or refused, renamed, never deleted
OUTBOX_STUCK = "stuck"                 # refused AND could not be renamed: left in place
OUTBOX_RETRY = "retry"                 # a read error (maybe transient): left in place, tried again later


class OutboxRefused(Exception):
    """The saved outbox is not our own private regular file, or is too large."""


class QueuedEvent:
    """One queued append: ``append(event_type, **fields)`` when run, a record when saved."""

    def __init__(self, append: Callable[..., None], event_type: str, fields: Dict[str, Any]) -> None:
        self._append = append
        self.event_type = event_type
        self.fields = fields

    def __call__(self) -> None:
        self._append(self.event_type, **self.fields)

    def record(self) -> Optional[Dict[str, Any]]:
        if self.event_type not in SINK_RECORD_TYPES:
            return None
        meta = self.fields.get("meta")
        if isinstance(meta, dict) and "lock" in meta:
            return None
        record = {"type": self.event_type}
        record.update({key: value for key, value in self.fields.items() if value is not None})
        return record


def records_of(jobs: Iterable[Any]) -> List[Dict[str, Any]]:
    """The saveable records among un-landed writer jobs, in order."""
    records = []
    for job in jobs:
        record = job.record() if isinstance(job, QueuedEvent) else None
        if record is not None:
            records.append(record)
    return records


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
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(record, dict) or record.get("type") not in SINK_RECORD_TYPES:
        return None
    if set(record) - RECORD_FIELDS - {"type"}:
        return None
    if any(not isinstance(record.get(key), str) for key in ("body", "turn_id", "bubble_id") if key in record):
        return None
    meta = record.get("meta")
    if "meta" in record and (not isinstance(meta, dict) or "lock" in meta):
        return None
    return record


def encode_records(records: List[Dict[str, Any]]) -> Tuple[bytes, int]:
    """The file bytes for ``records``, cut to ``MAX_PENDING_FILE_BYTES``; returns (data, dropped)."""
    lines, total = [], 0
    for index, record in enumerate(records):
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8", "replace") + b"\n"
        if total + len(line) > MAX_PENDING_FILE_BYTES:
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


def append_records(chat_dir: Path, records: List[Dict[str, Any]]) -> None:
    """Append ``records`` to an outbox that exists but could not be read (old lines stay first)."""
    chat_dir = event_log.ensure_chat_dir(Path(chat_dir))
    data, _ = encode_records(records)
    fd = event_log.open_private_file(pending_path(chat_dir), os.O_WRONLY | os.O_APPEND | os.O_NONBLOCK)
    try:
        _write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)


def move_aside(chat_dir: Path) -> bool:
    """Rename an unreadable or refused outbox so it is kept but never replayed; True on success."""
    target = Path(chat_dir) / (UNREADABLE_OUTBOX_PATTERN % int(time.time() * 1000))
    try:
        os.rename(str(pending_path(chat_dir)), str(target))
        return True
    except OSError as rename_error:
        log("webchat: could not move the unreadable outbox aside: %s" % type(rename_error).__name__)
        return False


def persist_at_stop(chat_dir: Path, writers: Iterable[Any], replay_queued: bool) -> int:
    """Save every stopped writer's un-landed records; returns how many NEW records were lost.

    - When this run never replayed the saved outbox (it never became active),
      the old records stay first and the new ones follow. An old outbox that
      cannot be read is moved aside first, never overwritten.
    - Old records left on disk are never counted as lost.
    """
    new_records: List[Dict[str, Any]] = []
    for writer in writers:
        new_records.extend(records_of(writer.pending_jobs()))
    try:
        records = new_records
        if not replay_queued:
            try:
                records = load_records(chat_dir) + new_records
            except OutboxRefused:
                log("webchat: old outbox refused at stop; moving it aside")
                if not move_aside(chat_dir):
                    return len(new_records)
            except OSError as load_error:
                # Unreadable right now: never overwrite it; add the new records after its lines.
                log("webchat: old outbox unreadable at stop (%s); appending" % type(load_error).__name__)
                if new_records:
                    append_records(chat_dir, new_records)
                return 0
        elif not new_records and not pending_path(chat_dir).exists():
            return 0
        dropped = save_records(chat_dir, records)
        if records:
            log("webchat: saved %d undelivered chat event(s) for the next start" % (len(records) - dropped))
        return min(dropped, len(new_records))
    except Exception as save_error:
        log("webchat: could not save %d new undelivered chat event(s): %s"
            % (len(new_records), type(save_error).__name__))
        return len(new_records)


def remove_after_replay(chat_dir: Path) -> None:
    """Writer job after a replay: remove the outbox. Never raises, so it can never
    hold the writer's queue (an undeletable file, e.g. immutable, is only logged)."""
    try:
        save_records(chat_dir, [])
    except Exception as remove_error:
        log("webchat: could not remove the replayed outbox: %s" % type(remove_error).__name__)


def replay_at_start(chat_dir: Path, sink: Any) -> str:
    """Queue the saved outbox on ``sink`` (in order), then its removal; returns an OUTBOX_* outcome."""
    try:
        records = load_records(chat_dir)
    except OutboxRefused as refusal:
        log("webchat: the pending-writes outbox was refused (%s)" % refusal.args[0])
        return OUTBOX_MOVED_ASIDE if move_aside(chat_dir) else OUTBOX_STUCK
    except OSError as load_error:
        log("webchat: the pending-writes outbox could not be read (%s); trying again later"
            % type(load_error).__name__)
        return OUTBOX_RETRY
    if not records:
        if pending_path(chat_dir).exists():
            sink.writer.submit(lambda: remove_after_replay(chat_dir))
        return OUTBOX_ABSENT
    for record in records:
        fields = {key: record[key] for key in RECORD_FIELDS if key in record}
        sink.queue_event(record["type"], fields)
    sink.writer.submit(lambda: remove_after_replay(chat_dir))
    log("webchat: replaying %d chat event(s) saved at the last stop" % len(records))
    return OUTBOX_REPLAYED
