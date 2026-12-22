"""The web chat outbox: chat events still queued at stop survive to the next start.

The ordered writer (``background_writer``) is the "sent" point for web
output, so an event still queued when the daemon stops (the log was locked
or unwritable) would otherwise be lost even though its item is committed.

- Every content event is queued as a ``QueuedEvent``: a callable for the
  writer that also knows its own ``record`` (event type + fields). Typing
  events are ephemeral and have no record.
- At stop, ``persist_at_stop`` writes the records of every un-landed event,
  in order, to ``<chat_dir>/pending-writes.jsonl`` (0600, written to a temp
  file then renamed). It returns the count it could NOT save (the caller
  raises one health alert).
- At start, ``replay_at_start`` queues the saved records on the owner sink
  in order, then a job that removes the file once they all landed. It runs
  before the open-turn repair. A malformed line is skipped (counted in the
  log), never raised.
- A hard kill (SIGKILL, power loss) with events queued still loses them:
  only a clean stop writes the outbox.

Python 3.9, stdlib only.
"""

import json
import os
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

from landline.runtime.logging import log
from landline.transport.webchat import event_log

PENDING_WRITES_FILENAME = "pending-writes.jsonl"
PENDING_WRITES_TMP_FILENAME = "pending-writes.jsonl.tmp"
RECORD_FIELDS = frozenset({"body", "turn_id", "bubble_id", "meta"})
EPHEMERAL_RECORD_TYPES = frozenset({"typing"})
# A saved outbox larger than this is not replayed (logged); far above a long outage.
MAX_PENDING_FILE_BYTES = 128 * 1024 * 1024


class QueuedEvent:
    """One queued append: ``append(event_type, **fields)`` when run, a record when saved."""

    def __init__(self, append: Callable[..., None], event_type: str, fields: Dict[str, Any]) -> None:
        self._append = append
        self.event_type = event_type
        self.fields = fields

    def __call__(self) -> None:
        self._append(self.event_type, **self.fields)

    def record(self) -> Optional[Dict[str, Any]]:
        if self.event_type in EPHEMERAL_RECORD_TYPES:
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
    """The valid records of a saved outbox ([] when there is none). Raises on I/O errors."""
    path = pending_path(chat_dir)
    try:
        info = os.lstat(str(path))
    except FileNotFoundError:
        return []
    if info.st_size > MAX_PENDING_FILE_BYTES:
        log("webchat: pending-writes outbox too large to replay (%d bytes)" % info.st_size)
        return []
    fd = event_log.open_private_file(path, os.O_RDONLY)
    with os.fdopen(fd, "rb") as handle:
        lines = handle.read().splitlines()
    records, skipped = [], 0
    for line in lines:
        record = _parse_record(line)
        if record is None:
            skipped += 1
        else:
            records.append(record)
    if skipped:
        log("webchat: skipped %d malformed pending-writes line(s)" % skipped)
    return records


def _parse_record(line: bytes) -> Optional[Dict[str, Any]]:
    try:
        record = json.loads(line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(record, dict) or record.get("type") not in event_log.EVENT_TYPES:
        return None
    if set(record) - RECORD_FIELDS - {"type"}:
        return None
    if any(not isinstance(record.get(key), str) for key in ("body", "turn_id", "bubble_id") if key in record):
        return None
    if "meta" in record and not isinstance(record["meta"], dict):
        return None
    return record


def save_records(chat_dir: Path, records: List[Dict[str, Any]]) -> None:
    """Replace the outbox with ``records`` (removed when empty). Raises on failure."""
    chat_dir = event_log.ensure_chat_dir(Path(chat_dir))   # never write into a non-private dir
    path = pending_path(chat_dir)
    if not records:
        try:
            os.unlink(str(path))
        except FileNotFoundError:
            pass
        return
    tmp_path = chat_dir / PENDING_WRITES_TMP_FILENAME
    data = b"".join(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8", "replace")
                    + b"\n" for record in records)
    fd = event_log.open_private_file(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(str(tmp_path), str(path))


def persist_at_stop(chat_dir: Path, writers: Iterable[Any], replay_queued: bool) -> int:
    """Save every stopped writer's un-landed records; returns how many could NOT be saved.

    - When this run never replayed the saved outbox (it never became active),
      the old records stay first and the new ones follow.
    """
    records: List[Dict[str, Any]] = []
    for writer in writers:
        records.extend(records_of(writer.pending_jobs()))
    try:
        if not replay_queued:
            records = load_records(chat_dir) + records
        elif not records and not pending_path(chat_dir).exists():
            return 0
        save_records(chat_dir, records)
        if records:
            log("webchat: saved %d undelivered chat event(s) for the next start" % len(records))
        return 0
    except Exception as save_error:
        log("webchat: could not save %d undelivered chat event(s): %s"
            % (len(records), type(save_error).__name__))
        return len(records) or 1


def replay_at_start(chat_dir: Path, sink: Any) -> None:
    """Queue the saved outbox on ``sink`` (in order), then its removal (never raises)."""
    try:
        records = load_records(chat_dir)
    except Exception as load_error:
        log("webchat: could not read the pending-writes outbox: %s" % type(load_error).__name__)
        return
    if not records:
        return
    for record in records:
        fields = {key: record[key] for key in RECORD_FIELDS if key in record}
        sink.queue_event(record["type"], fields)
    sink.writer.submit(lambda: save_records(chat_dir, []))
    log("webchat: replaying %d chat event(s) saved at the last stop" % len(records))
