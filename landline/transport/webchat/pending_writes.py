"""The web chat outbox: chat events still queued at stop survive to the next start.

The ordered writer (``background_writer``) is the "sent" point for web
output, so an event still queued when the daemon stops (the log was locked
or unwritable) would otherwise be lost even though its item is committed.

- Every content event is queued as a ``QueuedEvent``: a callable for the
  writer that also knows its own ``record`` (event type + fields, plus
  ``origin`` for an event mirrored from Telegram). Typing
  events and lock notices (``meta.lock``) have no record: a lock state is
  only ever the core's CURRENT state, published fresh after a replay.
- At stop, ``persist_at_stop`` writes the records of every un-landed event,
  in order, to ``<chat_dir>/pending-writes.jsonl`` (0600; temp file created
  exclusively, then renamed; at most ``MAX_PENDING_FILE_BYTES``). It returns
  how many NEW records could not be saved (the caller raises one health alert).
- At start, ``replay_at_start`` queues the saved records on the owner sink in
  order, then a job that removes the file once they all landed. It runs
  before the open-turn repair.
- What the file may contain and how it is read and written: ``outbox_store``.
  A REFUSED file is moved aside (one health alert, caller). A read error
  (maybe transient) leaves it in place: replay is retried from the poll tick
  with backoff (``output_lifecycle``), and a stop appends new records after
  its lines.
- A hard kill (SIGKILL, power loss) loses queued events, and one during a
  replay can duplicate events already replayed (``docs/transport.md``).

Python 3.9, stdlib only.
"""

from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

from landline.runtime.logging import log
from landline.transport.webchat import outbox_store
from landline.transport.webchat.outbox_store import (  # noqa: F401 (re-exported names)
    MAX_PENDING_FILE_BYTES,
    PENDING_WRITES_FILENAME,
    PENDING_WRITES_TMP_FILENAME,
    OutboxRefused,
)

# replay_at_start outcomes
OUTBOX_ABSENT = "absent"
OUTBOX_REPLAYED = "replayed"
OUTBOX_MOVED_ASIDE = "moved_aside"     # refused: renamed aside, never deleted
OUTBOX_STUCK = "stuck"                 # refused AND could not be renamed: left in place
OUTBOX_RETRY = "retry"                 # a read error (maybe transient): left in place, tried again later


class QueuedEvent:
    """One queued append: ``append(event_type, **fields)`` when run, a record when saved.

    ``origin`` None is the sink's own origin; a mirrored event (``"telegram"``)
    runs as ``append(event_type, origin=..., **fields)`` and saves its origin
    in the record, so a replay keeps the "via Telegram" label.
    """

    def __init__(self, append: Callable[..., None], event_type: str, fields: Dict[str, Any],
                 origin: Optional[str] = None) -> None:
        self._append = append
        self.event_type = event_type
        self.fields = fields
        self.origin = origin

    def __call__(self) -> None:
        if self.origin is None:
            self._append(self.event_type, **self.fields)
        else:
            self._append(self.event_type, origin=self.origin, **self.fields)

    def record(self) -> Optional[Dict[str, Any]]:
        if self.origin is None:
            if self.event_type not in outbox_store.SINK_RECORD_TYPES:
                return None
        elif (self.origin not in outbox_store.MIRROR_RECORD_ORIGINS
              or self.event_type not in outbox_store.MIRROR_RECORD_TYPES):
            return None
        meta = self.fields.get("meta")
        if isinstance(meta, dict) and "lock" in meta:
            return None
        record = {"type": self.event_type}
        if self.origin is not None:
            record["origin"] = self.origin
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
                records = outbox_store.load_records(chat_dir) + new_records
            except outbox_store.OutboxRefused:
                log("webchat: old outbox refused at stop; moving it aside")
                if not outbox_store.move_aside(chat_dir):
                    return len(new_records)
            except OSError as load_error:
                # Unreadable right now: never overwrite it; add the new records after its lines.
                log("webchat: old outbox unreadable at stop (%s); appending" % type(load_error).__name__)
                return outbox_store.append_records(chat_dir, new_records) if new_records else 0
        elif not new_records and not outbox_store.pending_path(chat_dir).exists():
            return 0
        dropped = outbox_store.save_records(chat_dir, records)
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
        outbox_store.save_records(chat_dir, [])
    except Exception as remove_error:
        log("webchat: could not remove the replayed outbox: %s" % type(remove_error).__name__)


def replay_at_start(chat_dir: Path, sink: Any) -> str:
    """Queue the saved outbox on ``sink`` (in order), then its removal; returns an OUTBOX_* outcome."""
    try:
        records = outbox_store.load_records(chat_dir)
    except outbox_store.OutboxRefused as refusal:
        log("webchat: the pending-writes outbox was refused (%s)" % refusal.args[0])
        return OUTBOX_MOVED_ASIDE if outbox_store.move_aside(chat_dir) else OUTBOX_STUCK
    except OSError as load_error:
        log("webchat: the pending-writes outbox could not be read (%s); trying again later"
            % type(load_error).__name__)
        return OUTBOX_RETRY
    if not records:
        if outbox_store.pending_path(chat_dir).exists():
            sink.writer.submit(lambda: remove_after_replay(chat_dir))
        return OUTBOX_ABSENT
    for record in records:
        fields = {key: record[key] for key in outbox_store.RECORD_FIELDS if key in record}
        sink.queue_event(record["type"], fields, origin=record.get("origin"))
    sink.writer.submit(lambda: remove_after_replay(chat_dir))
    log("webchat: replaying %d chat event(s) saved at the last stop" % len(records))
    return OUTBOX_REPLAYED
