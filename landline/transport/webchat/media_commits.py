"""Commit bookkeeping for spool files that make several items (a ``media`` message).

A ``media`` spool file becomes one ``InboundItem`` per attachment
(``<stem>#<index>``). The file may be unlinked only once EVERY item made from
it is committed; until then a commit is only recorded here.

- ``register`` runs on every drain, BEFORE committed items are filtered out,
  with the file's identity (``(st_ino, st_mtime_ns, st_size)`` from the read)
  and its FULL item count. It returns the indices already committed for that
  exact file version, so the drain hands out only the others.
- The record is keyed on that identity: a redrain of the unchanged file after
  a release keeps every commit; a rewrite of the same name (new inode, mtime
  or size, or a different count) starts over with nothing committed.
- ``record_commit`` returns True when the file is now fully committed (the
  caller unlinks it). The index stays recorded even if the unlink then fails,
  so the core's commit retry lands on "fully committed" again and retries it.
- A record (memory or disk) with every index committed means the file is
  done: ``register`` returns all indices and ``drain_scan`` hands the name to
  the transport, which unlinks the file and the record.
- With an ``inbound_dir``, each partial commit is also saved under
  ``inbound/.commits/`` (``media_commit_store``), so a restart redelivers
  exactly the uncommitted items of the same file version. A failed save only
  weakens that to the at-least-once rule every spool file has.

Python 3.9, stdlib only.
"""

import threading
from pathlib import Path
from typing import Dict, FrozenSet, Iterable, NamedTuple, Optional, Set

from landline.transport.webchat import media_commit_store, spool
from landline.transport.webchat.inbound_items import split_media_item_id


def spool_filename_for_item(item_id: str) -> str:
    """The spool filename an item came from (``<stem>.json``, whatever its index)."""
    parsed = split_media_item_id(item_id)
    stem = parsed[0] if parsed is not None else item_id
    return stem + spool.SPOOL_FILE_SUFFIX


class CommitRecord(NamedTuple):
    """One spool file version: its identity, how many items it makes, which are committed."""

    identity: Optional[spool.FileIdentity]
    total: int
    committed: Set[int]


class MultiItemCommits:
    """Per spool filename: which file version was drained and which of its items are committed."""

    def __init__(self, inbound_dir: Optional[Path] = None) -> None:
        self._lock = threading.Lock()
        self._records: Dict[str, CommitRecord] = {}
        self._inbound_dir = Path(inbound_dir) if inbound_dir is not None else None

    def register(self, filename: str, identity: Optional[spool.FileIdentity], total: int) -> FrozenSet[int]:
        """Record the drained file version; return the indices already committed for it."""
        with self._lock:
            record = self._records.get(filename)
            if record is not None and record.identity == identity and record.total == total:
                return frozenset(record.committed)
            committed: Set[int] = set()
            if self._inbound_dir is not None and identity is not None:
                committed = set(media_commit_store.load_committed_indices(
                    self._inbound_dir, filename, identity, total))
            self._records[filename] = CommitRecord(identity, total, committed)
            return frozenset(committed)

    def record_commit(self, item_id: str) -> bool:
        """Record one item's commit; True when its whole file may now be unlinked.

        A plain (one-item) id, or a media id with no record, is always True.
        """
        parsed = split_media_item_id(item_id)
        if parsed is None:
            return True
        filename = parsed[0] + spool.SPOOL_FILE_SUFFIX
        with self._lock:
            record = self._records.get(filename)
            if record is None:
                return True
            record.committed.add(parsed[1])
            fully_committed = len(record.committed) >= record.total
            if not fully_committed and self._inbound_dir is not None and record.identity is not None:
                media_commit_store.save_committed_indices(
                    self._inbound_dir, filename, record.identity, record.total, record.committed)
            return fully_committed

    def is_fully_committed(self, filename: str) -> bool:
        with self._lock:
            record = self._records.get(filename)
            return record is not None and len(record.committed) >= record.total

    def forget(self, filename: str) -> None:
        """Drop the record of a file that was just unlinked (memory and disk)."""
        with self._lock:
            self._records.pop(filename, None)
            if self._inbound_dir is not None:
                media_commit_store.delete_record(self._inbound_dir, filename)

    def forget_missing(self, present_names: Iterable[str]) -> None:
        """Drop records whose spool file is gone (memory and disk)."""
        present = set(present_names)
        with self._lock:
            for filename in list(self._records):
                if filename not in present:
                    del self._records[filename]
            if self._inbound_dir is not None:
                media_commit_store.delete_records_except(self._inbound_dir, present)

    def committed_count(self, filename: str) -> Optional[int]:
        """Committed items for ``filename``, None when it has no record (tests, logs)."""
        with self._lock:
            record = self._records.get(filename)
            return None if record is None else len(record.committed)
