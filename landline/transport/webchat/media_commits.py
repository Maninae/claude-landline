"""Commit bookkeeping for spool files that make several items (a ``media`` message).

A ``media`` spool file becomes one ``InboundItem`` per attachment
(``<stem>#<index>``). The file may be unlinked only once EVERY item made from
it is committed; until then a commit is only recorded here.

- ``register`` runs at drain time with the file's full item count (first
  drain only; a redrain after a release keeps the existing record). A record
  whose count no longer matches belongs to a rewritten file and starts over.
- ``record_commit`` returns True when the file is now fully committed (the
  caller unlinks it). The index stays recorded even if the unlink then fails,
  so the core's commit retry lands on "fully committed" again and retries
  the unlink.
- ``is_committed`` lets a redrain skip items already done, so a release of
  one album photo redelivers only the uncommitted ones.
- In memory only: after a restart the whole file is redelivered (the same
  at-least-once rule as a one-item spool file).

Python 3.9, stdlib only.
"""

import threading
from typing import Dict, Iterable, Optional, Set, Tuple

from landline.transport.webchat import spool
from landline.transport.webchat.inbound_items import split_media_item_id


def spool_filename_for_item(item_id: str) -> str:
    """The spool filename an item came from (``<stem>.json``, whatever its index)."""
    parsed = split_media_item_id(item_id)
    stem = parsed[0] if parsed is not None else item_id
    return stem + spool.SPOOL_FILE_SUFFIX


class MultiItemCommits:
    """Per spool filename: how many items it made and which indices are committed."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: Dict[str, Tuple[int, Set[int]]] = {}

    def register(self, filename: str, item_count: int) -> None:
        with self._lock:
            record = self._records.get(filename)
            if record is None or record[0] != item_count:
                self._records[filename] = (item_count, set())

    def is_committed(self, item_id: str) -> bool:
        parsed = split_media_item_id(item_id)
        if parsed is None:
            return False
        with self._lock:
            record = self._records.get(parsed[0] + spool.SPOOL_FILE_SUFFIX)
            return record is not None and parsed[1] in record[1]

    def record_commit(self, item_id: str) -> bool:
        """Record one item's commit; True when its whole file may now be unlinked.

        A plain (one-item) id, or a media id with no record, is always True.
        """
        parsed = split_media_item_id(item_id)
        if parsed is None:
            return True
        with self._lock:
            record = self._records.get(parsed[0] + spool.SPOOL_FILE_SUFFIX)
            if record is None:
                return True
            total, committed = record
            committed.add(parsed[1])
            return len(committed) >= total

    def is_fully_committed(self, filename: str) -> bool:
        with self._lock:
            record = self._records.get(filename)
            return record is not None and len(record[1]) >= record[0]

    def forget(self, filename: str) -> None:
        with self._lock:
            self._records.pop(filename, None)

    def forget_missing(self, present_names: Iterable[str]) -> None:
        present = set(present_names)
        with self._lock:
            for filename in list(self._records):
                if filename not in present:
                    del self._records[filename]

    def committed_count(self, filename: str) -> Optional[int]:
        """Committed items for ``filename``, None when it has no record (tests, logs)."""
        with self._lock:
            record = self._records.get(filename)
            return None if record is None else len(record[1])
