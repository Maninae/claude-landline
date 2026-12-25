"""One ``drain`` pass over the web chat spool: read, map, reject, throttle.

``WebChatTransport.drain`` lists the spool and hands the names here; this
module turns each file into an ``InboundItem`` or rejects it, and never raises
for a single file.

- A file it cannot judge is rejected (deleted, reason recorded) through
  ``spool_disposal``; a pause file is reported back so the transport can
  signal it once.
- A file whose rejection itself fails (an unwritable ``inbound/``) is not
  re-read or re-rejected on every loop: ``RejectRetryThrottle`` skips it for
  ``REJECT_RETRY_SECONDS`` and logs it once per name.
- A ``media`` file maps to one item per attachment. Its identity and FULL item
  count go to ``register_media_file`` first, which returns the indices already
  committed for that file version (a partly committed album after a release or
  a restart); those items are left out. A file whose items are ALL committed
  (an earlier unlink failed, or a complete record on disk) goes to
  ``finish_committed_file``, which unlinks it, instead of sitting in the spool.
- A failing ``register_media_file`` or ``finish_committed_file`` is contained
  (logged by class name): the file is then handed out whole, or retried next drain.
- Logs carry counts and kinds only, never text or filenames' content.

Python 3.9, stdlib only.
"""

import time
from pathlib import Path
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from landline.runtime.logging import log
from landline.transport.base import InboundItem
from landline.transport.webchat import spool, spool_disposal
from landline.transport.webchat.inbound_items import (
    DocumentNameLookup,
    item_from_message,
    items_from_message,
    split_media_item_id,
)

REJECT_RETRY_SECONDS = 60.0

# (spool filename, file identity, total item count) -> indices already committed.
RegisterMediaFile = Callable[[str, Optional[spool.FileIdentity], int], FrozenSet[int]]
# Unlink a spool file every item of which is already committed.
FinishCommittedFile = Callable[[str], None]


class RejectRetryThrottle:
    """Spool names whose rejection failed: skipped until their retry is due."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._retry_at: Dict[str, float] = {}
        self._stale_noticed: Set[str] = set()   # stale unlock files already answered with a notice

    def is_waiting(self, name: str) -> bool:
        retry_at = self._retry_at.get(name)
        return retry_at is not None and self._clock() < retry_at

    def record_failure(self, name: str, error: BaseException) -> None:
        if name not in self._retry_at:
            log("webchat: could not reject a spool file (%s); retrying it every %.0f s"
                % (type(error).__name__, REJECT_RETRY_SECONDS))
        self._retry_at[name] = self._clock() + REJECT_RETRY_SECONDS

    def first_stale_unlock_notice(self, stale_names: Sequence[str]) -> bool:
        """True when any stale unlock file here has not been answered yet (one notice per file)."""
        new_names = [name for name in stale_names if name not in self._stale_noticed]
        self._stale_noticed.update(new_names)
        return bool(new_names)

    def record_success(self, name: str) -> None:
        self._retry_at.pop(name, None)

    def forget_missing(self, present: Sequence[str]) -> None:
        present_names = set(present)
        for name in list(self._retry_at):
            if name not in present_names:
                del self._retry_at[name]
        self._stale_noticed &= present_names


def scan_spool_files(
    inbound_dir: Path,
    names: Sequence[str],
    is_in_flight: Callable[[str], bool],
    throttle: RejectRetryThrottle,
    document_name_lookup: Optional[DocumentNameLookup] = None,
    register_media_file: Optional[RegisterMediaFile] = None,
    finish_committed_file: Optional[FinishCommittedFile] = None,
) -> Tuple[List[Tuple[str, InboundItem]], List[str], List[str]]:
    """Read every name not in flight, oldest first.

    Returns:
        ``(name, item)`` pairs for the valid files (several per ``media``
        file, in attachment order; a name whose items are all committed
        already yields none), the names of pause files among them, and the
        names of ``unlock`` files rejected as stale.
    """
    throttle.forget_missing(names)
    found: List[Tuple[str, InboundItem]] = []
    pause_names: List[str] = []
    rejected_count = 0
    stale_unlocks: List[str] = []
    for name in names:
        if is_in_flight(name) or throttle.is_waiting(name):
            continue
        try:
            message = spool.read_spool_file(inbound_dir, name)
            if message.kind == spool.KIND_MEDIA:
                items = items_from_message(message, document_name_lookup)
            else:
                items = [item_from_message(message)]
        except FileNotFoundError:
            continue
        except Exception as rejection:
            reason = rejection.args[0] if isinstance(rejection, spool.SpoolRejected) else "unreadable"
            if reason == spool.STALE_UNLOCK_REASON:
                stale_unlocks.append(name)
            try:
                spool_disposal.reject_spool_file(inbound_dir, name, reason)
                throttle.record_success(name)
            except Exception as reject_error:
                throttle.record_failure(name, reject_error)
            rejected_count += 1
            continue
        if spool.is_pause_message(message):
            pause_names.append(name)
        committed: FrozenSet[int] = frozenset()
        if message.kind == spool.KIND_MEDIA and register_media_file is not None:
            try:
                committed = register_media_file(name, message.file_identity, len(items))
            except Exception as register_error:
                log("webchat: album commit lookup failed (%s); delivering the file whole"
                    % type(register_error).__name__)
                committed = frozenset()
        if items and len(committed) >= len(items):
            if finish_committed_file is not None:
                try:
                    finish_committed_file(name)
                except Exception as finish_error:
                    log("webchat: removing a fully committed spool file failed: %s"
                        % type(finish_error).__name__)
            continue
        for item in items:
            parsed = split_media_item_id(item.item_id)
            if parsed is not None and parsed[1] in committed:
                continue
            found.append((name, item))
    if rejected_count:
        log("webchat: rejected %d malformed spool file(s)" % rejected_count)
        try:
            spool_disposal.prune_rejected_dir(inbound_dir)
        except OSError as prune_error:
            log("webchat: pruning rejected/ failed: %s" % type(prune_error).__name__)
    if found:
        kind_counts: Dict[str, int] = {}
        for _, item in found:
            kind_counts[item.kind.value] = kind_counts.get(item.kind.value, 0) + 1
        log("webchat: drained %d item(s): %s" % (len(found), ", ".join(
            "%s=%d" % (kind, count) for kind, count in sorted(kind_counts.items()))))
    return found, pause_names, stale_unlocks
