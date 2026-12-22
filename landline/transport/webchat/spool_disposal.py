"""Spool disposal: removing files from the inbound spool (commit, reject, prune).

- ``unlink_spool_file`` + ``fsync_dir`` make a commit durable.
- ``reject_spool_file`` deletes a malformed file (raising if it cannot) and writes a small record
  ``rejected/<ms>-<random>.json`` = ``{"reason", "rejected_at"}``. No content,
  no filename (it carries the client id) is ever kept: a rejected ``unlock``
  may hold a passphrase.
- ``prune_rejected_dir`` keeps the newest ``MAX_REJECTED_FILES`` records.
- Nothing here logs.

Python 3.9, stdlib only.
"""

import json
import os
import secrets
import time
from pathlib import Path

from landline.transport.webchat.spool import MAX_REJECTED_FILES, REJECTED_DIRNAME

REJECTION_RECORD_MODE = 0o600


def reject_spool_file(inbound_dir: Path, filename: str, reason: str) -> None:
    """Delete one spool entry (the link itself for a symlink) and record why.

    Raises:
        OSError: the delete failed (nothing is recorded; the caller retries later).

    The record write is best effort: the delete is what matters.
    """
    try:
        os.unlink(str(Path(inbound_dir) / filename))
    except FileNotFoundError:
        return
    write_rejection_record(Path(inbound_dir), reason)


def write_rejection_record(inbound_dir: Path, reason: str) -> None:
    now = time.time()
    record_name = "%013d-%s.json" % (int(now * 1000), secrets.token_hex(4))
    payload = json.dumps({"reason": reason, "rejected_at": round(now, 3)}).encode("ascii")
    try:
        fd = os.open(
            str(inbound_dir / REJECTED_DIRNAME / record_name),
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            REJECTION_RECORD_MODE,
        )
    except OSError:
        return
    try:
        os.fchmod(fd, REJECTION_RECORD_MODE)
        os.write(fd, payload)
    except OSError:
        pass
    finally:
        os.close(fd)


def prune_rejected_dir(inbound_dir: Path, keep: int = MAX_REJECTED_FILES) -> int:
    """Unlink all but the ``keep`` newest entries (by mtime) of ``rejected/``; returns the count removed."""
    rejected_dir = Path(inbound_dir) / REJECTED_DIRNAME
    entries = []
    with os.scandir(rejected_dir) as scan:
        for entry in scan:
            if entry.is_dir(follow_symlinks=False):
                continue
            try:
                entries.append((entry.stat(follow_symlinks=False).st_mtime, entry.name))
            except OSError:
                continue
    entries.sort(reverse=True)
    removed = 0
    for _, name in entries[keep:]:
        try:
            os.unlink(str(rejected_dir / name))
            removed += 1
        except OSError:
            pass
    return removed


def unlink_spool_file(inbound_dir: Path, filename: str) -> None:
    """Unlink one spool file (already gone is fine); other errors propagate."""
    try:
        os.unlink(str(Path(inbound_dir) / filename))
    except FileNotFoundError:
        pass


def fsync_dir(inbound_dir: Path) -> None:
    """fsync the spool directory so an unlink is durable."""
    dir_fd = os.open(str(inbound_dir), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
