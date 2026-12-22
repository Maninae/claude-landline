"""Spool disposal: removing files from the inbound spool (commit, reject, prune).

- ``unlink_spool_file`` + ``fsync_dir`` make a commit durable.
- ``reject_spool_file`` quarantines a malformed file in ``rejected/``, or
  unlinks it when it is ``sensitive`` (a possible passphrase is never kept).
- ``prune_rejected_dir`` keeps the newest ``MAX_REJECTED_FILES`` entries.
- Nothing here logs.

Python 3.9, stdlib only.
"""

import os
from pathlib import Path

from landline.transport.webchat.spool import MAX_REJECTED_FILES, REJECTED_DIRNAME


def reject_spool_file(inbound_dir: Path, filename: str, sensitive: bool = False) -> None:
    """Move one entry into ``rejected/`` (the link itself for a symlink); unlink if that
    fails or when ``sensitive`` (a possible passphrase is never kept)."""
    source = Path(inbound_dir) / filename
    if sensitive:
        try:
            os.unlink(str(source))
        except OSError:
            pass
        return
    try:
        os.replace(str(source), str(Path(inbound_dir) / REJECTED_DIRNAME / filename))
    except FileNotFoundError:
        return
    except OSError:
        try:
            os.unlink(str(source))
        except OSError:
            pass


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
