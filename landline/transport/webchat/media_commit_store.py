"""On-disk commit records for partly committed ``media`` spool files, so a restart keeps them.

One record per spool file that has at least one committed item and is not fully committed yet:
``inbound/.commits/<spool filename>`` (dir 0700, file 0600), JSON
``{"v": 1, "ino", "mtime_ns", "size", "total", "committed": [index, ...]}``.

- The record names the exact file version it belongs to (inode, mtime_ns, size): a
  rewritten spool file never inherits another version's commits.
- Written atomically (temp file in the same dir, then ``os.replace``). A write failure
  is logged by class name and swallowed: the only cost is that a restart redelivers a
  committed item (the at-least-once rule every spool file already has).
- Read defensively: a symlink, a non-regular or foreign file, an oversize, malformed or
  out-of-range record is ignored (the file is then delivered as if nothing was committed).
- The dir is a dotdir, so neither Landline's spool listing nor the web app ever treats it as a spool file.
- Holds only item indices and stat numbers: no text, no media ids.

Python 3.9, stdlib only.
"""

import json
import os
import secrets
import stat
from pathlib import Path
from typing import FrozenSet, Iterable

from landline.runtime.logging import log
from landline.transport.webchat import spool

COMMITS_DIRNAME = ".commits"
COMMIT_RECORD_VERSION = 1
COMMIT_RECORD_MODE = 0o600
MAX_COMMIT_RECORD_BYTES = 4096


def commits_dir(inbound_dir: Path) -> Path:
    return Path(inbound_dir) / COMMITS_DIRNAME


def load_committed_indices(inbound_dir: Path, filename: str, identity: spool.FileIdentity,
                           total: int) -> FrozenSet[int]:
    """Committed indices recorded for this exact file version, or an empty set."""
    if not spool.SPOOL_FILENAME_PATTERN.fullmatch(filename):
        return frozenset()
    path = commits_dir(inbound_dir) / filename
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return frozenset()
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077 \
                or info.st_size > MAX_COMMIT_RECORD_BYTES:
            return frozenset()
        raw_bytes = os.read(fd, MAX_COMMIT_RECORD_BYTES + 1)
    except OSError:
        return frozenset()
    finally:
        os.close(fd)
    try:
        record = json.loads(raw_bytes.decode("ascii"))
    except (UnicodeDecodeError, ValueError):
        return frozenset()
    if not isinstance(record, dict) or record.get("v") != COMMIT_RECORD_VERSION:
        return frozenset()
    if (record.get("ino"), record.get("mtime_ns"), record.get("size")) != tuple(identity) \
            or record.get("total") != total:
        return frozenset()
    committed = record.get("committed")
    if not isinstance(committed, list) or not all(
            isinstance(index, int) and not isinstance(index, bool) and 0 <= index < total for index in committed):
        return frozenset()
    return frozenset(committed)


def save_committed_indices(inbound_dir: Path, filename: str, identity: spool.FileIdentity, total: int,
                           committed: Iterable[int]) -> None:
    """Atomically write the record for one file version (never raises)."""
    try:
        directory = commits_dir(inbound_dir)
        spool.ensure_private_subdir(directory)
        payload = json.dumps({
            "v": COMMIT_RECORD_VERSION,
            "ino": identity[0],
            "mtime_ns": identity[1],
            "size": identity[2],
            "total": total,
            "committed": sorted(committed),
        }).encode("ascii")
        temp_path = directory / (".%s.%s.tmp" % (filename, secrets.token_hex(4)))
        fd = os.open(str(temp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, COMMIT_RECORD_MODE)
        try:
            os.write(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(str(temp_path), str(directory / filename))
    except Exception as save_error:
        log("webchat: saving an album commit record failed: %s" % type(save_error).__name__)


def delete_record(inbound_dir: Path, filename: str) -> None:
    """Remove one record (never raises; a leftover is swept by ``delete_records_except``)."""
    try:
        os.unlink(str(commits_dir(inbound_dir) / filename))
    except FileNotFoundError:
        pass
    except OSError as delete_error:
        log("webchat: removing an album commit record failed: %s" % type(delete_error).__name__)


def delete_records_except(inbound_dir: Path, present_names: Iterable[str]) -> None:
    """Remove records (and stale temp files) whose spool file is gone (never raises)."""
    present = set(present_names)
    try:
        with os.scandir(str(commits_dir(inbound_dir))) as entries:
            stale = [entry.name for entry in entries
                     if entry.name not in present and not entry.is_dir(follow_symlinks=False)]
    except OSError:
        return
    for name in stale:
        delete_record(inbound_dir, name)


def has_record(inbound_dir: Path, filename: str) -> bool:
    """True when a record file exists (tests and logs)."""
    return os.path.lexists(str(commits_dir(inbound_dir) / filename))
