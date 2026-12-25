"""On-disk commit records for partly committed ``media`` spool files, so a restart keeps them.

One record per spool file that has at least one committed item and is not fully committed yet:
``inbound/.commits/<spool filename>`` (dir 0700, file 0600), JSON
``{"v": 1, "ino", "mtime_ns", "size", "total", "committed": [index, ...]}``.

- The record names the exact file version it belongs to (inode, mtime_ns, size) and its
  item count: a rewritten spool file never inherits another version's commits.
- ``.commits`` is a private dir like ``.tmp`` and ``rejected`` (``spool.ensure_spool_dirs``
  creates and checks it; a symlink there makes the transport inert). Every record
  operation also goes through one ``O_DIRECTORY | O_NOFOLLOW`` fd of it, re-checked
  (real dir, ours, 0700), so nothing here ever reads, writes or deletes outside it.
- Written atomically (temp file in the same dir, then rename). A write failure is logged
  by class name and swallowed: the only cost is that a restart redelivers a committed
  item (the at-least-once rule every spool file already has).
- Read defensively: a symlink, a non-regular or foreign file, an oversize record (checked
  before parsing), malformed JSON (deep nesting included), wrong types, a different file
  version, duplicate or out-of-range indices: all treated as no record (logged by class
  name when the record exists but is unusable). Never raises.
- A record listing every index is "all committed": the caller finishes the job
  (``media_commits`` / ``drain_scan``) by unlinking the spool file and the record.
- Holds only item indices and stat numbers: no text, no media ids.

Python 3.9, stdlib only.
"""

import json
import os
import secrets
import stat
from pathlib import Path
from typing import FrozenSet, Iterable, Optional

from landline.runtime.logging import log
from landline.transport.webchat import spool

COMMITS_DIRNAME = spool.COMMITS_DIRNAME
COMMIT_RECORD_VERSION = 1
COMMIT_RECORD_MODE = 0o600
MAX_COMMIT_RECORD_BYTES = 4096
COMMITS_DIR_OPEN_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


class UnusableCommitRecord(Exception):
    """A record file exists but cannot be trusted (only its class name is ever logged)."""


def commits_dir(inbound_dir: Path) -> Path:
    return Path(inbound_dir) / COMMITS_DIRNAME


def open_commits_dir(inbound_dir: Path, create: bool) -> Optional[int]:
    """A verified fd of ``inbound/.commits`` (caller closes), None when it does not exist.

    Raises:
        PermissionError: a symlink, a non-directory, another owner, or group/other bits.
    """
    path = commits_dir(inbound_dir)
    if create:
        spool.ensure_private_subdir(path)
    try:
        fd = os.open(str(path), COMMITS_DIR_OPEN_FLAGS)
    except FileNotFoundError:
        return None
    except OSError as open_error:
        # O_NOFOLLOW on a symlink gives ELOOP (or ENOTDIR): a refusal, never a follow.
        raise PermissionError("commit record dir is not a real directory") from open_error
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        os.close(fd)
        raise PermissionError("commit record dir is not private")
    return fd


def is_plain_int(value: object) -> bool:
    return type(value) is int   # bool and float never pass


def parse_record(raw_bytes: bytes, identity: spool.FileIdentity, total: int) -> Optional[FrozenSet[int]]:
    """Committed indices from one record's bytes, None for a different file version.

    Raises:
        UnusableCommitRecord, or anything ``json`` raises (RecursionError, ...): an untrustworthy record.
    """
    if len(raw_bytes) > MAX_COMMIT_RECORD_BYTES:
        raise UnusableCommitRecord("oversize")
    record = json.loads(raw_bytes.decode("ascii"))
    if not isinstance(record, dict) or not is_plain_int(record.get("v")) \
            or record["v"] != COMMIT_RECORD_VERSION:
        raise UnusableCommitRecord("shape")
    stat_key = (record.get("ino"), record.get("mtime_ns"), record.get("size"), record.get("total"))
    if not all(is_plain_int(number) for number in stat_key):
        raise UnusableCommitRecord("types")
    if stat_key != tuple(identity) + (total,):
        return None   # another file version: start over
    committed = record.get("committed")
    if not isinstance(committed, list) or len(committed) > total or not all(
            is_plain_int(index) and 0 <= index < total for index in committed) \
            or len(set(committed)) != len(committed):
        raise UnusableCommitRecord("indices")
    return frozenset(committed)


def load_committed_indices(inbound_dir: Path, filename: str, identity: spool.FileIdentity,
                           total: int) -> FrozenSet[int]:
    """Committed indices recorded for this exact file version, or an empty set (never raises)."""
    if not spool.SPOOL_FILENAME_PATTERN.fullmatch(filename):
        return frozenset()
    try:
        dir_fd = open_commits_dir(inbound_dir, create=False)
        if dir_fd is None:
            return frozenset()
        try:
            try:
                fd = os.open(filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
            except FileNotFoundError:
                return frozenset()
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077 \
                        or info.st_size > MAX_COMMIT_RECORD_BYTES:
                    raise UnusableCommitRecord("file")
                raw_bytes = os.read(fd, MAX_COMMIT_RECORD_BYTES + 1)
            finally:
                os.close(fd)
        finally:
            os.close(dir_fd)
        committed = parse_record(raw_bytes, identity, total)
    except Exception as load_error:
        log("webchat: ignoring an album commit record: %s" % type(load_error).__name__)
        return frozenset()
    return committed if committed is not None else frozenset()


def save_committed_indices(inbound_dir: Path, filename: str, identity: spool.FileIdentity, total: int,
                           committed: Iterable[int]) -> None:
    """Atomically write the record for one file version (never raises)."""
    try:
        if not spool.SPOOL_FILENAME_PATTERN.fullmatch(filename):
            raise ValueError("not a spool filename")
        payload = json.dumps({
            "v": COMMIT_RECORD_VERSION,
            "ino": identity[0],
            "mtime_ns": identity[1],
            "size": identity[2],
            "total": total,
            "committed": sorted(committed),
        }).encode("ascii")
        dir_fd = open_commits_dir(inbound_dir, create=True)
        if dir_fd is None:
            raise FileNotFoundError("commit record dir vanished")
        try:
            temp_name = ".%s.%s.tmp" % (filename, secrets.token_hex(4))
            fd = os.open(temp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         COMMIT_RECORD_MODE, dir_fd=dir_fd)
            try:
                os.write(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.rename(temp_name, filename, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)   # atomic replace
        finally:
            os.close(dir_fd)
    except Exception as save_error:
        log("webchat: saving an album commit record failed: %s" % type(save_error).__name__)


def unlink_names(inbound_dir: Path, names: Iterable[str]) -> None:
    """Unlink each name inside ``.commits`` only (never raises; a symlink loses only the link)."""
    try:
        dir_fd = open_commits_dir(inbound_dir, create=False)
    except Exception as open_error:
        log("webchat: commit record dir refused: %s" % type(open_error).__name__)
        return
    if dir_fd is None:
        return
    try:
        for name in names:
            try:
                os.unlink(name, dir_fd=dir_fd)
            except FileNotFoundError:
                pass
            except OSError as delete_error:
                log("webchat: removing an album commit record failed: %s" % type(delete_error).__name__)
    finally:
        os.close(dir_fd)


def delete_record(inbound_dir: Path, filename: str) -> None:
    """Remove one record (never raises; a leftover is swept by ``delete_records_except``)."""
    unlink_names(inbound_dir, [filename])


def delete_records_except(inbound_dir: Path, present_names: Iterable[str]) -> None:
    """Remove records (and stale temp files) whose spool file is gone (never raises)."""
    present = set(present_names)
    try:
        dir_fd = open_commits_dir(inbound_dir, create=False)
        if dir_fd is None:
            return
        try:
            with os.scandir(dir_fd) as entries:
                stale = [entry.name for entry in entries
                         if entry.name not in present and not entry.is_dir(follow_symlinks=False)]
        finally:
            os.close(dir_fd)
    except Exception as sweep_error:
        log("webchat: sweeping album commit records failed: %s" % type(sweep_error).__name__)
        return
    if stale:
        unlink_names(inbound_dir, stale)


def has_record(inbound_dir: Path, filename: str) -> bool:
    """True when a record file exists (tests and logs)."""
    return os.path.lexists(str(commits_dir(inbound_dir) / filename))
