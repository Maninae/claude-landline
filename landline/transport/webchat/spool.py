"""Inbound spool: the web app drops one JSON file per owner action; Landline reads them.

Layout under the private chat dir (see ``event_log.ensure_chat_dir``)::

    inbound/<epoch_ms 13 digits>-<client_msg_id>.json   one message, mode 0600
    inbound/.tmp/                                       web app's atomic-write staging
    inbound/rejected/                                   one reason+timestamp record per rejected file
    inbound/.commits/                                   Landline's partial-commit records for album files (``media_commit_store``)

File JSON: ``{"v": 1, "kind": "text"|"pause"|"unlock"|"media", "client_msg_id": str,
"text": str (text/unlock/media caption, may be ""), "received_at": float,
"user_msg_seq": int|null}``; ``media`` adds ``attachments`` (``spool_media``).

- Everything here is stateless: the transport owns in-flight bookkeeping.
- A file that is not a private regular file (symlink, fifo, other owner,
  group/other bits), oversize, not JSON (NaN/Infinity included), wrong
  version, with a bad id, a non-finite or implausible ``received_at``, an
  ``unlock`` more than ``MAX_UNLOCK_AGE_SECONDS`` from now, or text that cannot be encoded as UTF-8 (lone surrogates) is rejected. ANY
  unexpected error while reading or validating is a rejection too, so one
  file can never wedge the drain. The reason is a fixed short label.
- Rejected files are deleted; only a reason + timestamp record is kept (see
  ``spool_disposal``), never content.
- ``unlock`` text is a passphrase and ``text`` is conversation content:
  nothing in this module logs, and callers must never log either.

Python 3.9, stdlib only.
"""

import json
import math
import os
import re
import stat
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import List, Optional, Tuple

from landline.transport.webchat.spool_errors import SpoolRejected  # noqa: F401 (re-exported)
from landline.transport.webchat.spool_media import SpoolAttachment, validate_attachments

SPOOL_FORMAT_VERSION = 1

INBOUND_DIRNAME = "inbound"
STAGING_DIRNAME = ".tmp"
REJECTED_DIRNAME = "rejected"
COMMITS_DIRNAME = ".commits"   # media_commit_store
SPOOL_DIR_MODE = 0o700

MAX_SPOOL_FILE_BYTES = 32 * 1024
MAX_REJECTED_FILES = 50

# received_at must be finite and plausible: after 2000-01-01, and at most a
# day ahead of this machine's clock.
MIN_RECEIVED_AT_EPOCH = 946684800.0
MAX_RECEIVED_AT_FUTURE_SECONDS = 86400.0
# An unlock is only honoured close to when it was typed (either side of now).
MAX_UNLOCK_AGE_SECONDS = 300.0
STALE_UNLOCK_REASON = "stale_unlock"

KIND_TEXT = "text"
KIND_PAUSE = "pause"
KIND_UNLOCK = "unlock"
KIND_MEDIA = "media"
SPOOL_KINDS = frozenset({KIND_TEXT, KIND_PAUSE, KIND_UNLOCK, KIND_MEDIA})

CLIENT_MSG_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{8,64}")
# [0-9], never \d: \d also matches non-ASCII digits.
SPOOL_FILENAME_PATTERN = re.compile(r"([0-9]{13})-([A-Za-z0-9_-]{8,64})\.json")
SPOOL_FILE_SUFFIX = ".json"

PAUSE_COMMAND = "/pause"

# (st_ino, st_mtime_ns, st_size): tells a rewrite of a spool name from the file already read.
FileIdentity = Tuple[int, int, int]


@dataclass(frozen=True)
class SpoolMessage:
    """One validated spool file.

    Attributes:
        filename: ``<epoch_ms>-<client_msg_id>.json`` (the sort and commit key).
        kind: ``text`` / ``pause`` / ``unlock``.
        client_msg_id: the web client's id; also the receipt handle.
        text: message text or passphrase (never log); None for ``pause``.
        received_at: web app receive time, epoch seconds.
        user_msg_seq: seq of the ``user_msg`` event the web app appended, or None.
        attachments: the validated uploads of a ``media`` file; empty otherwise.
        file_identity: ``(st_ino, st_mtime_ns, st_size)`` of the file that was read
            (None when built by hand); a rewrite of the same name changes it.
    """

    filename: str
    kind: str
    client_msg_id: str
    text: Optional[str]
    received_at: float
    user_msg_seq: Optional[int]
    attachments: Tuple[SpoolAttachment, ...] = ()
    file_identity: Optional[FileIdentity] = None

    @property
    def stem(self) -> str:
        return self.filename[: -len(SPOOL_FILE_SUFFIX)]


def is_pause_text(stripped_lower_text: str) -> bool:
    """Same rule as Telegram's parser: ``/pause`` or ``/pause <arg>`` (already stripped+lowercased)."""
    return stripped_lower_text == PAUSE_COMMAND or stripped_lower_text.startswith(PAUSE_COMMAND + " ")


def is_pause_message(message: SpoolMessage) -> bool:
    """True for a ``pause`` file or a ``text`` file whose text is the /pause command."""
    if message.kind == KIND_PAUSE:
        return True
    return message.kind == KIND_TEXT and is_pause_text((message.text or "").strip().lower())


def ensure_private_subdir(path: Path) -> None:
    """Create ``path`` (0700) if missing, then refuse anything not a private real dir.

    Raises:
        PermissionError: symlink, not a directory, other owner, or group/other bits.
    """
    if not path.exists() and not path.is_symlink():
        try:
            path.mkdir(mode=SPOOL_DIR_MODE)   # private from the first instant (umask only removes bits)
            os.chmod(path, SPOOL_DIR_MODE)
        except FileExistsError:
            pass   # the web app created it concurrently; checked below
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise PermissionError("spool path is not a real directory")
    if info.st_uid != os.getuid():
        raise PermissionError("spool dir is owned by another user")
    if info.st_mode & 0o077:
        raise PermissionError("spool dir grants group/other access")


def ensure_spool_dirs(chat_dir: Path) -> Path:
    """Create and verify ``inbound/`` and its ``.tmp/``, ``rejected/``, ``.commits/``; return ``inbound/``."""
    inbound_dir = Path(chat_dir) / INBOUND_DIRNAME
    ensure_private_subdir(inbound_dir)
    ensure_private_subdir(inbound_dir / STAGING_DIRNAME)
    ensure_private_subdir(inbound_dir / REJECTED_DIRNAME)
    ensure_private_subdir(inbound_dir / COMMITS_DIRNAME)
    return inbound_dir


def list_spool_names(inbound_dir: Path) -> List[str]:
    """Candidate spool entries, oldest first: skips dotfiles and real directories.

    Symlinks and other non-regular entries are kept so ``read_spool_file``
    rejects them (a symlink to a directory is still a symlink here).
    """
    names = []
    with os.scandir(inbound_dir) as entries:
        for entry in entries:
            if entry.name.startswith("."):
                continue
            if entry.is_dir(follow_symlinks=False):
                continue
            names.append(entry.name)
    names.sort()
    return names


def read_spool_file(inbound_dir: Path, filename: str) -> SpoolMessage:
    """Open, bound, and validate one spool file.

    Raises:
        SpoolRejected: with a fixed label (never content) for any defect.
        FileNotFoundError: the file vanished (committed elsewhere); not a rejection.
    """
    try:
        return read_and_validate(Path(inbound_dir), filename)
    except (SpoolRejected, FileNotFoundError):
        raise
    except Exception:
        # Deep nesting (RecursionError), MemoryError, odd OSErrors, ...:
        # a file we cannot judge is a rejected file, never a crashed drain.
        raise SpoolRejected("unreadable") from None


def reject_json_constant(name: str) -> None:
    """``json.loads`` hook: NaN / Infinity / -Infinity are not valid spool JSON."""
    raise ValueError("non-finite JSON constant")


def read_and_validate(inbound_dir: Path, filename: str) -> SpoolMessage:
    name_match = SPOOL_FILENAME_PATTERN.fullmatch(filename)
    if name_match is None:
        raise SpoolRejected("bad_filename")
    raw_bytes, identity = read_private_regular_file_with_identity(inbound_dir / filename)
    try:
        payload = json.loads(raw_bytes.decode("utf-8"), parse_constant=reject_json_constant)
    except (UnicodeDecodeError, ValueError):
        raise SpoolRejected("bad_json") from None
    return replace(validate_payload(filename, name_match.group(2), payload), file_identity=identity)


def read_private_regular_file(path: Path) -> bytes:
    """Read at most ``MAX_SPOOL_FILE_BYTES`` from a private regular file (no symlinks)."""
    return read_private_regular_file_with_identity(path)[0]


def read_private_regular_file_with_identity(path: Path) -> Tuple[bytes, FileIdentity]:
    """``read_private_regular_file`` plus the ``(st_ino, st_mtime_ns, st_size)`` of the open file."""
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        raise
    except OSError:
        # ELOOP for a symlink under O_NOFOLLOW, or an unreadable entry.
        raise SpoolRejected("not_regular_file") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise SpoolRejected("not_regular_file")
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise SpoolRejected("not_private")
        if info.st_size > MAX_SPOOL_FILE_BYTES:
            raise SpoolRejected("oversize")
        chunks = []
        remaining = MAX_SPOOL_FILE_BYTES + 1
        while remaining > 0:
            chunk = os.read(fd, remaining)
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(fd)
    raw_bytes = b"".join(chunks)
    if len(raw_bytes) > MAX_SPOOL_FILE_BYTES:
        raise SpoolRejected("oversize")
    return raw_bytes, (info.st_ino, info.st_mtime_ns, info.st_size)


def validate_payload(filename: str, filename_client_id: str, payload: object) -> SpoolMessage:
    """Check the decoded JSON against the spool contract (see module docstring)."""
    if not isinstance(payload, dict):
        raise SpoolRejected("not_object")
    version = payload.get("v")
    if isinstance(version, bool) or version != SPOOL_FORMAT_VERSION:
        raise SpoolRejected("bad_version")
    kind = payload.get("kind")
    if kind not in SPOOL_KINDS:
        raise SpoolRejected("bad_kind")
    client_msg_id = payload.get("client_msg_id")
    if not isinstance(client_msg_id, str) or not CLIENT_MSG_ID_PATTERN.fullmatch(client_msg_id):
        raise SpoolRejected("bad_client_msg_id")
    if client_msg_id != filename_client_id:
        raise SpoolRejected("id_mismatch")
    text = payload.get("text")
    if kind == KIND_PAUSE:
        text = None
    elif not isinstance(text, str):
        raise SpoolRejected("bad_text")
    else:
        try:
            text.encode("utf-8")
        except UnicodeEncodeError:
            raise SpoolRejected("bad_text") from None   # lone surrogates
    received_at = payload.get("received_at")
    if isinstance(received_at, bool) or not isinstance(received_at, (int, float)):
        raise SpoolRejected("bad_received_at")
    try:
        received_at = float(received_at)
    except OverflowError:
        raise SpoolRejected("bad_received_at") from None
    if not math.isfinite(received_at) or not (
        MIN_RECEIVED_AT_EPOCH <= received_at <= time.time() + MAX_RECEIVED_AT_FUTURE_SECONDS
    ):
        raise SpoolRejected("bad_received_at")
    if kind == KIND_UNLOCK and abs(time.time() - received_at) > MAX_UNLOCK_AGE_SECONDS:
        raise SpoolRejected(STALE_UNLOCK_REASON)
    user_msg_seq = payload.get("user_msg_seq")
    if user_msg_seq is not None and (isinstance(user_msg_seq, bool) or not isinstance(user_msg_seq, int)):
        raise SpoolRejected("bad_user_msg_seq")
    attachments: Tuple[SpoolAttachment, ...] = ()
    if kind == KIND_MEDIA:
        attachments = validate_attachments(payload.get("attachments"))
    return SpoolMessage(
        filename=filename,
        kind=kind,
        client_msg_id=client_msg_id,
        text=text,
        received_at=received_at,
        user_msg_seq=user_msg_seq,
        attachments=attachments,
    )
