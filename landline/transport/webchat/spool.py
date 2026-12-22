"""Inbound spool: the web app drops one JSON file per owner action; Landline reads them.

Layout under the private chat dir (see ``event_log.ensure_chat_dir``)::

    inbound/<epoch_ms 13 digits>-<client_msg_id>.json   one message, mode 0600
    inbound/.tmp/                                       web app's atomic-write staging
    inbound/rejected/                                   malformed files moved here

File JSON: ``{"v": 1, "kind": "text"|"pause"|"unlock", "client_msg_id": str,
"text": str (text/unlock), "received_at": float, "user_msg_seq": int|null}``.

- Everything here is stateless: the transport owns in-flight bookkeeping.
- A file that is not a private regular file (symlink, fifo, other owner,
  group/other bits), oversize, not JSON, wrong version, or with a bad id is
  rejected; the rejection reason is a fixed short label, never file content.
- ``unlock`` text is a passphrase and ``text`` is conversation content:
  nothing in this module logs, and callers must never log either. A rejected
  file that is (or may be) an ``unlock`` is flagged ``sensitive`` and is
  unlinked instead of quarantined; ``rejected/`` keeps the newest
  ``MAX_REJECTED_FILES`` entries.

Python 3.9, stdlib only.
"""

import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

SPOOL_FORMAT_VERSION = 1

INBOUND_DIRNAME = "inbound"
STAGING_DIRNAME = ".tmp"
REJECTED_DIRNAME = "rejected"
SPOOL_DIR_MODE = 0o700

MAX_SPOOL_FILE_BYTES = 32 * 1024
MAX_REJECTED_FILES = 50

KIND_TEXT = "text"
KIND_PAUSE = "pause"
KIND_UNLOCK = "unlock"
SPOOL_KINDS = frozenset({KIND_TEXT, KIND_PAUSE, KIND_UNLOCK})

CLIENT_MSG_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{8,64}")
SPOOL_FILENAME_PATTERN = re.compile(r"(\d{13})-([A-Za-z0-9_-]{8,64})\.json")
SPOOL_FILE_SUFFIX = ".json"

PAUSE_COMMAND = "/pause"


class SpoolRejected(Exception):
    """A spool file that must leave the spool; ``args[0]`` is a fixed label.

    ``sensitive`` is True when the file is, or may be, an ``unlock`` (it may
    hold a passphrase): such files are unlinked, never quarantined.
    """

    def __init__(self, label: str, sensitive: bool = False) -> None:
        super().__init__(label)
        self.sensitive = sensitive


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
    """

    filename: str
    kind: str
    client_msg_id: str
    text: Optional[str]
    received_at: float
    user_msg_seq: Optional[int]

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
            path.mkdir()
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
    """Create and verify ``inbound/``, ``inbound/.tmp/``, ``inbound/rejected/``; return ``inbound/``."""
    inbound_dir = Path(chat_dir) / INBOUND_DIRNAME
    ensure_private_subdir(inbound_dir)
    ensure_private_subdir(inbound_dir / STAGING_DIRNAME)
    ensure_private_subdir(inbound_dir / REJECTED_DIRNAME)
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
    raw_bytes = read_private_regular_file(Path(inbound_dir) / filename)
    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        # Unparseable: treat it as a possible passphrase if it mentions unlock.
        raise SpoolRejected("bad_json", sensitive=KIND_UNLOCK.encode("ascii") in raw_bytes) from None
    sensitive = isinstance(payload, dict) and payload.get("kind") == KIND_UNLOCK
    name_match = SPOOL_FILENAME_PATTERN.fullmatch(filename)
    if name_match is None:
        raise SpoolRejected("bad_filename", sensitive=sensitive)
    try:
        return validate_payload(filename, name_match.group(2), payload)
    except SpoolRejected as rejection:
        raise SpoolRejected(rejection.args[0], sensitive=sensitive) from None


def read_private_regular_file(path: Path) -> bytes:
    """Read at most ``MAX_SPOOL_FILE_BYTES`` from a private regular file (no symlinks)."""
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
    return raw_bytes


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
    received_at = payload.get("received_at")
    if isinstance(received_at, bool) or not isinstance(received_at, (int, float)):
        raise SpoolRejected("bad_received_at")
    user_msg_seq = payload.get("user_msg_seq")
    if user_msg_seq is not None and (isinstance(user_msg_seq, bool) or not isinstance(user_msg_seq, int)):
        raise SpoolRejected("bad_user_msg_seq")
    return SpoolMessage(
        filename=filename,
        kind=kind,
        client_msg_id=client_msg_id,
        text=text,
        received_at=float(received_at),
        user_msg_seq=user_msg_seq,
    )
