"""Chat event log: one ordered, append-only JSONL log shared by every writer.

The web chat's whole conversation lives in ``<chat_dir>/events.jsonl``. The
chat daemon appends reply events, the web app appends the owner's messages,
delivery scripts append brief cards; the web app streams the file to clients
and serves catch-up reads by sequence number.

VENDORED: this file is copied byte-identical into two repositories (the chat
daemon's ``landline/transport/webchat/event_log.py`` and the web app engine's
``lib/chat_event_log.py``). It imports the standard library only. Change both
copies together; ``CHAT_EVENT_LOG_FORMAT_VERSION`` guards the wire format.

Format (one JSON object per line, UTF-8, ``\\n``-terminated)::

    {"v": 1, "seq": 17, "ts": 1766400000.123, "type": "bubble_final",
     "origin": "webchat", "turn_id": "...", "bubble_id": "...",
     "body": "markdown", "meta": {...}}

Invariants:
- ``seq`` is strictly increasing across the log's whole life (it survives
  compaction and archiving); it is assigned under an exclusive ``flock`` on
  ``events.lock`` and persisted in ``events.seq``. Gaps are allowed.
- Every append is one ``write()`` of one complete line under the lock.
  Readers never lock: they ignore a trailing line with no newline.
- The directory is 0700 and every file 0600, owned by the current user.
  ``ensure_chat_dir`` refuses (PermissionError) a dir that is a symlink, is
  owned by someone else, or grants group/other access.
- Compaction rewrites the file (same-dir temp + ``os.replace``) and drops only
  ephemeral event types. Followers detect the new inode and rescan by seq.
- Nothing here logs. Bodies are conversation text: callers must never log them.

Python 3.9, stdlib only.
"""

import fcntl
import json
import os
import stat
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

CHAT_EVENT_LOG_FORMAT_VERSION = 1

LOG_FILENAME = "events.jsonl"
SEQ_FILENAME = "events.seq"
LOCK_FILENAME = "events.lock"
ARCHIVE_DIRNAME = "archive"

CHAT_DIR_MODE = 0o700
CHAT_FILE_MODE = 0o600

# Conversation content: never dropped by compaction (only archived).
CONVERSATION_EVENT_TYPES = frozenset({
    "user_msg",      # the owner's message, appended by the web app (body = text)
    "bubble_final",  # one complete assistant bubble (body = markdown)
    "notice",        # daemon notice (body = plain text; meta.level, meta.lock)
    "delivery",      # a brief / alert card from a delivery script
    "media",         # an outbound image or video (meta.path)
})

# Ephemeral: dropped by compaction once older than the recent window.
EPHEMERAL_EVENT_TYPES = frozenset({
    "turn_start",    # a Claude turn began (drives the typing indicator)
    "turn_end",      # the turn's last bubble is in the log (drives push)
    "status",        # tool status lines (meta.lines)
    "typing",        # liveness pulse during a long turn
    "ack",           # receipt on owner messages (meta.client_msg_ids, meta.state)
    "bubble_delta",  # reserved for live typing; no writer emits it yet
})

EVENT_TYPES = CONVERSATION_EVENT_TYPES | EPHEMERAL_EVENT_TYPES

# Hard cap on one event line, so a runaway body cannot bloat every reader.
MAX_EVENT_LINE_BYTES = 512 * 1024

# Compaction: past COMPACT_THRESHOLD_BYTES, drop ephemeral events older than
# the last COMPACT_KEEP_RECENT_EVENTS. If the result is still over
# ARCHIVE_TRIGGER_BYTES, move the whole file to archive/ and keep only the
# newest events that fit in ARCHIVE_KEEP_BYTES. Either way the file ends far
# below the threshold, so compaction runs rarely (never on every append).
COMPACT_THRESHOLD_BYTES = 4 * 1024 * 1024
COMPACT_KEEP_RECENT_EVENTS = 1000
ARCHIVE_TRIGGER_BYTES = COMPACT_THRESHOLD_BYTES // 2
ARCHIVE_KEEP_BYTES = COMPACT_THRESHOLD_BYTES // 4


class ChatEventLogError(Exception):
    """A malformed append request (unknown type, oversize line, bad field)."""


def ensure_chat_dir(chat_dir: Path) -> Path:
    """Create ``chat_dir`` (0700) if missing and verify it is private.

    Returns:
        The directory path (unchanged).
    Raises:
        PermissionError: the path is a symlink, not a directory, owned by
            another user, or grants any group/other permission bit.
    """
    chat_dir = Path(chat_dir)
    if not chat_dir.exists() and not chat_dir.is_symlink():
        chat_dir.parent.mkdir(parents=True, exist_ok=True)
        try:
            # Private from creation: no window where the dir is group/other readable.
            os.mkdir(chat_dir, CHAT_DIR_MODE)
        except FileExistsError:
            pass
        else:
            os.chmod(chat_dir, CHAT_DIR_MODE)
    info = os.lstat(chat_dir)
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"chat dir is not a real directory: {chat_dir}")
    if info.st_uid != os.getuid():
        raise PermissionError(f"chat dir is owned by another user: {chat_dir}")
    if info.st_mode & 0o077:
        raise PermissionError(f"chat dir grants group/other access: {chat_dir}")
    return chat_dir


def open_private_file(path: Path, flags: int) -> int:
    """``os.open`` with mode 0600 and O_NOFOLLOW; re-chmods an existing file."""
    fd = os.open(str(path), flags | os.O_NOFOLLOW, CHAT_FILE_MODE)
    try:
        os.fchmod(fd, CHAT_FILE_MODE)
    except OSError:
        os.close(fd)
        raise
    return fd


# A stuck lock holder must not stall a writer's thread (the chat daemon's main
# loop also serves Telegram): give up after this long and raise.
LOCK_WAIT_DEADLINE_SECONDS = 2.0
LOCK_RETRY_INTERVAL_SECONDS = 0.01


class ChatEventLogLockTimeout(ChatEventLogError):
    """The log lock was not free within ``LOCK_WAIT_DEADLINE_SECONDS``."""


class _ExclusiveLock:
    """Context manager holding ``flock(LOCK_EX)`` on ``<chat_dir>/events.lock``.

    Non-blocking attempts in a short retry loop; raises
    ``ChatEventLogLockTimeout`` once the deadline passes.
    """

    def __init__(self, chat_dir: Path) -> None:
        self._path = Path(chat_dir) / LOCK_FILENAME
        self._fd = -1

    def __enter__(self) -> "_ExclusiveLock":
        self._fd = open_private_file(self._path, os.O_RDWR | os.O_CREAT)
        deadline = time.monotonic() + LOCK_WAIT_DEADLINE_SECONDS
        while True:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return self
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    os.close(self._fd)
                    raise ChatEventLogLockTimeout("chat event log lock busy")
                time.sleep(LOCK_RETRY_INTERVAL_SECONDS)

    def __exit__(self, *exc_info: Any) -> None:
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        finally:
            os.close(self._fd)


def _write_all(fd: int, data: bytes) -> None:
    """``os.write`` until every byte is written (short writes are legal)."""
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        view = view[written:]


def _read_seq_file(chat_dir: Path) -> int:
    try:
        raw = (Path(chat_dir) / SEQ_FILENAME).read_text(encoding="ascii").strip()
        return max(0, int(raw))
    except (OSError, ValueError):
        return 0


def _write_seq_file(chat_dir: Path, seq: int) -> None:
    fd = open_private_file(Path(chat_dir) / SEQ_FILENAME, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
    try:
        _write_all(fd, str(seq).encode("ascii"))
    finally:
        os.close(fd)


def _inspect_log_tail(log_path: Path) -> Tuple[int, bool]:
    """(highest seq among the log's last complete lines, file ends mid-line).

    Reads at most two maximum-size lines from the end, so an append stays
    cheap however long the log is.
    """
    try:
        with open(log_path, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            if size == 0:
                return 0, False
            handle.seek(max(0, size - 2 * MAX_EVENT_LINE_BYTES))
            tail = handle.read()
    except FileNotFoundError:
        return 0, False
    ends_mid_line = not tail.endswith(b"\n")
    highest = 0
    for raw_line in tail.split(b"\n"):
        event = _parse_line(raw_line + b"\n")
        if event is not None:
            highest = max(highest, event["seq"])
    return highest, ends_mid_line


def _last_seq_in_log(log_path: Path) -> int:
    """Highest seq in the log's last complete lines (seq-file recovery path)."""
    last = 0
    for event in iter_log_events(log_path):
        last = max(last, int(event.get("seq", 0)))
    return last


def append_event(
    chat_dir: Path,
    event_type: str,
    origin: str,
    body: Optional[str] = None,
    turn_id: Optional[str] = None,
    bubble_id: Optional[str] = None,
    meta: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Append one event under the lock and return it (with ``seq`` and ``ts``).

    Args:
        chat_dir: the private chat directory (``ensure_chat_dir`` is applied).
        event_type: one of ``EVENT_TYPES``.
        origin: the writer's transport or source name ("webchat", "delivery").
        body: text payload; conversation content, never log it.
        turn_id / bubble_id: grouping ids (opaque short strings).
        meta: small JSON-serializable dict.
    Raises:
        ChatEventLogError: unknown type, non-str body, or a line over
            ``MAX_EVENT_LINE_BYTES``.
        PermissionError: the chat dir is not private (see ``ensure_chat_dir``).

    - The seq is max(seq file, highest seq in the log's tail) + 1, and the seq
      file is written BEFORE the line: a crash leaves a gap, and a lost or
      rolled-back seq file can never hand out a duplicate.
    - A torn last line (a writer died mid-write) is sealed with a newline
      first. A body with a lone surrogate is stored with "?" in its place.
    - Compaction failures never fail the append (the line is already written).
    - Compaction runs opportunistically after the append, under the same lock.
    """
    if event_type not in EVENT_TYPES:
        raise ChatEventLogError(f"unknown event type: {event_type!r}")
    if body is not None and not isinstance(body, str):
        raise ChatEventLogError("body must be a string")
    if meta is not None and not isinstance(meta, dict):
        raise ChatEventLogError("meta must be a dict")
    chat_dir = ensure_chat_dir(Path(chat_dir))
    log_path = chat_dir / LOG_FILENAME
    with _ExclusiveLock(chat_dir):
        last_in_log, log_ends_mid_line = _inspect_log_tail(log_path)
        seq = max(_read_seq_file(chat_dir), last_in_log) + 1
        event: Dict[str, Any] = {
            "v": CHAT_EVENT_LOG_FORMAT_VERSION,
            "seq": seq,
            "ts": round(time.time(), 3),
            "type": event_type,
            "origin": str(origin),
        }
        if turn_id is not None:
            event["turn_id"] = str(turn_id)
        if bubble_id is not None:
            event["bubble_id"] = str(bubble_id)
        if body is not None:
            event["body"] = body
        if meta:
            event["meta"] = meta
        # "replace" turns a lone surrogate into "?" instead of an unreadable line.
        line = (json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8", "replace")
        if len(line) > MAX_EVENT_LINE_BYTES:
            raise ChatEventLogError(f"event line too large: {len(line)} bytes")
        if log_ends_mid_line:
            line = b"\n" + line   # seal a torn line so it cannot swallow this event
        _write_seq_file(chat_dir, seq)
        fd = open_private_file(log_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT)
        try:
            _write_all(fd, line)
        finally:
            os.close(fd)
        try:
            _compact_locked(chat_dir)
        except Exception:   # the event is already durable; compaction retries next time
            pass
    return event


def iter_log_events(log_path: Path) -> Iterable[Dict[str, Any]]:
    """Yield every complete, parseable event in ``log_path`` (skips junk lines)."""
    try:
        with open(log_path, "rb") as handle:
            for raw_line in handle:
                if not raw_line.endswith(b"\n"):
                    break   # a writer mid-append; the next read picks it up
                event = _parse_line(raw_line)
                if event is not None:
                    yield event
    except FileNotFoundError:
        return


def _parse_line(raw_line: bytes) -> Optional[Dict[str, Any]]:
    try:
        event = json.loads(raw_line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(event, dict) or not isinstance(event.get("seq"), int):
        return None
    return event


def read_events_after(chat_dir: Path, after_seq: int, limit: int) -> Tuple[List[Dict[str, Any]], bool]:
    """Events with ``seq > after_seq``, oldest first, at most ``limit``.

    Returns:
        (events, has_more) where has_more means a further call is needed.
    """
    events: List[Dict[str, Any]] = []
    has_more = False
    for event in iter_log_events(Path(chat_dir) / LOG_FILENAME):
        if event["seq"] <= after_seq:
            continue
        if len(events) >= limit:
            has_more = True
            break
        events.append(event)
    return events, has_more


def read_tail(chat_dir: Path, count: int, types: Optional[Iterable[str]] = None) -> List[Dict[str, Any]]:
    """The last ``count`` events (optionally only ``types``), oldest first."""
    wanted = frozenset(types) if types is not None else None
    window: List[Dict[str, Any]] = []
    for event in iter_log_events(Path(chat_dir) / LOG_FILENAME):
        if wanted is not None and event.get("type") not in wanted:
            continue
        window.append(event)
        if len(window) > count * 2:
            del window[: len(window) - count]
    return window[-count:] if count > 0 else []


def current_seq(chat_dir: Path) -> int:
    """The highest seq readable in the log right now (0 for an empty log).

    Deliberately ignores ``events.seq``: the seq file is written before its
    line, so it can name an event a reader cannot see yet. Resuming from this
    value never skips an event. Reads the whole file; call it sparingly.
    """
    return _last_seq_in_log(Path(chat_dir) / LOG_FILENAME)


class EventLogFollower:
    """Incremental reader for one client stream or notifier thread.

    ``poll()`` returns the complete events appended since the last call with
    ``seq > after_seq``. It keeps a byte offset and the file's inode; when
    compaction or archiving swaps the file (new inode, or a shorter file) it
    rescans from the start and filters by seq, so nothing is replayed twice.
    """

    def __init__(self, chat_dir: Path, after_seq: int) -> None:
        self._log_path = Path(chat_dir) / LOG_FILENAME
        self.last_seq = int(after_seq)
        self._inode: Optional[int] = None
        self._offset = 0

    def poll(self, max_events: int = 500) -> List[Dict[str, Any]]:
        """New events since the last poll (at most ``max_events``)."""
        try:
            info = os.stat(self._log_path)
        except FileNotFoundError:
            self._inode, self._offset = None, 0
            return []
        if info.st_ino != self._inode or info.st_size < self._offset:
            self._inode, self._offset = info.st_ino, 0
        if info.st_size == self._offset:
            return []
        events: List[Dict[str, Any]] = []
        with open(self._log_path, "rb") as handle:
            handle.seek(self._offset)
            while len(events) < max_events:
                raw_line = handle.readline()
                if not raw_line or not raw_line.endswith(b"\n"):
                    break
                self._offset += len(raw_line)
                event = _parse_line(raw_line)
                if event is None or event["seq"] <= self.last_seq:
                    continue
                self.last_seq = event["seq"]
                events.append(event)
        return events


def _newest_lines_within(lines: List[bytes], byte_budget: int) -> List[bytes]:
    """The newest suffix of ``lines`` whose total size fits ``byte_budget``."""
    total = 0
    start = len(lines)
    while start > 0 and total + len(lines[start - 1]) <= byte_budget:
        total += len(lines[start - 1])
        start -= 1
    return lines[start:]


def _compact_locked(chat_dir: Path) -> None:
    """Shrink the log once it passes the thresholds. Caller holds the lock."""
    log_path = chat_dir / LOG_FILENAME
    try:
        size = os.stat(log_path).st_size
    except FileNotFoundError:
        return
    if size < COMPACT_THRESHOLD_BYTES:
        return
    events = list(iter_log_events(log_path))
    recent_floor = len(events) - COMPACT_KEEP_RECENT_EVENTS
    kept = [
        event for index, event in enumerate(events)
        if index >= recent_floor or event.get("type") in CONVERSATION_EVENT_TYPES
    ]
    kept_lines = [
        (json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8", "replace")
        for event in kept
    ]
    archive_whole_file = sum(len(line) for line in kept_lines) > ARCHIVE_TRIGGER_BYTES
    if archive_whole_file:
        kept_lines = _newest_lines_within(kept_lines, ARCHIVE_KEEP_BYTES)
        kept_lines = _with_newest_lock_event(events, kept_lines)
    temp_path = chat_dir / (LOG_FILENAME + ".compact.tmp")
    fd = open_private_file(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
    try:
        _write_all(fd, b"".join(kept_lines))
    finally:
        os.close(fd)
    if archive_whole_file:
        archive_dir = chat_dir / ARCHIVE_DIRNAME
        if not archive_dir.exists():
            archive_dir.mkdir()
            os.chmod(archive_dir, CHAT_DIR_MODE)
        stamp = time.strftime("%Y%m%d-%H%M%S")
        archived = archive_dir / f"events-{stamp}-seq{events[-1]['seq']}.jsonl"
        os.replace(log_path, archived)
    os.replace(temp_path, log_path)


def _with_newest_lock_event(events: List[Dict[str, Any]], kept_lines: List[bytes]) -> List[bytes]:
    """Keep the newest event carrying ``meta.lock`` even when archiving trims it.

    Readers derive the session's lock state from the log; losing that event
    would make a locked session look unknown. It is older than everything
    kept, so prepending keeps seq order.
    """
    lock_events = [event for event in events if isinstance(event.get("meta"), dict) and "lock" in event["meta"]]
    if not lock_events:
        return kept_lines
    newest_line = (json.dumps(lock_events[-1], ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8", "replace")
    if newest_line in kept_lines:
        return kept_lines
    return [newest_line] + kept_lines
