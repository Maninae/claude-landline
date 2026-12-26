"""``TelegramMirror``: copies Telegram traffic, one way, into the web chat's event log.

Built by ``WebChatTransport.build_mirror("telegram")`` and driven by
``landline.transport.mirroring.MirroredSink``, which calls it only AFTER the
Telegram call returned. Nothing here can reach Telegram: it only queues events.

| Mirror call     | Event (origin ``"telegram"``) | Fields |
|-----------------|-------------------------------|--------|
| ``owner_message`` | ``user_msg`` | ``body`` the raw owner text (None for media only); ``meta.mirror_id``; ``meta.attachments`` (web attachment shape); ``meta.command``; voice ``meta.transcript`` |
| ``text``        | ``bubble_final`` | current ``turn_id``, ``bubble_id``; split like ``WebChatSink`` |
| ``status``      | ``status`` / ``notice`` | TOOL runs: ``meta.lines``; NOTICE lines: ``meta.level`` |
| ``notice``      | ``notice`` | ``meta.level`` |
| ``turn_boundary`` | none | sets / clears the conversation's current turn id |

- Gates, checked when queueing: nothing unless ``lock_state()`` returns
  exactly ``"unlocked"`` and the web chat is not inert.
- Never written with this origin: ``turn_start`` / ``turn_end`` / ``typing`` /
  ``ack``, ``meta.lock``, ``meta.client_msg_id(s)``, ``meta.(un)delivered``. So
  mirrored turns never drive the web typing indicator, ticks or push.
- Every event goes through the web owner sink's ``queue_event`` (one ordered
  writer for every daemon-written event, saved to the same outbox at stop).
- An owner message is mirrored once per ``mirror_id`` (the last
  ``MIRROR_ID_MEMORY`` ids are remembered; a restart may at worst repeat one).
- Photos are copied into the media store synchronously before the event is
  queued (``mirror_media``); every other attachment has ``media_id: null``.
- Bounded share of the writer: once ``MIRROR_MAX_PENDING_WRITES`` web
  writes are queued (the log refuses writes), mirrored events are dropped
  with one log line per streak; Telegram delivery is never affected.
- Logs carry counts, kinds and class names only, never text or names.

Python 3.9, stdlib only.
"""

import collections
import re
import secrets
import threading
import unicodedata
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Sequence, Set

from landline.runtime.logging import log
from landline.transport.base import MirroredAttachment, MirroredOwnerMessage, NoticeLevel, StatusKind, StatusLine
from landline.transport.webchat import mirror_media
from landline.transport.webchat.bodies import encodable, split_body, status_line_to_meta

MIRROR_EVENT_ORIGIN = "telegram"
MIRROR_ID_MEMORY = 2000
# Past this many queued web writes, mirrored events are dropped (Telegram already delivered
# them); web events are never dropped. One log line per streak.
MIRROR_MAX_PENDING_WRITES = 2000
MAX_TRANSCRIPT_CHARS = 8000
LOCK_STATE_UNLOCKED = "unlocked"
ATTACHMENT_KINDS = frozenset({"photo", "voice", "video", "document"})

# The engine's document display-name rule (``chat_media_sniff.sanitize_document_name``).
MAX_DOCUMENT_NAME_CHARS = 120
DOCUMENT_NAME_DISALLOWED = re.compile(r"[^A-Za-z0-9 ._()\-]")
RUN_OF_SPACES = re.compile(r" {2,}")
LEADING_NAME_JUNK = re.compile(r"^[ .\-]+")
FALLBACK_DOCUMENT_STEM = "document"
MAX_DISPLAY_EXT_CHARS = 16


def sanitize_document_display_name(raw_name: Optional[str]) -> str:
    """A display-only document name: NFC, ``[A-Za-z0-9 ._()-]`` only, <= 120 chars.

    Space runs collapse; leading dots, dashes and spaces are stripped from the
    stem; an emptied stem becomes ``document`` (plus the extension, if any).
    """
    name = unicodedata.normalize("NFC", raw_name) if isinstance(raw_name, str) else ""
    name = RUN_OF_SPACES.sub(" ", DOCUMENT_NAME_DISALLOWED.sub("", name)).strip()
    dot = name.rfind(".")
    ext = name[dot:].lower() if dot >= 0 else ""
    if 2 <= len(ext) <= MAX_DISPLAY_EXT_CHARS:
        stem = name[:dot]
    else:
        ext, stem = "", name   # no usable extension: the whole name is the stem
    stem = LEADING_NAME_JUNK.sub("", stem).rstrip(" .")
    stem = stem[: MAX_DOCUMENT_NAME_CHARS - len(ext)].rstrip(" .") or FALLBACK_DOCUMENT_STEM
    return stem + ext


def optional_count(value: Any) -> Optional[int]:
    """A non-negative int, else None (sender metadata is untrusted)."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def empty_attachment(kind: str) -> Dict[str, Any]:
    return {"media_id": None, "kind": kind, "mime": None, "size": None,
            "duration_s": None, "width": None, "height": None, "name": None}


class TelegramMirror:
    """One-way copy of Telegram traffic into the web chat log (see the module table).

    Args:
        owner_sink: the web chat owner ``WebChatSink`` (its ``queue_event`` is the writer).
        chat_dir: the web chat dir (photo copies go to its ``media/``).
        lock_state: the core's lock read (``TransportContext.lock_state``); None mirrors nothing.
        is_inert: True while the web chat refuses its dir (privacy).
    """

    def __init__(self, owner_sink: Any, chat_dir: Path,
                 lock_state: Optional[Callable[[], str]], is_inert: Callable[[], bool]) -> None:
        self._owner_sink = owner_sink
        self.chat_dir = Path(chat_dir)
        self._lock_state = lock_state
        self._is_inert = is_inert
        self._state_lock = threading.Lock()
        self._turn_ids: Dict[str, Optional[str]] = {}
        self._mirrored_ids: Set[str] = set()
        self._mirrored_order: Deque[str] = collections.deque()
        self._dropping = False

    # Gates

    def may_mirror(self) -> bool:
        """True only while the session is unlocked and the web chat is active."""
        try:
            if self._lock_state is None or self._is_inert():
                return False
            return self._lock_state() == LOCK_STATE_UNLOCKED
        except Exception as gate_error:
            log("webchat mirror: lock read failed (%s); not mirroring" % type(gate_error).__name__)
            return False

    def _writer_has_room(self) -> bool:
        """False while the web writer is deep (the web log is stuck): mirrored events are dropped."""
        if self._owner_sink.writer.pending_count >= MIRROR_MAX_PENDING_WRITES:
            if not self._dropping:
                self._dropping = True
                log("webchat mirror: web writer backed up; dropping mirrored events until it drains")
            return False
        if self._dropping:
            self._dropping = False
            log("webchat mirror: web writer drained; mirroring again")
        return True

    def _queue(self, event_type: str, **fields: Any) -> None:
        """Queue on the web writer, unless it has no room (then the event is dropped)."""
        if self._writer_has_room():
            self._owner_sink.queue_event(event_type, fields, origin=MIRROR_EVENT_ORIGIN)

    def _turn_id(self, conversation_key: str) -> Optional[str]:
        with self._state_lock:
            return self._turn_ids.get(conversation_key)

    # Outbound (Telegram sink calls, after they returned)

    def turn_boundary(self, conversation_key: str, turn_id: str, started: bool) -> None:
        """Track the current turn; never emits a turn event."""
        with self._state_lock:
            self._turn_ids[conversation_key] = turn_id if started else None

    def text(self, conversation_key: str, markdown: str) -> None:
        if not self.may_mirror():
            return
        turn_id = self._turn_id(conversation_key)
        for chunk in split_body(encodable(markdown)):
            self._queue("bubble_final", body=chunk, turn_id=turn_id, bubble_id=secrets.token_hex(6))

    def status(self, conversation_key: str, lines: Sequence[StatusLine]) -> None:
        if not self.may_mirror():
            return
        turn_id = self._turn_id(conversation_key)
        tool_run: List[StatusLine] = []
        for line in lines:
            if line.kind == StatusKind.TOOL:
                tool_run.append(line)
                continue
            self._queue_tool_run(tool_run, turn_id)
            tool_run = []
            self._queue_notice(line.label, line.level, line.repeat_count)
        self._queue_tool_run(tool_run, turn_id)

    def _queue_tool_run(self, tool_lines: Sequence[StatusLine], turn_id: Optional[str]) -> None:
        if tool_lines:
            self._queue("status", turn_id=turn_id,
                        meta={"lines": [status_line_to_meta(line) for line in tool_lines]})

    def notice(self, conversation_key: str, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        if not self.may_mirror():
            return
        self._queue_notice(text, level)

    def _queue_notice(self, text: str, level: NoticeLevel, repeat_count: int = 1) -> None:
        meta: Dict[str, Any] = {"level": NoticeLevel(level).value}
        if repeat_count > 1:
            meta["repeat_count"] = repeat_count
        self._queue("notice", body=encodable(text), meta=meta)

    # Inbound (the core's hook, after the lock gate)

    def owner_message(self, conversation_key: str, message: MirroredOwnerMessage) -> None:
        """Queue one ``user_msg`` for ``message`` (once per ``mirror_id``)."""
        # The room check comes before any photo copy: a dropped message must copy nothing.
        if not self.may_mirror() or not self._writer_has_room() or not self._remember_once(message.mirror_id):
            return
        meta: Dict[str, Any] = {"mirror_id": message.mirror_id}
        attachments = [self._attachment_entry(attachment) for attachment in message.attachments
                       if attachment.kind in ATTACHMENT_KINDS]
        if attachments:
            meta["attachments"] = attachments
        if message.is_command:
            meta["command"] = True
        if message.transcript_failed:
            meta["transcript"] = {"text": None, "failed": True}
        elif message.transcript is not None:
            meta["transcript"] = {"text": encodable(message.transcript[:MAX_TRANSCRIPT_CHARS])}
        body = encodable(message.text) if message.text is not None else None
        self._queue("user_msg", body=body, meta=meta)

    def _remember_once(self, mirror_id: str) -> bool:
        """False when ``mirror_id`` was already mirrored (bounded memory)."""
        with self._state_lock:
            if mirror_id in self._mirrored_ids:
                return False
            self._mirrored_ids.add(mirror_id)
            self._mirrored_order.append(mirror_id)
            while len(self._mirrored_order) > MIRROR_ID_MEMORY:
                self._mirrored_ids.discard(self._mirrored_order.popleft())
            return True

    def _attachment_entry(self, attachment: MirroredAttachment) -> Dict[str, Any]:
        entry = empty_attachment(attachment.kind)
        entry["size"] = optional_count(attachment.size_bytes)
        if attachment.kind in ("voice", "video"):
            entry["duration_s"] = optional_count(attachment.duration_seconds)
        elif attachment.kind == "document":
            entry["name"] = sanitize_document_display_name(attachment.name)
        elif attachment.kind == "photo":
            record = mirror_media.try_copy_photo(self.chat_dir, attachment.local_path)
            if record is not None:
                entry.update({"media_id": record["media_id"], "mime": record["mime"], "size": record["size"],
                              "width": record["width"], "height": record["height"]})
        return entry
