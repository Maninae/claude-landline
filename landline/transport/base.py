"""Transport contracts: the seam between the Landline core and a messaging backend.

The core (lock gate, command routing, batching, inject queue, the Claude
dispatcher and the ordered ``StreamSender``) never imports a backend. It talks
to backends only through the types below. Telegram is the first backend
(``landline.transport.telegram``); a web chat backend can plug in later.

Ownership split:
- **Transport** (one per backend): receives inbound traffic, proves it came
  from the backend's owner identity, turns it into ``InboundItem``s, makes
  items durable-done on ``commit_item``, fetches media lazily, and builds
  ``Sink``s. Skips that carry no content (edits, anonymous senders,
  non-owner senders) are consumed inside the transport and never reach the core.
- **Core**: everything with a user-visible rule: unlock gate, lockout,
  commands, /pause, batching and coalescing, overflow cap, inject queue,
  dispatch, notices, failure handling, ordering of outbound content.
- **Sink** (one per conversation): renders core output into the backend's
  wire format. Synchronous; a send that raises leaves the core's commit
  decision intact (the core commits only after a notice was delivered).

Invariants:
- Media is fetched lazily via ``Transport.fetch_media`` AFTER the core's
  lock gate, so a locked session never leaves downloaded files in a cache.
- ``TransportHooks.wake`` is called only AFTER the item is queued inside the
  transport, so a woken core always finds it on ``drain()``.
- ``TransportHooks.request_pause`` is the out-of-band /pause path: called from
  any thread, O(1), only for an owner-verified pause.
- Status lines and notices are structured; each sink renders them. The core
  never builds backend markup (no HTML in ``landline.claude``).

Python 3.9, stdlib only: no ``X | None``, no ``match``.
"""

from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

try:  # typing.Protocol exists on 3.8+; the guard keeps static tools quiet.
    from typing import Protocol
except ImportError:  # pragma: no cover - 3.7 and older are unsupported anyway
    Protocol = object  # type: ignore


class InboundKind(str, Enum):
    """What an inbound item is, as far as the core's routing cares."""

    TEXT = "text"
    COMMAND = "command"            # text starting with "/" (not /pause)
    PAUSE = "pause"                # /pause, routed before commands
    PHOTO = "photo"                # one image; albums share media_group_id
    VOICE = "voice"                # voice note, audio file, or round video note
    DOCUMENT = "document"          # a file; core applies the allowlist gate
    VIDEO = "video"
    UNLOCK_ATTEMPT = "unlock_attempt"  # passphrase from a dedicated field (web); never logged
    UNSUPPORTED = "unsupported"    # sticker, animation, empty message, ...


class AckState(str, Enum):
    """Receipt states a sink may show on an inbound item (Telegram: reactions)."""

    RECEIVED = "received"   # accepted for processing (Telegram 👀)
    DONE = "done"           # the turn that consumed it succeeded (Telegram 👌)
    CLEARED = "cleared"     # bailed out (locked, failed download, ...): remove the receipt


class NoticeLevel(str, Enum):
    """Daemon notice severity. Telegram renders every level as italic text."""

    INFO = "info"
    WARNING = "warning"


class StatusKind(str, Enum):
    """Entries that share the sender's status bucket."""

    TOOL = "tool"       # a tool_use summary (Bash, Read, Agent, ...)
    NOTICE = "notice"   # a daemon notice ordered behind the turn's bubbles


@dataclass(frozen=True)
class MediaRef:
    """A not-yet-fetched attachment. Metadata is UNTRUSTED (sender-controlled).

    Attributes:
        ref: backend handle passed back to ``fetch_media`` (Telegram file_id).
        source_field: backend field it came from (Telegram: photo, voice,
            audio, video_note, video, document). Handlers use it for naming.
        size_bytes / mime_type / duration_seconds: as advertised by the sender.
        original_filename: UNTRUSTED; never log it, XML-escape it for Claude.
    """

    ref: str
    source_field: str
    size_bytes: Optional[int] = None
    mime_type: Optional[str] = None
    duration_seconds: Optional[int] = None
    original_filename: Optional[str] = None


@dataclass(frozen=True)
class InboundItem:
    """One owner-verified inbound unit (one Telegram update with a message).

    Attributes:
        transport_name: backend that produced it ("telegram").
        item_id: commit key, unique per transport (Telegram: str(update_id)).
        conversation_id: reply target inside the transport (Telegram: chat id).
        sender_identity: backend-native sender id, already owner-verified.
        kind: routing kind.
        received_at_epoch: sender-side timestamp, None when unknown.
        text: body, caption, or the full command line ("/new foo").
        media: attachments to fetch lazily (photo: the largest size only).
        media_group_id: album id; items sharing it dispatch as one turn.
        ack_ref: handle for ``Sink.ack`` (Telegram: str(message_id)); None
            when the item cannot carry a receipt.
        has_unsupported_media: for UNSUPPORTED, whether media was attached
            (selects the notice wording).
        native: backend-private payload (the raw Telegram message dict).
            The core must never read it; only the owning transport may.
    """

    transport_name: str
    item_id: str
    conversation_id: str
    sender_identity: str
    kind: InboundKind
    received_at_epoch: Optional[float] = None
    text: Optional[str] = None
    media: Tuple[MediaRef, ...] = ()
    media_group_id: Optional[str] = None
    ack_ref: Optional[str] = None
    has_unsupported_media: bool = False
    native: Any = None


@dataclass(frozen=True)
class TransportCapabilities:
    """What a backend can render. Declared now; the core does not read them yet
    (Phase 1 has one backend). Branch on these, never on transport names."""

    max_message_chars: int          # Telegram 4096
    markup: str                     # "telegram_html" | "markdown"
    renders_tables: bool            # Telegram False
    streams_deltas: bool            # Telegram False (bubbles, no live edits)
    supports_ack_reactions: bool    # Telegram True (gated by config at send time)
    can_send_media: bool            # Telegram False in-daemon today
    push_when_away: bool            # Telegram False (the app notifies natively)


@dataclass(frozen=True)
class StatusLine:
    """One structured status-bucket entry.

    Attributes:
        kind: TOOL summary or ordered NOTICE.
        label: the visible line, or the code block's caption when ``code`` is set
            (e.g. label "Shell", code "git status").
        code: optional monospace detail; None means ``label`` is the whole line.
        repeat_count: consecutive identical entries collapsed into this one.
        level: notice severity (NOTICE only).

    Equality ignores nothing: two lines collapse only when every field but
    ``repeat_count`` matches (see ``same_content``).
    """

    kind: StatusKind
    label: str
    code: Optional[str] = None
    repeat_count: int = 1
    level: NoticeLevel = NoticeLevel.INFO

    def same_content(self, other: "StatusLine") -> bool:
        """True when ``other`` would collapse into this line ("(N times)")."""
        return (
            self.kind == other.kind
            and self.label == other.label
            and self.code == other.code
            and self.level == other.level
        )


@dataclass(frozen=True)
class MirroredAttachment:
    """One attachment of a mirrored owner message (``MirroredOwnerMessage``).

    Attributes:
        kind: "photo" | "voice" | "video" | "document".
        local_path: photos only: the file the core already fetched (the
            mirror copies it); None for every other kind or a failed fetch.
        size_bytes / duration_seconds: as advertised by the sender (UNTRUSTED).
        name: documents only: the sender's file name (UNTRUSTED; the mirror
            sanitizes it for display and never logs it).
    """

    kind: str
    local_path: Optional[str] = None
    size_bytes: Optional[int] = None
    duration_seconds: Optional[int] = None
    name: Optional[str] = None


@dataclass(frozen=True)
class MirroredOwnerMessage:
    """An owner message handed to a mirroring sink's ``mirror_owner_message`` hook.

    Built by the core only after the lock gate passed, from the ORIGINAL owner
    text (never the prompt Claude sees). Plain sinks have no hook; the core
    looks it up with ``getattr(sink, "mirror_owner_message", None)``.

    Attributes:
        mirror_id: dedupe key, ``"tg-" + item_id`` (album: the first item's id).
        text: the owner's text, caption, or command line (None for media only).
        attachments: in order; empty for text and commands.
        is_command: a slash command (``/pause`` included).
        transcript / transcript_failed: voice only; exactly one is set.
    """

    mirror_id: str
    text: Optional[str]
    attachments: Tuple[MirroredAttachment, ...] = ()
    is_command: bool = False
    transcript: Optional[str] = None
    transcript_failed: bool = False


class Sink(Protocol):
    """Outbound surface for ONE conversation. Every method is synchronous.

    Only ``StreamSender`` (turn content and queued notices) and the core's
    direct-notice paths call these. ``ack`` and ``send_typing`` are
    fire-and-forget and must never raise.
    """

    transport_name: str
    conversation_id: str
    capabilities: TransportCapabilities

    @property
    def conversation_key(self) -> str:
        """Stable registry key, e.g. "telegram:123". One StreamSender per key."""
        ...

    def send_text(self, markdown: str) -> None:
        """Send one markdown message (the transport chunks and converts it)."""
        ...

    def send_text_delta(self, markdown_so_far: str, bubble_id: str) -> None:
        """Live-typing update for streaming backends; no-op unless streams_deltas."""
        ...

    def send_status(self, lines: Sequence[StatusLine]) -> None:
        """Send one batch of status-bucket entries as a single message."""
        ...

    def send_notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        """Send one daemon notice directly (no live sender to order it behind)."""
        ...

    def send_media(self, path: str, caption: Optional[str] = None) -> None:
        """Send a local file. Only valid when capabilities.can_send_media."""
        ...

    def send_typing(self) -> None:
        """Pulse the typing indicator (Telegram: one sendChatAction)."""
        ...

    def ack(self, ack_refs: Sequence[str], state: AckState) -> None:
        """Set or clear receipts on inbound items, in order. Never raises."""
        ...

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        """Mark a turn start/end for backends that group bubbles; may no-op."""
        ...

    def send_transcript(self, ack_ref: Optional[str], text: Optional[str]) -> None:
        """Show a voice note's transcript under the owner's message; None = transcription failed.

        Called by the voice handler before dispatch (text), or with None when
        the note will not be dispatched (failed, timed out, too long, or paused).
        May no-op; never raises.
        """
        ...


@dataclass
class TransportHooks:
    """Callbacks the core hands each transport at ``start``.

    ``notify_owner(transport_name, text)`` (optional, any thread, never
    raises) tells the operator about a transport's own health problem on the
    PRIMARY transport's owner conversation; when the problem transport is the
    primary itself, it goes out as an out-of-band health alert instead.
    """

    wake: Callable[[], None]
    request_pause: Callable[[str], None]   # arg: transport name
    notify_owner: Optional[Callable[[str, str], None]] = None


@dataclass
class TransportContext:
    """Shared core state a transport may persist into (Telegram: the cursor).

    Attributes:
        state / persist_state: the daemon state dict and its saver; the saver
            returns False when the write failed (None from a test double
            counts as written).
        lock_state: OPTIONAL read of the session lock with unlock expiry
            applied: returns ``"locked"`` or ``"unlocked"``. Read-only, cheap,
            safe from any thread (the web chat's poll thread calls it). None
            when the core does not provide it (tests); Telegram ignores it,
            the web chat publishes changes to its log. It is the ONLY source
            of lock state a transport may publish.
    """

    state: Dict[str, Any]
    persist_state: Callable[[Dict[str, Any]], Optional[bool]]
    lock_state: Optional[Callable[[], str]] = None


class Transport(Protocol):
    """One messaging backend. All methods except the hooks run on the main loop."""

    name: str
    capabilities: TransportCapabilities

    def start(self, hooks: TransportHooks) -> None:
        """Start receiving. Must be called before drain()."""
        ...

    def signal_stop(self) -> None:
        """Non-blocking stop request (safe from a signal handler)."""
        ...

    def stop(self) -> None:
        """Stop and release background threads."""
        ...

    def drain(self) -> List[InboundItem]:
        """Return queued items without blocking (may run transport-local skips)."""
        ...

    def has_pending(self) -> bool:
        """True when more inbound is already queued (drives the coalescence wait)."""
        ...

    def commit_item(self, item: InboundItem) -> None:
        """Durably mark ``item`` processed; it must never be redelivered."""
        ...

    def release_items(self, items: Sequence[InboundItem]) -> None:
        """Make uncommitted items redeliverable after a batch-level error."""
        ...

    def fetch_media(
        self,
        media: MediaRef,
        dest_filename: str,
        target_dir: Optional[Path] = None,
        size_cap: Optional[int] = None,
    ) -> Optional[str]:
        """Fetch one attachment to a local path; None on failure."""
        ...

    def sink_for(self, conversation_id: str) -> Sink:
        """Sink for a conversation id that this transport produced."""
        ...

    def owner_conversation_id(self) -> str:
        """Where daemon-initiated output goes (overflow, internal error, restart)."""
        ...

    def check_health(self) -> None:
        """Called every main-loop iteration (rate-limit internally)."""
        ...
