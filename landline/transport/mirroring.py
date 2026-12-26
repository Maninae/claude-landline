"""Mirroring wrapper: a transport whose sinks also copy their output to a mirror.

Core-neutral (no backend import): ``transport.registry`` wraps the Telegram
transport in ``MirroringTransport`` when the web chat should show Telegram
traffic too, and hands it a ``mirror_factory`` (the web chat's ``build_mirror``).

- ``MirroringTransport`` proxies every attribute and ``Transport`` method of its
  source unchanged, except ``sink_for``: that returns one CACHED
  ``MirroredSink`` per conversation id (stable identity: ``StreamSender`` and the
  pump's idle route key on the sink).
- ``MirroredSink`` forwards every ``Sink`` call to the inner sink FIRST and
  unchanged. Only after the inner call RETURNS does it hand the same content to
  the mirror; an inner raise propagates exactly as before and nothing is
  mirrored. Every mirror call is wrapped: an exception is logged by class name
  and never reaches the caller, so the source's wire path cannot change.
- ``mirror_owner_message(message)`` (never raises) is the inbound hook the
  core finds with ``getattr(sink, "mirror_owner_message", None)``.
- Not mirrored: ``send_typing``, ``ack``, ``send_text_delta``, ``send_media``,
  ``send_transcript`` (voice transcripts ride inline on the owner message).
  ``turn_boundary`` only tells the mirror the current turn id.
- One direction only: nothing here ever calls the source for the mirror.
- A mirror factory that raises leaves the source sinks working with mirroring
  off (``NULL_MIRROR``); it is retried on a later ``sink_for``.

Python 3.9, stdlib only.
"""

import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

from landline.runtime.logging import log
from landline.transport.base import (
    AckState,
    InboundItem,
    MediaRef,
    MirroredOwnerMessage,
    NoticeLevel,
    StatusLine,
    TransportHooks,
)


# A mirror factory that raised is retried at most this often (from ``sink_for``).
MIRROR_FACTORY_RETRY_SECONDS = 60.0


class NullMirror:
    """Stands in while the real mirror could not be built: every call is a no-op."""

    def __getattr__(self, method_name: str) -> Any:
        if method_name.startswith("__"):
            raise AttributeError(method_name)
        return lambda *args, **kwargs: None


NULL_MIRROR = NullMirror()


class MirroredSink:
    """A source sink plus a one-way copy of its content into ``mirror``."""

    def __init__(self, inner: Any, mirror: Any) -> None:
        self.inner = inner
        self._mirror = mirror

    @property
    def transport_name(self) -> str:
        return self.inner.transport_name

    @property
    def conversation_id(self) -> str:
        return self.inner.conversation_id

    @property
    def capabilities(self) -> Any:
        return self.inner.capabilities

    @property
    def conversation_key(self) -> str:
        return self.inner.conversation_key

    def _mirror_call(self, method_name: str, *args: Any) -> None:
        """Run one mirror method; any failure is logged by class name and swallowed."""
        try:
            getattr(self._mirror, method_name)(self.inner.conversation_key, *args)
        except Exception as mirror_error:
            log("mirror %s failed (ignored): %s" % (method_name, type(mirror_error).__name__))

    def send_text(self, markdown: str) -> None:
        self.inner.send_text(markdown)
        self._mirror_call("text", markdown)

    def send_text_delta(self, markdown_so_far: str, bubble_id: str) -> None:
        self.inner.send_text_delta(markdown_so_far, bubble_id)

    def send_status(self, lines: Sequence[StatusLine]) -> None:
        self.inner.send_status(lines)
        self._mirror_call("status", list(lines))

    def send_notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        self.inner.send_notice(text, level)
        self._mirror_call("notice", text, level)

    def send_media(self, path: str, caption: Optional[str] = None) -> None:
        self.inner.send_media(path, caption)

    def send_typing(self) -> None:
        self.inner.send_typing()

    def ack(self, ack_refs: Sequence[str], state: AckState) -> None:
        self.inner.ack(ack_refs, state)

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        self.inner.turn_boundary(turn_id, started)
        self._mirror_call("turn_boundary", turn_id, started)

    def send_transcript(self, ack_ref: Optional[str], text: Optional[str]) -> None:
        send_transcript = getattr(self.inner, "send_transcript", None)
        if send_transcript is not None:
            send_transcript(ack_ref, text)

    def mirror_owner_message(self, message: MirroredOwnerMessage) -> None:
        """Inbound hook: copy one owner message to the mirror. Never raises."""
        self._mirror_call("owner_message", message)

    def __getattr__(self, name: str) -> Any:
        # Anything else the core probes for (a backend extra) is the inner sink's.
        if name == "inner":
            raise AttributeError(name)
        return getattr(self.inner, name)


class MirroringTransport:
    """``source`` unchanged, except that its sinks are ``MirroredSink``s.

    Args:
        source: the transport whose traffic is mirrored (Telegram).
        mirror_factory: ``() -> mirror``, called once on first use.
    """

    def __init__(self, source: Any, mirror_factory: Callable[[], Any]) -> None:
        self.source = source
        self._mirror_factory = mirror_factory
        self._mirror: Any = None
        self._factory_failed_at: Optional[float] = None
        self._sinks: Dict[str, MirroredSink] = {}
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return self.source.name

    @property
    def capabilities(self) -> Any:
        return self.source.capabilities

    def start(self, hooks: TransportHooks) -> None:
        self.source.start(hooks)

    def signal_stop(self) -> None:
        self.source.signal_stop()

    def stop(self) -> None:
        self.source.stop()

    def drain(self) -> List[InboundItem]:
        return self.source.drain()

    def has_pending(self) -> bool:
        return self.source.has_pending()

    def commit_item(self, item: InboundItem) -> None:
        self.source.commit_item(item)

    def release_items(self, items: Sequence[InboundItem]) -> None:
        self.source.release_items(items)

    def fetch_media(self, media: MediaRef, dest_filename: str, target_dir: Any = None,
                    size_cap: Optional[int] = None) -> Optional[str]:
        return self.source.fetch_media(media, dest_filename, target_dir=target_dir, size_cap=size_cap)

    def owner_conversation_id(self) -> str:
        return self.source.owner_conversation_id()

    def check_health(self) -> None:
        self.source.check_health()

    def sink_for(self, conversation_id: str) -> MirroredSink:
        """One cached ``MirroredSink`` per conversation id around the source's sink."""
        inner = self.source.sink_for(conversation_id)
        with self._lock:
            sink = self._sinks.get(conversation_id)
            mirror = self._current_mirror()
            if sink is not None and sink.inner is inner:
                sink._mirror = mirror
                return sink
            if sink is None:
                sink = MirroredSink(inner, mirror)
                self._sinks[conversation_id] = sink
                return sink
            sink.inner = inner   # the source rebuilt its sink: keep our stable identity
            sink._mirror = mirror
            return sink

    def _current_mirror(self) -> Any:
        """The mirror, built on first use; ``NULL_MIRROR`` while the factory fails (caller holds the lock).

        A failing factory never takes the source sink down: it is logged by class
        name and retried at most every ``MIRROR_FACTORY_RETRY_SECONDS``.
        """
        if self._mirror is not None:
            return self._mirror
        now = time.monotonic()
        if self._factory_failed_at is not None and now - self._factory_failed_at < MIRROR_FACTORY_RETRY_SECONDS:
            return NULL_MIRROR
        try:
            self._mirror = self._mirror_factory()
        except Exception as factory_error:
            self._factory_failed_at = now
            log("mirror could not be built (%s); mirroring off for now" % type(factory_error).__name__)
            return NULL_MIRROR
        for sink in self._sinks.values():
            sink._mirror = self._mirror
        return self._mirror

    def __getattr__(self, name: str) -> Any:
        # Backend extras the core probes for (``max_video_fetch_bytes``, test seams).
        if name == "source":
            raise AttributeError(name)
        return getattr(self.source, name)
