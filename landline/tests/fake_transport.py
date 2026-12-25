"""``FakeTransport`` / ``FakeSink``: an in-memory backend for core tests.

Every call is appended to the transport's shared ``events`` list as a tuple
``(event_name, conversation_id_or_item_id, payload)``, so a test can assert
both WHAT the core did and in WHICH order (e.g. notice before commit).

No Telegram import anywhere: the core must work against this alone.
"""

from typing import Any, Dict, List, Optional, Sequence, Tuple

from landline.transport.base import (
    AckState,
    InboundItem,
    InboundKind,
    MediaRef,
    NoticeLevel,
    StatusLine,
    TransportCapabilities,
    TransportHooks,
)

FAKE_TRANSPORT_NAME = "fake"
FAKE_OWNER_CONVERSATION = "owner-conv"

FAKE_CAPABILITIES = TransportCapabilities(
    max_message_chars=10000,
    markup="markdown",
    renders_tables=True,
    streams_deltas=False,
    supports_ack_reactions=True,
    can_send_media=False,
    push_when_away=False,
)


class FakeSink:
    """Records every outbound call; ``fail_send_text`` makes ``send_text`` raise."""

    capabilities = FAKE_CAPABILITIES

    def __init__(self, transport: "FakeTransport", conversation_id: str) -> None:
        self.transport = transport
        self.transport_name = transport.name
        self.conversation_id = conversation_id
        self.fail_send_text = False

    @property
    def conversation_key(self) -> str:
        return "%s:%s" % (self.transport_name, self.conversation_id)

    def _record(self, event: str, payload: Any) -> None:
        self.transport.events.append((event, self.conversation_id, payload))

    def send_text(self, markdown: str) -> None:
        self._record("send_text", markdown)
        if self.fail_send_text:
            raise RuntimeError("fake send failure")

    def send_text_delta(self, markdown_so_far: str, bubble_id: str) -> None:
        self._record("send_text_delta", markdown_so_far)

    def send_status(self, lines: Sequence[StatusLine]) -> None:
        self._record("send_status", list(lines))

    def send_notice(self, text: str, level: NoticeLevel = NoticeLevel.INFO) -> None:
        self._record("send_notice", text)

    def send_media(self, path: str, caption: Optional[str] = None) -> None:
        raise NotImplementedError

    def send_typing(self) -> None:
        self._record("send_typing", None)

    def ack(self, ack_refs: Sequence[str], state: AckState) -> None:
        self._record("ack", (list(ack_refs), state))

    def turn_boundary(self, turn_id: str, started: bool) -> None:
        self._record("turn_boundary", started)

    def send_transcript(self, ack_ref: Optional[str], text: Optional[str]) -> None:
        self._record("send_transcript", (ack_ref, text))


class FakeTransport:
    """A ``Transport`` whose inbound queue the test fills with ``deliver``."""

    capabilities = FAKE_CAPABILITIES

    def __init__(self, name: str = FAKE_TRANSPORT_NAME, owner: str = FAKE_OWNER_CONVERSATION) -> None:
        self.name = name
        self.owner = owner
        self.events: List[Tuple[str, Any, Any]] = []
        self.queue: List[InboundItem] = []
        self.hooks: Optional[TransportHooks] = None
        self.started = False
        self.stop_signaled = False
        self.stopped = False
        self.health_checks = 0
        self.fetch_result: Optional[str] = "/fake/media/file"
        self.sinks: Dict[str, FakeSink] = {}

    # Test-side helpers

    def deliver(self, *items: InboundItem) -> None:
        """Queue items, THEN wake the core (the contract's wake-after-queue order)."""
        self.queue.extend(items)
        if self.hooks is not None:
            self.hooks.wake()

    def committed_ids(self) -> List[str]:
        return [payload for event, _, payload in self.events if event == "commit"]

    def released_ids(self) -> List[str]:
        return [payload for event, _, payload in self.events if event == "release"]

    def texts_sent(self, conversation_id: Optional[str] = None) -> List[str]:
        return [
            payload for event, conv, payload in self.events
            if event == "send_text" and (conversation_id is None or conv == conversation_id)
        ]

    def acks(self) -> List[Tuple[List[str], AckState]]:
        return [payload for event, _, payload in self.events if event == "ack"]

    def fetches(self) -> List[Tuple[str, str]]:
        return [payload for event, _, payload in self.events if event == "fetch_media"]

    # Transport protocol

    def start(self, hooks: TransportHooks) -> None:
        self.hooks = hooks
        self.started = True

    def signal_stop(self) -> None:
        self.stop_signaled = True

    def stop(self) -> None:
        self.stopped = True

    def drain(self) -> List[InboundItem]:
        items, self.queue = self.queue, []
        return items

    def has_pending(self) -> bool:
        return bool(self.queue)

    def commit_item(self, item: InboundItem) -> None:
        self.events.append(("commit", item.item_id, item.item_id))

    def release_items(self, items: Sequence[InboundItem]) -> None:
        for item in items:
            self.events.append(("release", item.item_id, item.item_id))

    def fetch_media(self, media: MediaRef, dest_filename: str, target_dir=None, size_cap=None) -> Optional[str]:
        self.events.append(("fetch_media", media.ref, (media.ref, dest_filename)))
        return self.fetch_result

    def sink_for(self, conversation_id: str) -> FakeSink:
        sink = self.sinks.get(conversation_id)
        if sink is None:
            sink = FakeSink(self, conversation_id)
            self.sinks[conversation_id] = sink
        return sink

    def owner_conversation_id(self) -> str:
        return self.owner

    def check_health(self) -> None:
        self.health_checks += 1


def make_item(
    item_id: Any,
    kind: InboundKind = InboundKind.TEXT,
    text: Optional[str] = None,
    conversation_id: str = FAKE_OWNER_CONVERSATION,
    transport_name: str = FAKE_TRANSPORT_NAME,
    media: Tuple[MediaRef, ...] = (),
    ack_ref: Optional[str] = "default",
    received_at_epoch: Optional[float] = None,
    has_unsupported_media: bool = False,
    media_group_id: Optional[str] = None,
) -> InboundItem:
    """An owner-verified item; ``ack_ref`` defaults to ``"ack-<item_id>"``."""
    return InboundItem(
        transport_name=transport_name,
        item_id=str(item_id),
        conversation_id=conversation_id,
        sender_identity="owner",
        kind=kind,
        received_at_epoch=received_at_epoch,
        text=text,
        media=media,
        media_group_id=media_group_id,
        ack_ref=("ack-%s" % item_id) if ack_ref == "default" else ack_ref,
        has_unsupported_media=has_unsupported_media,
    )
