"""``TelegramTransport``: the Telegram backend behind ``landline.transport.base.Transport``.

Owns the long-poll ``BackgroundPoller``, the update cursor, the transport-local
skips (edits, anonymous / unauthorized senders), the /pause fast path, the
network-outage alert latch and poller self-heal (``health.py``), and the
outbound spool replayer.

- Cursor (``state["last_update_id"]``) only moves forward, is persisted on
  every advance, and NEVER passes an update that was handed to the core but
  is not yet committed (``cursor.ContiguousCursor``): a released or
  not-yet-processed earlier update must stay redeliverable. The poller is
  told ``advance_processed_cursor`` with the same value.
- Commits that cannot move the cursor yet are persisted too
  (``state[SETTLED_AHEAD_STATE_KEY]``) before ``commit_item`` returns, and
  seeded back at start: a redelivered, already-committed update is
  committed as a skip and never re-run (a launching command behind a held
  cursor must not run twice after a crash or restart).
- ``commit_item`` raises when the state file could not be written: a
  commit that is not durable is not a commit.
- Triage raising ``MAX_TRIAGE_FAILURES`` times commits the update as a skip;
  a skip whose commit is not persisted is retried each drain (``skip_commits``);
  a drain never loses or duplicates an update (``drain_recovery``), and a full
  page with nothing new mid-turn alerts the owner (``flood_alert``).
- Only the owner chat is served (``chat.id`` compared as an int with the
  Keychain owner id); the first owner message seen in another chat raises
  one health alert per process.
- The poller dedup set is pruned only by ``release_items`` (batch error).
- ``download_file``, ``BackgroundPoller``, ``keychain_get``, ``_send_chunk``
  and ``time`` are module globals looked up at call time so tests can patch
  them here (``send_network_alert`` is patched in ``health``).

Python 3.9, stdlib only.
"""

import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from landline import config
from landline.runtime import notifications  # noqa: F401 (tests patch adapter.notifications)
from landline.runtime.logging import log
from landline.runtime.security import keychain_get
from landline.transport.base import (
    InboundItem,
    MediaRef,
    TransportContext,
    TransportHooks,
)
from landline.transport.telegram import spool as outbound_spool
from landline.transport.telegram.download import download_file
from landline.transport.telegram.health import NetworkOutageLatch, alert_foreign_chat_once, swap_poller
from landline.transport.telegram.capabilities import TELEGRAM_CAPABILITIES, TRANSPORT_NAME
from landline.transport.telegram.cursor import ContiguousCursor, settle_and_persist
from landline.transport.telegram.parse import (  # noqa: F401 (parse_chat_id re-exported)
    ParseSkip,
    extract_user_id,
    is_pause_text,
    parse_chat_id,
    parse_update,
)
from landline.transport.telegram.drain_recovery import (
    attach_page_observer, dedupe_updates, requeue_after_failed_drain, send_reject_reply, set_poller_hints)
from landline.transport.telegram.flood_alert import FloodAlert
from landline.transport.telegram.skip_commits import PendingSkipCommits
from landline.transport.telegram.poller import BackgroundPoller
from landline.transport.telegram.sink import TelegramSink
from landline.transport.telegram.spool import OutboundSpoolReplayer
from landline.transport.telegram.transport import _send_chunk

# Triage raising this many times for one update commits it as a skip.
MAX_TRIAGE_FAILURES = 3
# Telegram-only state key: committed update ids above last_update_id.
SETTLED_AHEAD_STATE_KEY = "telegram_settled_ahead"


class TelegramTransport:
    """One Telegram bot as a Landline transport.

    Args:
        context: shared core state; the cursor lives in ``context.state``.
        send_response_fn / send_typing_fn / send_html_fn: wire senders, passed to sinks.
        guard_fn: ``guard_fn(user_id: int) -> bool`` allowlist check on ``from.id``.
        reject_fn: ``reject_fn(token, chat_id)`` called after an unauthorized skip.
        poller_factory: BackgroundPoller-compatible constructor; None means the
            module-level ``BackgroundPoller`` resolved at call time.

    - Missing Keychain token or chat id is fatal (log + ``sys.exit(1)``).
    """

    name = TRANSPORT_NAME
    capabilities = TELEGRAM_CAPABILITIES

    def __init__(
        self,
        context: TransportContext,
        send_response_fn: Callable[[str, str, str], None],
        send_typing_fn: Callable[[str, str], None],
        send_html_fn: Callable[[str, str, str], None],
        guard_fn: Callable[[Any], bool],
        reject_fn: Callable[[str, str], None],
        poller_factory: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.token = keychain_get("telegram-bot-token") or ""
        self.chat_id = keychain_get("telegram-chat-id") or ""
        if not self.token or not self.chat_id:
            log("FATAL: Missing telegram-bot-token or telegram-chat-id in Keychain")
            sys.exit(1)
        self._context = context
        self._send_response = send_response_fn
        self._send_typing = send_typing_fn
        self._send_html = send_html_fn
        self._guard_fn = guard_fn
        self._reject_fn = reject_fn
        self._poller_factory = poller_factory
        self._hooks: Optional[TransportHooks] = None
        self._poller: Optional[Any] = None
        self._spool_replayer: Optional[OutboundSpoolReplayer] = None
        self._sinks: Dict[str, TelegramSink] = {}
        self._stopping = False
        # Poller self-heal: check rate limit + swap counter.
        self._poller_stale_check_last_at = 0.0
        self._poller_stale_recovery_count = 0
        # Held here, not on the poller, so it survives poller swaps.
        self._network_latch = NetworkOutageLatch()
        self._cursor = ContiguousCursor()
        self._cursor.seed(
            context.state.get(SETTLED_AHEAD_STATE_KEY),
            context.state.get("last_update_id", 0),
        )
        self._triage_failures: Dict[int, int] = {}
        self._pending_skips = PendingSkipCommits(self._commit_update_id)
        self._flood_alert = FloodAlert()
        self._commit_failing = False        # an item commit's persist failed (pacing hint)
        self._handed_to_core: Set[int] = set()   # returned as items, not yet committed or released
        self._owner_chat_int = parse_chat_id(self.chat_id)
        self._foreign_chat_alert_sent = False

    # Lifecycle

    def _make_poller(self, **kwargs: Any) -> Any:
        """Construct a poller with this transport's callbacks wired in."""
        factory = self._poller_factory or BackgroundPoller
        poller = factory(
            token=self.token,
            on_update_queued=self._on_update_queued,
            on_network_error=self._network_latch.on_network_error,
            on_network_recovered=self._network_latch.on_network_recovered,
            **kwargs,
        )
        attach_page_observer(poller, self._flood_alert.observe)
        return poller

    def start(self, hooks: TransportHooks) -> None:
        """Reclaim orphaned spool files, then start the spool replayer and the poller.

        - Reclaim is a dir scan + rename only; never add a synchronous replay
          here (it can block startup for minutes when Telegram is unreachable).
        """
        self._hooks = hooks
        outbound_spool.ensure_spool_dir()
        reclaimed = outbound_spool.startup_reclaim_orphaned_inflight()
        if reclaimed:
            log(f"Reclaimed {reclaimed} orphaned inflight spool file(s) from previous run")
        self._poller = self._make_poller(
            initial_last_processed_update_id=self._context.state.get("last_update_id", 0),
        )
        self._spool_replayer = OutboundSpoolReplayer(send_fn=self._spool_replay_send)
        self._spool_replayer.start()
        self._poller.start()
        log("Background poller started")

    def signal_stop(self) -> None:
        """Signal-handler safe: set stop events only, never join."""
        self._stopping = True
        if self._poller is not None:
            self._poller.signal_stop()
        if self._spool_replayer is not None:
            self._spool_replayer.stop()

    def stop(self) -> None:
        """Stop the poller (joins up to POLL_TIMEOUT+5) and the spool replayer."""
        self._stopping = True
        if self._poller is not None:
            self._poller.stop()
        if self._spool_replayer is not None:
            self._spool_replayer.stop()

    # Inbound

    def drain(self) -> List[InboundItem]:
        """Non-blocking: drain the poller and return the owner-verified items.

        A raise puts back only the updates not yet triaged (``drain_recovery``);
        the poller paces duplicate pages while a commit is failing.
        """
        if self._poller is None:
            return []
        updates = dedupe_updates(self._poller.drain())
        try:
            items = self.items_from_updates(updates)
        except Exception as drain_error:
            requeue_after_failed_drain(self, updates, drain_error)
            raise
        set_poller_hints(self._poller, bool(len(self._pending_skips)) or self._commit_failing)
        return items

    def has_pending(self) -> bool:
        """True when the poller already holds more queued updates."""
        return self._poller is not None and self._poller.has_pending()

    def items_from_updates(self, updates: List[Dict]) -> List[InboundItem]:
        """Run transport-local skips inline, in update order; return the rest as items.

        - Stops early once a stop was signaled (the remainder stays uncommitted).
        - Unauthorized: log, commit, THEN a best-effort reject reply, at most
          ``MAX_QUEUED_UPDATES`` per call; no other reply is sent for a skip.
        - A raise while triaging one update (e.g. the state file cannot be
          written) is logged and that update is released for redelivery; the
          rest of the drain continues and the daemon never crashes here.
        """
        self._pending_skips.retry_due()   # skips whose commit was not persisted yet
        items: List[InboundItem] = []
        reject_replies_sent = 0
        for update in updates:
            if self._stopping:
                break
            redelivered_id = update.get("update_id") if isinstance(update, dict) else None
            if isinstance(redelivered_id, int) and not isinstance(redelivered_id, bool):
                if redelivered_id in self._pending_skips or redelivered_id in self._handed_to_core:
                    continue     # already triaged (a pending skip) or already in the core's hands
                if self._cursor.is_settled(redelivered_id):
                    log(f"Update {redelivered_id} was already committed; skipping the redelivery")
                    self._pending_skips.commit_skip(redelivered_id)
                    continue
            try:
                item, rejected_chat_id = self._triage_update(update)
            except Exception as triage_error:
                update_id = update.get("update_id", 0) if isinstance(update, dict) else 0
                if not isinstance(update_id, int) or isinstance(update_id, bool):
                    log(f"Update triage failed for an update without an id: {type(triage_error).__name__}")
                    continue
                failures = self._triage_failures.get(update_id, 0) + 1
                if failures >= MAX_TRIAGE_FAILURES:
                    self._triage_failures.pop(update_id, None)
                    log(f"Update triage failed {failures}x for update {update_id}; skipping it "
                        f"({type(triage_error).__name__})")
                    self._pending_skips.commit_skip(update_id)
                    continue
                self._triage_failures[update_id] = failures
                log(f"Update triage failed for update {update_id}, releasing for re-delivery: "
                    f"{type(triage_error).__name__}")
                self._cursor.hand_out(update_id)   # the cursor must wait for it
                if self._poller is not None:
                    self._poller.discard_queued_ids([update_id])
                continue
            if rejected_chat_id is not None:
                if reject_replies_sent < config.MAX_QUEUED_UPDATES:
                    reject_replies_sent += 1
                    send_reject_reply(self._reject_fn, self.token, rejected_chat_id)
                continue
            if item is not None:
                self._cursor.hand_out(int(item.item_id))
                self._handed_to_core.add(int(item.item_id))
                items.append(item)
        return items

    def _triage_update(self, update: Dict) -> Tuple[Optional[InboundItem], Optional[str]]:
        """Classify one update: (item, None), a committed skip (None, None), or an
        unauthorized sender already committed (None, chat_id to reject)."""
        parsed = parse_update(update)
        update_id = parsed.update_id
        if parsed.skip is ParseSkip.NO_MESSAGE:
            self._pending_skips.commit_skip(update_id)
            return None, None
        if parsed.skip is ParseSkip.MISSING_CHAT_ID:
            log(f"Dropping message with missing chat.id: update fields={list(parsed.message_keys)}")
            self._pending_skips.commit_skip(update_id)
            return None, None
        if parsed.skip is ParseSkip.MISSING_FROM_ID:
            log(
                "Dropping message with missing from.id: "
                f"chat_id={parsed.chat_id}, update_id={update_id}"
            )
            self._pending_skips.commit_skip(update_id)
            return None, None
        if not self._guard_fn(parsed.user_id):
            log(
                "Rejected message from unauthorized user: "
                f"from_id={parsed.user_id}, chat_id={parsed.chat_id}"
            )
            self._pending_skips.commit_skip(update_id)
            return None, parsed.chat_id
        if self._owner_chat_int is None or parse_chat_id(parsed.chat_id) != self._owner_chat_int:
            # The owner speaking in another chat (a group) must not re-route
            # replies or later background output there.
            log(f"Ignored owner message from non-owner chat: chat_id={parsed.chat_id}")
            self._foreign_chat_alert_sent = alert_foreign_chat_once(self._foreign_chat_alert_sent)
            self._pending_skips.commit_skip(update_id)
            return None, None
        return parsed.item, None

    def commit_item(self, item: InboundItem) -> None:
        """Durably advance the cursor past ``item`` (never redelivered after this).

        Raises:
            OSError: the state file could not be written, so the commit is
                not durable (a commit-first command then does not run).
        """
        persisted = self._commit_update_id(int(item.item_id))
        self._commit_failing = not persisted
        if not persisted:
            raise OSError("Telegram cursor state could not be persisted")
        self._handed_to_core.discard(int(item.item_id))

    def _commit_update_id(self, update_id: int) -> bool:
        """Settle + persist ``update_id`` transactionally (``cursor.settle_and_persist``); False if not persisted."""
        target, persisted = settle_and_persist(
            self._cursor, self._context.state, update_id,
            self._context.persist_state, SETTLED_AHEAD_STATE_KEY,
        )
        if persisted:
            self._triage_failures.pop(update_id, None)
        if target is not None and self._poller is not None:   # only after a successful persist
            self._poller.advance_processed_cursor(target)
        return persisted

    def release_items(self, items: Sequence[InboundItem]) -> None:
        """Drop uncommitted items from the poller dedup set so a later poll re-queues them.

        - They stay outstanding for the cursor, which therefore never
          confirms past them and Telegram keeps redelivering them.
        """
        self._handed_to_core.difference_update(int(item.item_id) for item in items)
        if self._poller is None or not items:
            return
        self._poller.discard_queued_ids([int(item.item_id) for item in items])

    def fetch_media(
        self,
        media: MediaRef,
        dest_filename: str,
        target_dir: Optional[Path] = None,
        size_cap: Optional[int] = None,
    ) -> Optional[str]:
        """Download one attachment; None kwargs fall back to ``download_file`` defaults."""
        kwargs: Dict[str, Any] = {}
        if target_dir is not None:
            kwargs["target_dir"] = target_dir
        if size_cap is not None:
            kwargs["size_cap"] = size_cap
        return download_file(self.token, media.ref, dest_filename, **kwargs)

    # Outbound

    def sink_for(self, conversation_id: str) -> TelegramSink:
        """Cached ``TelegramSink`` for ``conversation_id`` (one per chat)."""
        sink = self._sinks.get(conversation_id)
        if sink is None:
            sink = TelegramSink(
                self.token, conversation_id,
                self._send_response, self._send_html, self._send_typing,
            )
            self._sinks[conversation_id] = sink
        return sink

    def owner_conversation_id(self) -> str:
        """The operator's own chat (Keychain ``telegram-chat-id``)."""
        return self.chat_id

    def _spool_replay_send(
        self, chat_id: str, chunk: str, html_mode: bool, label: str,
    ) -> Tuple[bool, Optional[int]]:
        """Spool replayer send_fn: one ``_send_chunk`` attempt, no re-persist.

        - Bypasses ``_send_with_retry`` (which would spool a fresh copy); the
          replayer's periodic pass is the retry loop.
        """
        ok, code, _retry_after = _send_chunk(self.token, chat_id, chunk, html_mode)
        return ok, code

    # Poller-thread callbacks (O(1), no blocking I/O)

    def _on_update_queued(self, update: Dict) -> None:
        """Fast /pause path, then wake the core (the update is already queued).

        - Only an allowlisted ``from.id`` in the owner chat may request a
          pause: a stranded flag from a stranger would interrupt the
          operator's next call.
        """
        try:
            message = update.get("message") or {}
            text = (message.get("text") or "").strip().lower()
            chat = message.get("chat")
            chat_id = parse_chat_id(chat.get("id")) if isinstance(chat, dict) else None
            if is_pause_text(text) and chat_id is not None and chat_id == self._owner_chat_int:
                user_id = extract_user_id(message)
                if user_id is not None and self._guard_fn(user_id) and self._hooks is not None:
                    self._hooks.request_pause(TRANSPORT_NAME)
                    log("/pause detected — requesting interrupt")
        finally:
            if self._hooks is not None:
                self._hooks.wake()

    # Health

    def check_health(self) -> None:
        """Replace a stalled poller in-process; rate-limited to POLL_STALE_CHECK_INTERVAL_SECONDS.

        - In-process swap (not exit) keeps the Claude subprocess and sender backlog alive.
        """
        now = time.time()
        if now - self._poller_stale_check_last_at < config.POLL_STALE_CHECK_INTERVAL_SECONDS:
            return
        self._poller_stale_check_last_at = now
        if self._poller is None:
            return
        staleness = now - self._poller.last_successful_poll()
        if staleness < config.POLL_STALE_ALERT_THRESHOLD_SECONDS:
            return
        log(
            f"Poller stall detected (last successful poll {int(staleness)}s "
            f"ago) — replacing in-process"
        )
        self._replace_poller(reason=f"stale for {int(staleness)}s")

    def _replace_poller(self, reason: str) -> None:
        """Swap the stalled poller for a fresh one (see ``health.swap_poller``)."""
        if self._poller is None:
            return
        new_poller = swap_poller(
            self._poller, self._make_poller, self._network_latch.outage_start_at,
        )
        self._poller = new_poller
        new_poller.start()
        self._poller_stale_recovery_count += 1
        log(f"Poller replaced (reason={reason}, recovery #{self._poller_stale_recovery_count})")
