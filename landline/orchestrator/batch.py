"""Per-batch item processing for the ``LandlineDaemon`` main loop.

- Each helper takes the daemon coordinator as its first arg; all state stays
  on the daemon (per-batch trackers are set up and torn down in
  ``process_item_batch``).
- Output always goes through the item's own ``Sink`` (``daemon._sink_for_item``);
  daemon-initiated output with no item goes to ``daemon._owner_sink()``.
- Commit order is load-bearing: notices go out BEFORE the items they answer
  are committed; a failed send raises into item isolation (retry, then
  dead-letter), never leaving an item neither committed nor released.
- An item is marked finished (``daemon._mark_finished``) once its side
  effect happened, so a retry only commits it (``finished_items``).
- The unlock gate (passphrase tries, LOCKED_HELP) lives in ``lock_gate``.
- Owner texts, commands and ``/pause`` are handed to a mirroring sink
  (``runtime.owner_mirror``) after the lock gate, before their reply.
"""

import time
from datetime import datetime
from typing import List, Optional

from landline.config import INJECT_QUEUE_DIR, LOCKED_HELP, TIMEZONE, USER_NAME
from landline.media.document import process_document_batch
from landline.media.photo import process_photo_batch
from landline.media.video import process_video_batch
from landline.media.voice import process_voice_batch
from landline.orchestrator.lock_gate import (  # noqa: F401 (re-exported host API)
    check_lock_gate,
    commit_unlocking_items,
    group_by_conversation,
    process_unlock_attempts,
    try_passphrase_once,
)
from landline.runtime.batch_classifier import classify_items
from landline.runtime.inject import drain_inject_queue
from landline.runtime.logging import log
from landline.runtime.owner_mirror import mirror_command_item, mirror_text_item
from landline.runtime.prompt_guard import neutralize_plain_text
from landline.runtime.source_tag import source_tag_for_transport
from landline.runtime.state import log_conversation
from landline.transport.base import AckState, InboundItem, Sink

NOTHING_TO_PAUSE_REPLY = "(Nothing to pause.)"
# State key: the conversation of the last dispatched turn (``{"transport", "conversation_id"}``).
LAST_TURN_ROUTE_KEY = "last_turn_route"
COMMIT_FIRST_FAILED_NOTICE = "(%s did not run: it could not be recorded first. Retrying.)"


def _command_name(text: Optional[str]) -> str:
    """The command word only (never its argument text) for a notice."""
    words = (text or "").split()
    return words[0].lower()[:40] if words else "The command"


def process_item_batch(daemon, items: List[InboundItem]) -> None:
    """Classify + process one drained batch (pause, unlock, commands, media, text).

    Initializes the per-batch trackers (RECEIVED acks, LOCKED_HELP coalescing,
    /pause deferral) and clears them in ``finally`` so a mid-batch exception
    can't leak state into the next batch.
    """
    daemon._batch_acked_items = []
    daemon._batch_locked_help_conversations = set()
    daemon._batch_pause_was_deferred = False
    daemon._batch_dispatch_attempted = False
    daemon._batch_pause_notify_sink = None
    try:
        classify_and_dispatch(daemon, items)
    finally:
        daemon._batch_acked_items = None
        daemon._batch_locked_help_conversations = None
        daemon._batch_pause_was_deferred = False
        daemon._batch_dispatch_attempted = False
        daemon._batch_pause_notify_sink = None


def classify_and_dispatch(daemon, items: List[InboundItem]) -> None:
    """Pass 1 classifies (inline skips), pass 2 runs /pause first, then the rest.

    - Dispatch-pending leaves the pause flag set so the watchdog can consume it
      mid-stream during the upcoming Claude call.
    - Videos do not count as dispatch-pending: their handler commits and
      downloads in the background, so there is nothing here to interrupt.
    """
    buckets = classify_items(daemon, items)
    handle_pause_items(
        daemon,
        buckets.pauses,
        dispatch_pending=bool(
            buckets.texts or buckets.photos or buckets.documents or buckets.voices
        ),
    )
    try:
        process_unlock_attempts(daemon, buckets.unlock_attempts)
        process_commands(daemon, buckets.commands)
        if buckets.photos and daemon.running:
            process_photo_batch(daemon, buckets.photos)
        if buckets.voices and daemon.running:
            process_voice_batch(daemon, buckets.voices)
        if buckets.documents and daemon.running:
            process_document_batch(daemon, buckets.documents)
        if buckets.videos and daemon.running:
            process_video_batch(daemon, buckets.videos)
        if buckets.texts and daemon.running:
            for conversation_texts in group_by_conversation(daemon, buckets.texts).values():
                if not daemon.running:
                    break
                process_text_batch(daemon, conversation_texts)
    finally:
        drain_deferred_pause_items(daemon)
        consume_stranded_pause_flag(daemon)


def drain_deferred_pause_items(daemon) -> None:
    """Commit /pause items whose commit was deferred until after dispatch."""
    while daemon._deferred_pause_items:
        daemon._commit_item(daemon._deferred_pause_items.pop(0))


def consume_stranded_pause_flag(daemon) -> None:
    """Clear a /pause flag deferred this batch when no Claude call ever ran.

    - Deferral leaves ``_pause_requested`` set for the upcoming Claude call to
      consume (watchdog interrupt, then cleared in ``_finalize_response``).
    - If no Claude call ran (locked gate, silent unlock, failed download,
      whisper timeout, unsupported doc, backoff-gated dispatch, or an exception
      before ``_invoke_claude_call``), a stranded flag would fire "(Paused.)"
      on the NEXT unrelated turn.
    - Locked session stays silent: the lock gate already sent LOCKED_HELP.
    - No-op when a real Claude call ran (``_batch_dispatch_attempted``): the
      dispatcher owns the flag's lifecycle there.

    See docs/ARCHITECTURE.md "Deferred /pause — stranded flag".
    """
    if not daemon._batch_pause_was_deferred:
        return
    if daemon._batch_dispatch_attempted:
        return
    if not daemon._pause_requested.is_set():
        return
    daemon._pause_requested.clear()
    if daemon._lock_manager.is_locked:
        return
    sink = daemon._batch_pause_notify_sink or daemon._owner_sink()
    try:
        sink.send_text(NOTHING_TO_PAUSE_REPLY)
    except Exception as pause_notify_error:
        log("Failed to send deferred /pause notice: %s" % type(pause_notify_error).__name__)


def handle_pause_items(daemon, pause_items: List[InboundItem], dispatch_pending: bool) -> None:
    """Log /pause, commit (or defer), and when no dispatch is pending notify + clear.

    Args:
        pause_items: /pause items this batch.
        dispatch_pending: True if the batch will invoke Claude; the flag stays
            set and the commit waits until after dispatch.

    - At most one LOCKED_HELP or "(Nothing to pause.)" per batch.
    - An idle /pause replies and clears the flag even when its commit fails
      (the error is re-raised after; the item is finished, so its retry only
      commits), so a stranded flag can never interrupt the next turn.
    """
    notified = False
    for item in pause_items:
        log_conversation(USER_NAME, "/pause")
        mirror_command_item(daemon, item)
        if dispatch_pending:
            daemon._deferred_pause_items.append(item)
            daemon._batch_pause_was_deferred = True
            if daemon._batch_pause_notify_sink is None:
                daemon._batch_pause_notify_sink = daemon._sink_for_item(item)
            continue
        commit_error = None
        try:
            daemon._commit_item(item)
        except Exception as error:
            commit_error = error   # still reply and clear the flag; the retry only commits
        if not notified:
            notified = reply_to_idle_pause(daemon, daemon._sink_for_item(item))
        if commit_error is not None:
            raise commit_error


def reply_to_idle_pause(daemon, sink: Sink) -> bool:
    """Clear the /pause flag and say why nothing paused; True when a reply was sent."""
    daemon._lock_manager.check_expiry()
    if daemon._lock_manager.is_locked:
        daemon._pause_requested.clear()
        sink.send_text(LOCKED_HELP)
        return True
    if daemon._pause_requested.is_set():
        daemon._pause_requested.clear()
        sink.send_text(NOTHING_TO_PAUSE_REPLY)
        return True
    return False   # the flag was already consumed (e.g. by _finalize_response)


def process_commands(daemon, command_items: List[InboundItem]) -> None:
    """Route slash commands in order; each reply goes to its own conversation.

    - ``/doctor`` and custom commands commit BEFORE they run (at-most-once side
      effect); every other command commits after its reply (at-least-once).
    """
    for item in command_items:
        if not daemon.running:
            break
        # Launching commands commit first: a failed reply must never re-run them.
        committed_first = daemon._command_router.has_side_effect(item.text)
        if committed_first:
            try:
                daemon._commit_item_first(item)
            except Exception:
                # Not recorded, so not run: say so, then let the batch retry it.
                try:
                    daemon._sink_for_item(item).send_text(
                        COMMIT_FIRST_FAILED_NOTICE % _command_name(item.text))
                except Exception as notify_error:
                    log(f"Commit-first notice failed: {type(notify_error).__name__}")
                raise
        # Before the reply, so the mirror shows the command first (it re-checks the lock).
        mirror_command_item(daemon, item)
        response = daemon._command_router.handle(item.text)
        if response is not None:
            daemon._sink_for_item(item).send_text(response)
        if not committed_first:
            daemon._commit_item(item)
        daemon._dispatcher.last_process_time = time.time()


def inject_and_dispatch(
    daemon, text: str, items: List[InboundItem], sink: Optional[Sink] = None,
) -> None:
    """Drain the inject queue, prepend it, dispatch to Claude, then commit ``items``.

    Args:
        sink: reply target; defaults to the first item's sink (required when
            ``items`` is empty, e.g. the restart continuation).

    - Inject files travel WITH the text through ``send_to_claude`` and are
      committed only after the message reaches a real Claude call.
    - Only THIS dispatch's items get DONE on success: a mixed batch dispatches
      per media type, and a failed dispatch must never mark another's items.
    - ``_batch_dispatch_attempted`` is True ONLY when ``send_to_claude``
      confirms it reached ``_invoke_claude_call`` (see consume_stranded_pause_flag).
    """
    if sink is None:
        sink = daemon._sink_for_item(items[0])
    record_turn_route(daemon, sink)
    inject_prefix, consumed_paths = drain_inject_queue(INJECT_QUEUE_DIR)
    if inject_prefix:
        text = inject_prefix + "\n\n" + text
    if isinstance(daemon._batch_acked_items, list) and items:
        daemon._batch_acked_items = [
            acked for acked in daemon._batch_acked_items
            if not any(acked is item for item in items)
        ]
    claude_invoked = daemon._dispatcher.send_to_claude(
        text, sink,
        consumed_paths=consumed_paths,
        ack_refs=[item.ack_ref for item in items if item.ack_ref is not None],
    )
    daemon._batch_dispatch_attempted = bool(claude_invoked)
    # The turn ran: a retry of these items only commits them, never re-dispatches.
    daemon._mark_finished(items)
    for item in items:
        daemon._commit_item(item)


def record_turn_route(daemon, sink: Sink) -> None:
    """Save which conversation this turn answers (``state[LAST_TURN_ROUTE_KEY]``) before it starts.

    A restart requested from inside the turn (Claude runs the deploy script)
    kills the daemon mid-turn; the continuation then replies in this
    conversation (``restart.continuation_sink``). Saved only when it differs
    from the last route that was SAVED (``daemon._saved_turn_route``), so a
    failed save is retried at the next dispatch; a failure is logged and
    never blocks the turn.
    """
    try:
        route = {"transport": str(sink.transport_name), "conversation_id": str(sink.conversation_id)}
        daemon.state[LAST_TURN_ROUTE_KEY] = route
        if getattr(daemon, "_saved_turn_route", None) == route:
            return
        if daemon._persist_state():
            daemon._saved_turn_route = dict(route)
        else:
            daemon._saved_turn_route = None
            log("Turn route not saved (state write failed); retrying at the next dispatch")
    except Exception as route_error:
        log("Turn route not recorded: %s" % type(route_error).__name__)


def process_text_batch(daemon, text_items: List[InboundItem]) -> None:
    """Coalesce one conversation's texts into one Claude turn.

    - Locked with exactly one text: try it as the passphrase first.
    - Every bail-out (silent unlock, lock gate) clears the RECEIVED acks so a
      receipt never lingers without a DONE.
    """
    sink = daemon._sink_for_item(text_items[0])

    daemon._lock_manager.check_expiry()
    if daemon._lock_manager.is_locked and len(text_items) == 1:
        if try_passphrase_once(daemon, text_items[0]):
            commit_unlocking_items(daemon, text_items, sink, clear_acks=True)
            return

    if daemon._check_lock_gate(text_items):
        log(f"Sending LOCKED_HELP for batch of {len(text_items)} text message(s)")
        daemon._ack(text_items, AckState.CLEARED)
        return

    for item in text_items:
        mirror_text_item(daemon, item)
    coalesced_text = coalesce_messages(text_items)
    for item in text_items:
        log_conversation(USER_NAME, item.text)
    daemon._inject_and_dispatch(coalesced_text, text_items, sink=sink)


def format_received_at(item: InboundItem) -> str:
    """``YYYY-MM-DD HH:MM TZ`` for the item's sender timestamp, "" when unknown."""
    if not item.received_at_epoch:
        return ""
    received_at = datetime.fromtimestamp(item.received_at_epoch, tz=TIMEZONE)
    return received_at.strftime("%Y-%m-%d %H:%M %Z")


def coalesce_messages(text_items: List[InboundItem]) -> str:
    """Format one or more texts into a single Claude input.

    - One text: ``[via telegram] [<ts>]`` header line, then the text.
    - Several: each gets ``[message K] [via web] [<ts>]``, joined by ``---``.
    - The source tag is always present; the timestamp only when known.
    """
    if len(text_items) == 1:
        item = text_items[0]
        timestamp = format_received_at(item)
        header = source_tag_for_transport(item.transport_name)
        if timestamp:
            header += f" [{timestamp}]"
        return f"{header}\n{neutralize_plain_text(item.text or '')}"

    formatted_parts: List[str] = []
    for message_index, item in enumerate(text_items, 1):
        timestamp = format_received_at(item)
        header = (f"[message {message_index}] "
                  + source_tag_for_transport(item.transport_name)
                  + (f" [{timestamp}]" if timestamp else ""))
        formatted_parts.append(f"{header}\n{neutralize_plain_text(item.text or '')}")
    log(f"Coalesced {len(text_items)} messages into one turn")
    return "\n---\n".join(formatted_parts)
