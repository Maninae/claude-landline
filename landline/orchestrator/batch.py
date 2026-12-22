"""Per-batch item processing for the ``LandlineDaemon`` main loop.

- Each helper takes the daemon coordinator as its first arg; all state stays
  on the daemon (per-batch trackers are set up and torn down in
  ``process_item_batch``).
- Output always goes through the item's own ``Sink`` (``daemon._sink_for_item``);
  daemon-initiated output with no item goes to ``daemon._owner_sink()``.
- Commit order is load-bearing: notices go out BEFORE the items they answer
  are committed, so a failed send leaves them redeliverable.
"""

import time
from collections import OrderedDict
from datetime import datetime
from typing import List, Optional

from landline.config import INJECT_QUEUE_DIR, LOCKED_HELP, TIMEZONE, UNLOCKED_REPLY, USER_NAME
from landline.media.document import process_document_batch
from landline.media.photo import process_photo_batch
from landline.media.video import process_video_batch
from landline.media.voice import process_voice_batch
from landline.runtime.batch_classifier import classify_items
from landline.runtime.inject import drain_inject_queue
from landline.runtime.logging import log
from landline.runtime.state import log_conversation
from landline.transport.base import AckState, InboundItem, Sink

NOTHING_TO_PAUSE_REPLY = "(Nothing to pause.)"
COMMIT_FIRST_FAILED_NOTICE = "(%s did not run: it could not be recorded first. Retrying.)"


def _command_name(text: Optional[str]) -> str:
    """The command word only (never its argument text) for a notice."""
    words = (text or "").split()
    return words[0].lower()[:40] if words else "The command"


def group_by_conversation(daemon, items: List[InboundItem]) -> "OrderedDict[str, List[InboundItem]]":
    """Items keyed by their sink's ``conversation_key``, in first-seen order."""
    groups: "OrderedDict[str, List[InboundItem]]" = OrderedDict()
    for item in items:
        key = daemon._sink_for_item(item).conversation_key
        groups.setdefault(key, []).append(item)
    return groups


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
        log("Failed to send deferred /pause notice: %s" % pause_notify_error)


def handle_pause_items(daemon, pause_items: List[InboundItem], dispatch_pending: bool) -> None:
    """Log /pause, commit (or defer), and when no dispatch is pending notify + clear.

    Args:
        pause_items: /pause items this batch.
        dispatch_pending: True if the batch will invoke Claude; the flag stays
            set and the commit waits until after dispatch.

    - At most one LOCKED_HELP or "(Nothing to pause.)" per batch.
    """
    notified = False
    for item in pause_items:
        log_conversation(USER_NAME, "/pause")
        if dispatch_pending:
            daemon._deferred_pause_items.append(item)
            daemon._batch_pause_was_deferred = True
            if daemon._batch_pause_notify_sink is None:
                daemon._batch_pause_notify_sink = daemon._sink_for_item(item)
        else:
            daemon._commit_item(item)

        if dispatch_pending or notified:
            continue

        sink = daemon._sink_for_item(item)
        daemon._lock_manager.check_expiry()
        if daemon._lock_manager.is_locked:
            sink.send_text(LOCKED_HELP)
            daemon._pause_requested.clear()
            notified = True
        elif daemon._pause_requested.is_set():
            daemon._pause_requested.clear()
            sink.send_text(NOTHING_TO_PAUSE_REPLY)
            notified = True
        # else: the flag was already consumed (e.g. by _finalize_response).


def process_unlock_attempts(daemon, unlock_items: List[InboundItem]) -> None:
    """Passphrases from a dedicated unlock field: never logged, never dispatched.

    - Same replies as a passphrase typed as plain text while locked: a match
      gets UNLOCKED_REPLY, a miss gets the (batch-coalesced) LOCKED_HELP.
    - Already unlocked: UNLOCKED_REPLY without checking the passphrase.
    - The item commits BEFORE the reply: a failed reply must never make the
      redelivered passphrase run again (it would then be read as a message).
    """
    for item in unlock_items:
        if not daemon.running:
            break
        daemon._lock_manager.check_expiry()
        if daemon._lock_manager.is_locked and not daemon._lock_manager.try_silent_unlock(
            (item.text or "").strip()
        ):
            daemon._check_lock_gate([item])
            continue
        daemon._commit_item(item)
        daemon._dispatcher.last_process_time = time.time()
        daemon._sink_for_item(item).send_text(UNLOCKED_REPLY)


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
                daemon._commit_item(item)
            except Exception:
                # Not recorded, so not run: say so, then let the batch retry it.
                try:
                    daemon._sink_for_item(item).send_text(
                        COMMIT_FIRST_FAILED_NOTICE % _command_name(item.text))
                except Exception as notify_error:
                    log(f"Commit-first notice failed: {type(notify_error).__name__}")
                raise
        response = daemon._command_router.handle(item.text)
        if response is not None:
            daemon._sink_for_item(item).send_text(response)
        if not committed_first:
            daemon._commit_item(item)
        daemon._dispatcher.last_process_time = time.time()


def check_lock_gate(daemon, items: List[InboundItem]) -> bool:
    """Check lock expiry; when locked, send LOCKED_HELP once per conversation and commit.

    Returns:
        True if locked (caller bails out), False if unlocked.

    - Coalescing via ``daemon._batch_locked_help_conversations``: a mixed
      (photo+voice+doc+text) batch gets one LOCKED_HELP per conversation.
      Outside a batch the tracker is None and every call sends.
    - Send BEFORE committing: a raised send logs and returns True with
      nothing committed, so the items are redelivered.
    - Acks are the caller's job.
    """
    daemon._lock_manager.check_expiry()
    if not daemon._lock_manager.is_locked:
        return False
    tracker = daemon._batch_locked_help_conversations
    for conversation_key, conversation_items in group_by_conversation(daemon, items).items():
        if not (isinstance(tracker, set) and conversation_key in tracker):
            try:
                daemon._sink_for_item(conversation_items[0]).send_text(LOCKED_HELP)
            except Exception as notify_error:
                log(
                    f"Failed to send LOCKED_HELP for {len(conversation_items)} update(s) — "
                    f"leaving un-advanced for Telegram re-delivery: {notify_error}"
                )
                return True
            if isinstance(tracker, set):
                tracker.add(conversation_key)
        for item in conversation_items:
            daemon._commit_item(item)
    daemon._dispatcher.last_process_time = time.time()
    return True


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
    for item in items:
        daemon._commit_item(item)


def process_text_batch(daemon, text_items: List[InboundItem]) -> None:
    """Coalesce one conversation's texts into one Claude turn.

    - Locked with exactly one text: try it as the passphrase first.
    - Every bail-out (silent unlock, lock gate) clears the RECEIVED acks so a
      receipt never lingers without a DONE.
    """
    sink = daemon._sink_for_item(text_items[0])

    daemon._lock_manager.check_expiry()
    if daemon._lock_manager.is_locked and len(text_items) == 1:
        if daemon._lock_manager.try_silent_unlock((text_items[0].text or "").strip()):
            # Commit before the reply: a redelivered passphrase must not be dispatched.
            for item in text_items:
                daemon._commit_item(item)
            daemon._dispatcher.last_process_time = time.time()
            daemon._ack(text_items, AckState.CLEARED)
            sink.send_text(UNLOCKED_REPLY)
            return

    if daemon._check_lock_gate(text_items):
        log(f"Sending LOCKED_HELP for batch of {len(text_items)} text message(s)")
        daemon._ack(text_items, AckState.CLEARED)
        return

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
    """Format one or more texts into a single Claude input."""
    if len(text_items) == 1:
        timestamp = format_received_at(text_items[0])
        text = text_items[0].text or ""
        return f"[{timestamp}]\n{text}" if timestamp else text

    formatted_parts: List[str] = []
    for message_index, item in enumerate(text_items, 1):
        timestamp = format_received_at(item)
        header = f"[message {message_index}]" + (f" [{timestamp}]" if timestamp else "")
        formatted_parts.append(f"{header}\n{item.text or ''}")
    log(f"Coalesced {len(text_items)} messages into one turn")
    return "\n---\n".join(formatted_parts)
