"""The unlock gate for one batch: passphrase tries, unlock replies, LOCKED_HELP.

Helpers take the daemon coordinator as their first arg (state stays on it).

- A passphrase guess is counted at most once per item: a retry of the same
  item id (item isolation, redelivery) never tries it again
  (``daemon._counted_passphrase_guesses``), so one mistyped message can
  never cost two lockout strikes.
- An item that unlocked the session is marked finished before its commit:
  a retry only commits it, never reads it as a passphrase again and never
  dispatches it as a message, and the unlock reply is sent even when that
  commit fails.
- LOCKED_HELP goes out BEFORE its items commit. A failed send raises into
  item isolation (retry, then dead-letter); it never leaves an item neither
  committed nor released.
"""

import time
from collections import OrderedDict
from typing import List, Sequence

from landline.config import LOCKED_HELP, UNLOCKED_REPLY
from landline.runtime.logging import log
from landline.transport.base import AckState, InboundItem, Sink

# Forget counted guesses past this many (only items never committed stay in it).
MAX_TRACKED_PASSPHRASE_GUESSES = 1000


def group_by_conversation(daemon, items: List[InboundItem]) -> "OrderedDict[str, List[InboundItem]]":
    """Items keyed by their sink's ``conversation_key``, in first-seen order."""
    groups: "OrderedDict[str, List[InboundItem]]" = OrderedDict()
    for item in items:
        key = daemon._sink_for_item(item).conversation_key
        groups.setdefault(key, []).append(item)
    return groups


def try_passphrase_once(daemon, item: InboundItem) -> bool:
    """``try_silent_unlock`` with ``item``'s text, at most once per item id."""
    key = (item.transport_name, item.item_id)
    guesses = daemon._counted_passphrase_guesses
    if key in guesses:
        return False
    if daemon._lock_manager.try_silent_unlock((item.text or "").strip()):
        return True
    if len(guesses) >= MAX_TRACKED_PASSPHRASE_GUESSES:
        guesses.clear()
    guesses.add(key)
    return False


def commit_unlocking_items(daemon, items: Sequence[InboundItem], sink: Sink,
                           clear_acks: bool) -> None:
    """Commit the items that unlocked the session, then send UNLOCKED_REPLY.

    - Commit first: a redelivered passphrase must never run again. A failed
      commit still gets the reply, then re-raises (its retry only commits).
    """
    daemon._mark_finished(items)
    commit_error = None
    for item in items:
        try:
            daemon._commit_item(item)
        except Exception as error:
            commit_error = commit_error or error
    daemon._dispatcher.last_process_time = time.time()
    if clear_acks:
        daemon._ack(items, AckState.CLEARED)
    sink.send_text(UNLOCKED_REPLY)
    if commit_error is not None:
        raise commit_error


def process_unlock_attempts(daemon, unlock_items: List[InboundItem]) -> None:
    """Passphrases from a dedicated unlock field: never logged, never dispatched.

    - Same replies as a passphrase typed as plain text while locked: a match
      gets UNLOCKED_REPLY, a miss gets the (batch-coalesced) LOCKED_HELP.
    - Already unlocked: UNLOCKED_REPLY without checking the passphrase.
    """
    for item in unlock_items:
        if not daemon.running:
            break
        daemon._lock_manager.check_expiry()
        if daemon._lock_manager.is_locked and not try_passphrase_once(daemon, item):
            daemon._check_lock_gate([item])
            continue
        commit_unlocking_items(daemon, [item], daemon._sink_for_item(item), clear_acks=False)


def check_lock_gate(daemon, items: List[InboundItem]) -> bool:
    """Check lock expiry; when locked, send LOCKED_HELP once per conversation and commit.

    Returns:
        True if locked (caller bails out), False if unlocked.
    Raises:
        Whatever the LOCKED_HELP send or a commit raised (item isolation
        retries; the items are marked finished only once the help went out).

    - Coalescing via ``daemon._batch_locked_help_conversations``: a mixed
      (photo+voice+doc+text) batch gets one LOCKED_HELP per conversation.
      Outside a batch the tracker is None and every call sends.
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
                log("Failed to send LOCKED_HELP for %d item(s); retrying them: %s"
                    % (len(conversation_items), type(notify_error).__name__))
                raise
            if isinstance(tracker, set):
                tracker.add(conversation_key)
        daemon._mark_finished(conversation_items)
        for item in conversation_items:
            daemon._commit_item(item)
    daemon._dispatcher.last_process_time = time.time()
    return True
