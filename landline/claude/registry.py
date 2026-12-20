"""Per-conversation long-lived StreamSender registry.

See ARCHITECTURE.md "StreamSender unifies text + status on one ordered queue"
for the full narrative. Key invariants:

- One `StreamSender` (+ worker thread) per conversation, lives for the daemon's life —
  never created/torn down per turn.
- End-of-turn calls `flush()` (a cheap boundary), NEVER `close()` — dispatch
  never blocks on a drain, and ordering across turns is preserved.
- `close()` runs only at shutdown, so an in-flight send can't leak onto a
  fresh sender (there is no fresh sender mid-life).
"""

import threading
from typing import Any, Dict, Optional

from landline.claude.sender import StreamSender, _SHUTDOWN_DRAIN_TIMEOUT


# Keyed by ``sink.conversation_key`` ("telegram:<chat_id>").
_senders: Dict[str, StreamSender] = {}
_senders_lock = threading.Lock()


def _log(*args, **kwargs) -> None:
    """Resolve `log` through the `landline.claude` facade so tests patching
    `landline.claude.log` still intercept. Late binding avoids a load-order
    coupling to the facade re-export."""
    from landline import claude as _claude_mod
    return _claude_mod.log(*args, **kwargs)


def _get_or_create_sender(sink: Any) -> StreamSender:
    """Return the live long-lived sender for ``sink``'s conversation, creating on miss.

    - Creates on: no entry, previous sender closed (post-shutdown), or worker
      thread died. A dead worker would silently swallow every future bubble.
    - Logs drop count when replacing a dead sender so the defect isn't masked.
    """
    key = sink.conversation_key
    with _senders_lock:
        sender = _senders.get(key)
        if sender is None or sender.is_closed or not sender.worker_alive:
            if sender is not None and not sender.is_closed:
                # Worker died — log before replace so the defect isn't masked.
                dropped = sender.q.qsize()
                if dropped > 0:
                    _log(
                        "StreamSender worker for chat %s died — recreating "
                        "(dropping %d queued entries from the dead worker)"
                        % (sink.conversation_id, dropped)
                    )
                else:
                    _log("StreamSender worker for chat %s died — recreating"
                         % sink.conversation_id)
            sender = StreamSender(sink)
            _senders[key] = sender
        return sender


def _close_all_senders(timeout: float = _SHUTDOWN_DRAIN_TIMEOUT) -> None:
    """Drain and stop every registered sender. Called once at daemon shutdown.
    Clears the registry so a late (post-SIGTERM) dispatch creates a fresh
    sender rather than reusing a closed one."""
    with _senders_lock:
        senders = list(_senders.values())
        _senders.clear()
    for sender in senders:
        try:
            sender.close(timeout=timeout)
        except Exception as e:
            _log(f"_close_all_senders: error closing sender: {e}")


def _check_one_body(notice: Optional[str], text: Optional[str], caller: str) -> None:
    """Raise unless exactly one of ``notice`` / ``text`` is given."""
    if (notice is None) == (text is None):
        raise ValueError("%s requires exactly one of notice/text" % caller)


def try_enqueue_chat_notice(
    sink: Any,
    *,
    notice: Optional[str] = None,
    text: Optional[str] = None,
) -> bool:
    """Enqueue a daemon-generated message onto the conversation's ordered queue.

    Args:
        sink: destination conversation.
        notice: daemon notice text, rendered by the sink (exclusive with ``text``).
        text: markdown body (exclusive with ``notice``).
    Returns:
        True if enqueued; False if there is no live sender yet (before the
        first turn), so the caller must send directly.

    - Lands AFTER any bubbles still draining from the turn (preserves ordering).
    - A notice sits in the status bucket, so it batches and collapses like
      a status line.
    """
    _check_one_body(notice, text, "try_enqueue_chat_notice")
    with _senders_lock:
        sender = _senders.get(sink.conversation_key)
    if sender is None or sender.is_closed or not sender.worker_alive:
        return False
    if notice is not None:
        sender.notice(notice)
    else:
        sender.text(text)
    return True


def try_enqueue_or_send(
    sink: Any,
    *,
    notice: Optional[str] = None,
    text: Optional[str] = None,
) -> None:
    """Route through the conversation's queue if a live sender exists, else
    send directly via ``sink.send_notice`` / ``sink.send_text``."""
    if try_enqueue_chat_notice(sink, notice=notice, text=text):
        return
    if notice is not None:
        sink.send_notice(notice)
    else:
        sink.send_text(text)
