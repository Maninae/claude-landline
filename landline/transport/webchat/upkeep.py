"""Web chat upkeep helpers: lock-state publishing, restart repair, privacy re-check.

Stateless functions the transport calls from ``start`` and its poll thread.
Each never raises; failures log the exception class only.

Python 3.9, stdlib only.
"""

from pathlib import Path
from typing import Callable

from landline.runtime.logging import log
from landline.transport.webchat import event_log, spool
from landline.transport.webchat.sink import WebChatSink


def publish_lock_state(sink: WebChatSink, observe: Callable[[], str]) -> None:
    """Read the core's lock state and publish it when it changed."""
    try:
        lock_state = observe()
        if sink.publish_lock_state(lock_state):
            log("webchat: published lock state %s" % lock_state)
    except Exception as lock_error:
        log("webchat: lock state publish failed: %s" % type(lock_error).__name__)


def close_turns_left_open(sink: WebChatSink, reason: str) -> None:
    """End every turn the log still shows open (a stop mid-turn)."""
    try:
        closed = sink.close_open_turns(reason)
        if closed:
            log("webchat: closed %d turn(s) left open by the last run" % closed)
    except Exception as close_error:
        log("webchat: closing open turns failed: %s" % type(close_error).__name__)


def chat_dir_still_private(chat_dir: Path) -> bool:
    """Re-verify the chat dir and spool dirs; False (logged) when they are not private."""
    try:
        event_log.ensure_chat_dir(chat_dir)
        spool.ensure_spool_dirs(chat_dir)
        return True
    except Exception as privacy_error:
        log("webchat: chat dir no longer private (%s); web chat is now inert"
            % type(privacy_error).__name__)
        return False
