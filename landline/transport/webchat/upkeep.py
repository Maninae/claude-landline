"""Web chat upkeep helpers: lock-state publishing, restart repair, privacy checks.

Stateless functions the transport calls from ``start`` and its poll thread.
Each never raises; failures log the exception class only.

Python 3.9, stdlib only.
"""

import os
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


PRIVACY_OK = "ok"
PRIVACY_REFUSED = "refused"   # wrong mode / owner / symlink: a real refusal
PRIVACY_ERROR = "error"       # anything else (EIO, a vanished dir, ...): retry


def precreate_private_dir(chat_dir: Path) -> None:
    """Create the chat dir with a private mode in ONE step (``mkdir(0o700)``).

    The helper's own create-then-chmod leaves a moment where another process
    sees 0755 and refuses; creating it private first avoids that race. The
    parents are created normally. Errors are left for the privacy check.
    """
    try:
        if chat_dir.exists() or chat_dir.is_symlink():
            return
        chat_dir.parent.mkdir(parents=True, exist_ok=True)
        os.mkdir(str(chat_dir), 0o700)
    except FileExistsError:
        pass
    except OSError:
        pass


def is_privacy_refusal(error: BaseException) -> bool:
    """True for the helpers' own refusals (raised without an errno), not OS errors."""
    return isinstance(error, PermissionError) and error.errno is None


def check_privacy(chat_dir: Path, log_errors: bool = True) -> str:
    """Verify the chat dir and spool dirs: ``PRIVACY_OK``, ``PRIVACY_REFUSED`` or ``PRIVACY_ERROR``."""
    try:
        event_log.ensure_chat_dir(chat_dir)
        spool.ensure_spool_dirs(chat_dir)
        return PRIVACY_OK
    except Exception as privacy_error:
        if is_privacy_refusal(privacy_error):
            return PRIVACY_REFUSED
        if log_errors:
            log("webchat: privacy check could not complete (%s); retrying"
                % type(privacy_error).__name__)
        return PRIVACY_ERROR
