"""Restart-continuation handling for the ``LandlineDaemon``.

- The continuation replies in the conversation of the turn that requested the
  restart (``state["last_turn_route"]``, saved before every dispatch by
  ``batch.record_turn_route``): that transport's owner conversation when the
  transport runs. Only an unknown route, or one whose transport is not
  running, falls back to the primary transport's owner conversation, so a
  restart asked for in the web chat never continues on Telegram while the
  web chat runs. A continuation kept across a locked start pins that route
  (``state["restart_continuation_route"]``, bound to the trigger file's
  mtime_ns, size and payload) so later turns cannot move it; the pin is dropped
  whenever its continuation is consumed, poisoned, emptied or removed, and
  ignored for any other trigger file, the same text written again included.
- State writes go through ``daemon._persist_state`` (the daemon owns saving).
"""

import hashlib

from landline.config import RESTART_CONTINUATION_MAX_ATTEMPTS, WORKSPACE
from landline.orchestrator.batch import LAST_TURN_ROUTE_KEY
from landline.runtime.logging import log


# Consecutive-failure counter, persisted in state so a poisoned trigger's
# count survives the crash-restart loop it would otherwise ride forever.
_FAILURE_COUNT_KEY = "restart_continuation_failure_count"


# The route a continuation kept across a locked start still answers (later turns move the last route).
PINNED_CONTINUATION_ROUTE_KEY = "restart_continuation_route"
# Identity of the trigger FILE the pin belongs to (sha256 of mtime_ns, size and payload): the
# same text written again is a new continuation and never reuses the pin.
PINNED_CONTINUATION_DIGEST_KEY = "restart_continuation_trigger_sha256"


def trigger_identity(trigger, msg: str) -> str:
    """sha256 over the trigger's mtime_ns, size and payload (payload alone if it cannot be stat'ed)."""
    try:
        info = trigger.stat()
        stamp = "%d:%d:" % (info.st_mtime_ns, info.st_size)
    except OSError:
        stamp = "unknown:"
    return hashlib.sha256((stamp + msg).encode("utf-8", "replace")).hexdigest()


def pin_continuation_route(daemon, trigger_id: str) -> None:
    """Keep the requesting turn's route with a continuation that has to wait (locked start).

    An existing pin for the same trigger file is kept; any other trigger replaces it.
    """
    digest = trigger_id
    if daemon.state.get(PINNED_CONTINUATION_ROUTE_KEY) and daemon.state.get(PINNED_CONTINUATION_DIGEST_KEY) == digest:
        return
    if not daemon.state.get(LAST_TURN_ROUTE_KEY):
        drop_continuation_pin(daemon)
        return
    daemon.state[PINNED_CONTINUATION_ROUTE_KEY] = dict(daemon.state[LAST_TURN_ROUTE_KEY])
    daemon.state[PINNED_CONTINUATION_DIGEST_KEY] = digest
    try:
        daemon._persist_state()
    except Exception as save_error:
        log("Restart continuation: route pin not saved: %s" % type(save_error).__name__)


def drop_continuation_pin(daemon, save: bool = True) -> None:
    """Forget the pin (its continuation was consumed, replaced, poisoned or removed)."""
    had_pin = daemon.state.pop(PINNED_CONTINUATION_ROUTE_KEY, None) is not None
    had_digest = daemon.state.pop(PINNED_CONTINUATION_DIGEST_KEY, None) is not None
    if save and (had_pin or had_digest):
        try:
            daemon._persist_state()
        except Exception as save_error:
            log("Restart continuation: pin removal not saved: %s" % type(save_error).__name__)


def pinned_route_for(daemon, trigger_id: str):
    """The pinned route when it belongs to THIS trigger file, else None (a stale pin is dropped)."""
    if not daemon.state.get(PINNED_CONTINUATION_ROUTE_KEY):
        return None
    if daemon.state.get(PINNED_CONTINUATION_DIGEST_KEY) != trigger_id:
        drop_continuation_pin(daemon)
        return None
    return daemon.state[PINNED_CONTINUATION_ROUTE_KEY]


def continuation_sink(daemon, trigger_id: str = ""):
    """The sink the continuation replies on (rules in the module docstring).

    - The recorded transport must be running; its recorded conversation is
      used only when it is that transport's owner conversation (every
      conversation a transport serves is its owner's), else its owner one.
    """
    route = pinned_route_for(daemon, trigger_id) or daemon.state.get(LAST_TURN_ROUTE_KEY)
    transport = None
    if isinstance(route, dict) and isinstance(route.get("transport"), str):
        transport = daemon._transports.get(route["transport"])
    if transport is None:
        return daemon._owner_sink()
    owner_conversation_id = transport.owner_conversation_id()
    if route.get("conversation_id") != owner_conversation_id:
        log("Restart continuation: recorded conversation is not the owner's; using the owner conversation")
    return transport.sink_for(owner_conversation_id)


def handle_restart_continuation(daemon) -> None:
    """Inject the restart-continuation trigger file (if present) as a synthetic
    message so Claude resumes mid-task.

    - Routed through ``_inject_and_dispatch`` so any cron reports queued in
      ``cache/inject-queue/`` during the restart window get prepended.
    - Two-phase commit: unlink ONLY after ``_inject_and_dispatch`` returns
      without raising. A dispatch-time exception leaves the file in place so
      the next restart retries (no transport item exists to replay it).
    - Locked-session path LEAVES the file so the payload survives until the
      next unlock/restart.
    - Poisoned-trigger doom loop: a persistent failure counter
      in ``state`` breaks out of the loop after
      ``RESTART_CONTINUATION_MAX_ATTEMPTS`` consecutive failures — the
      trigger is unlinked with a LOUD log, the counter reset, and the
      exception still raised so the caller's normal error path runs. Past
      that point the next restart finds no trigger and startup proceeds
      normally.
    """
    trigger = WORKSPACE / "cache" / "restart-continuation.txt"
    if not trigger.exists():
        drop_continuation_pin(daemon)   # removed while it waited: nothing left to pin for
        return
    try:
        msg = trigger.read_text().strip()
    except Exception as e:
        log("Failed to read restart continuation: %s" % e)
        return
    if not msg:
        drop_continuation_pin(daemon)
        # Empty payload — safe to remove so we don't retry forever.
        try:
            trigger.unlink()
        except Exception:
            pass
        # Empty payload is not a dispatch failure — clear the counter.
        if daemon.state.get(_FAILURE_COUNT_KEY, 0):
            daemon.state[_FAILURE_COUNT_KEY] = 0
            try:
                daemon._persist_state()
            except Exception:
                pass
        return
    if daemon._lock_manager.is_locked:
        log(
            "Restart continuation skipped — session locked; "
            "will retry on next unlock/restart"
        )
        pin_continuation_route(daemon, trigger_identity(trigger, msg))
        return
    log("Restart continuation: injecting message to Claude")
    try:
        daemon._inject_and_dispatch(msg, [], sink=continuation_sink(daemon, trigger_identity(trigger, msg)))
    except Exception as e:
        # Count and persist BEFORE deciding whether to unlink, so a crash
        # before the next successful dispatch keeps the count.
        current = int(daemon.state.get(_FAILURE_COUNT_KEY, 0) or 0)
        new_count = current + 1
        daemon.state[_FAILURE_COUNT_KEY] = new_count
        try:
            daemon._persist_state()
        except Exception as save_error:
            log(
                "Restart continuation: failed to persist failure counter "
                "(count=%d): %s" % (new_count, save_error)
            )
        if new_count >= RESTART_CONTINUATION_MAX_ATTEMPTS:
            # Poisoned trigger — break the doom loop. Unlink the trigger
            # (this is the ONLY sanctioned exception to the two-phase-commit
            # invariant; see CLAUDE.md "Restart-continuation is two-phase"),
            # reset the counter, and log LOUDLY so the operator can see
            # what happened.
            try:
                trigger.unlink()
                unlink_note = "unlinked"
            except Exception as unlink_error:
                unlink_note = "unlink failed: %r" % (unlink_error,)
            log(
                "LOUD: Restart continuation FAILED %d/%d attempts — "
                "poisoned trigger; %s to break restart doom-loop. "
                "Last error: %s" % (
                    new_count,
                    RESTART_CONTINUATION_MAX_ATTEMPTS,
                    unlink_note,
                    e,
                )
            )
            daemon.state[_FAILURE_COUNT_KEY] = 0
            drop_continuation_pin(daemon, save=False)   # poisoned: its pin goes with it (saved just below)
            try:
                daemon._persist_state()
            except Exception:
                pass
        else:
            # Two-phase commit: dispatch failed — leave the file in place;
            # the run() loop's existing handlers still see the exception.
            log(
                "Restart continuation dispatch failed (attempt %d/%d, "
                "trigger %s preserved for retry): %s" % (
                    new_count,
                    RESTART_CONTINUATION_MAX_ATTEMPTS,
                    trigger,
                    e,
                )
            )
        raise
    drop_continuation_pin(daemon)
    # Dispatch succeeded — reset the failure counter and unlink. Failure to
    # unlink is benign (next restart overwrites-then-unlinks; payload already
    # delivered).
    if daemon.state.get(_FAILURE_COUNT_KEY, 0):
        daemon.state[_FAILURE_COUNT_KEY] = 0
        try:
            daemon._persist_state()
        except Exception:
            pass
    try:
        trigger.unlink()
    except Exception as e:
        log(
            "Failed to unlink restart continuation trigger after "
            "dispatch: %s" % e
        )
