"""Claude call lifecycle — rate limiting, backoff, invocation, and finalization.

- Rate-limit + drain backoff queue → gate on failure backoff → invoke with
  stale/pruned-resume retry → finalize (outcome / paused notice / session-id
  reconcile / usage stats / completion ack / context threshold warn).
- Every user-visible output goes through the turn's ``Sink``; notices that
  must land behind the turn's bubbles go through ``try_enqueue_or_send``.
- Session-id ordering: pc updated BEFORE state, state mirrored BEFORE save;
  see docs/ARCHITECTURE.md "Session id — single source of truth".
"""

import collections
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from landline import config
from landline.config import (
    AGENT_NAME,
    CONTEXT_WARN_THRESHOLDS,
    RATE_LIMIT_SECONDS,
    STILL_WORKING_NOTICE_SCHEDULE_SECONDS,
)
from landline.claude.failure_notices import (
    SILENCE_KILL_ALERT_SUBJECT,
    failed_turn_notice_text,
    partial_freeze_notice_text,
    silence_kill_alert_body,
)
from landline.runtime.inject import commit_inject_queue
from landline.runtime.logging import log
from landline.runtime.state import (
    get_context_percent,
    log_conversation,
    read_recent_conversation_history,
    save_state,
)
from landline.claude.types import ClaudeStreamResult
from landline.transport.base import AckState

# Imported here (not only in predicates) so ``patch("landline.claude.dispatch.<name>")``
# intercepts the dispatcher's calls.
from landline.claude.predicates import (  # noqa: F401
    is_result_successful,
    looks_like_stale_session,
    _stderr_looks_like_auth_failure,
    looks_like_pruned_resume,
)


class ClaudeDispatcher:
    """Manages the Claude call lifecycle: rate limiting, backoff, invocation
    with stale/pruned-resume retry, and response finalization.

    The orchestrator owns a single instance and calls ``send_to_claude`` per
    coalesced message batch.
    """

    def __init__(
        self,
        state: Dict[str, Any],
        failure_tracker: Any,
        shutdown_hook: Any,
        run_claude_fn: Callable[..., ClaudeStreamResult],
        pause_flag: Any = None,
        clear_pause_fn: Optional[Callable[[], None]] = None,
    ) -> None:
        self._state = state
        self._failure_tracker = failure_tracker
        self._shutdown_hook = shutdown_hook
        self._run_claude = run_claude_fn
        # Sole interrupt mechanism. Orchestrator always wires one; direct-
        # constructing tests must pass one too.
        self._pause_flag = pause_flag
        # Orchestrator's _pause_requested.clear. None default for tests that
        # don't exercise the interrupted-clear path.
        self._clear_pause_fn: Optional[Callable[[], None]] = clear_pause_fn
        self._backoff_queue: collections.deque = collections.deque(maxlen=20)
        self.last_process_time: float = 0.0
        self.running: bool = True
        # Flips True after first send_to_claude seeds pc from the state dict.
        # Idempotent — never clobbers a sid pc already learned from a stream event.
        self._pc_seeded: bool = False
        # One-shot latch for the "Claude auth expired" iMessage; cleared on
        # the next successful stream. Single-writer (_record_outcome) — no lock.
        self._auth_alert_sent: bool = False
        self._last_auth_alert_at: float = 0.0
        # Rate floor for the out-of-band "claude-silence-kill" iMessage; the
        # in-band freeze notice to the user is per-turn and not latched.
        self._last_silence_kill_alert_at: float = 0.0
        # Consecutive watchdog kills on ONE session (keyed by pc's session id
        # at kill time); reset by any non-kill outcome or a session change.
        # From the 2nd kill the freeze notice adds the /new hint.
        self._consecutive_silence_kills: int = 0
        self._silence_kill_session_id: Optional[str] = None
        # Per-call scratch for the ack refs that got RECEIVED at classify time;
        # _finalize_response acks them DONE on a successful turn.
        self._pending_ack_refs: List[str] = []
        self._pending_ack_sink: Any = None

    def send_to_claude(
        self,
        text: str,
        sink: Any,
        consumed_paths: Optional[List[Path]] = None,
        ack_refs: Optional[List[str]] = None,
    ) -> bool:
        """Top-level dispatch — rate limit, backoff gate, invoke, finalize.

        Args:
            consumed_paths: inject-queue files that produced the prepended
                context. Committed (unlinked) only AFTER a real Claude call —
                never on the gated/queued path, so a daemon death mid-backoff
                doesn't drop reports on the floor.
            ack_refs: inbound refs acked RECEIVED at classify time. Stashed
                for ``_finalize_response`` to ack DONE on a successful turn.
                Reset at entry; on the backoff-queue path they ride the queue
                tuple so a later drain still acks them.

        Returns:
            True if the call reached ``_invoke_claude_call`` (watchdog +
            _finalize_response had a chance to consume the pause flag).
            False if backoff-gated (text stashed on queue, no Claude call).
            Caller uses this to decide whether a deferred /pause is stranded
            — see ``orchestrator._inject_and_dispatch``.
        """
        self._pending_ack_refs = list(ack_refs or [])
        self._pending_ack_sink = sink
        self._seed_pc_session_from_state_once()
        accumulated_paths: List[Path] = list(consumed_paths or [])
        text, drained_paths, drained_ack_refs = (
            self._apply_rate_limit_and_drain_backoff(text, sink)
        )
        accumulated_paths.extend(drained_paths)
        # Drained-queue entries were acked RECEIVED when originally queued;
        # their DONE fires on THIS finalize. Prepend: [queued 1..N, current].
        if drained_ack_refs:
            self._pending_ack_refs = (
                list(drained_ack_refs) + self._pending_ack_refs
            )
        if self._gate_if_in_backoff(
            text, sink, accumulated_paths,
            list(self._pending_ack_refs),
        ):
            return False
        result = self._invoke_with_stale_retry(text, sink)
        self._finalize_response(result, sink)
        # Commit AFTER finalize: the stdin write happened even on error/
        # interrupt, so we don't want to re-inject next turn. Don't re-raise
        # commit failures — a transient failure would re-prepend reports
        # on every subsequent turn.
        if accumulated_paths:
            try:
                commit_inject_queue(accumulated_paths)
            except Exception as commit_error:
                log(
                    f"Failed to commit inject queue (paths will remain, "
                    f"may re-inject next turn): {commit_error}"
                )
        return True

    def _apply_rate_limit_and_drain_backoff(
        self, text: str, sink: Any,
    ) -> Tuple[str, List[Path], List[str]]:
        """Enforce min spacing between calls; drain queued messages from a prior
        backoff period into the current text.

        Only entries for ``sink``'s conversation (matched by
        ``conversation_key``) are drained; other conversations stay queued.

        Returns:
            (merged_text, inherited_inject_paths, inherited_ack_refs).
            Caller extends ``_pending_ack_refs`` so every drained message is
            acked DONE at the successful finalize.
        """
        elapsed_since_last_process = time.time() - self.last_process_time
        if elapsed_since_last_process < RATE_LIMIT_SECONDS:
            time.sleep(RATE_LIMIT_SECONDS - elapsed_since_last_process)

        drained_paths: List[Path] = []
        drained_ack_refs: List[str] = []
        if self._backoff_queue and not self._failure_tracker.is_in_backoff():
            kept: collections.deque = collections.deque(
                maxlen=self._backoff_queue.maxlen,
            )
            queued_texts: List[str] = []
            for entry in self._backoff_queue:
                queued_text, queued_sink, queued_paths, queued_ack_refs = entry
                if queued_sink.conversation_key != sink.conversation_key:
                    kept.append(entry)
                    continue
                queued_texts.append(queued_text)
                drained_paths.extend(queued_paths)
                drained_ack_refs.extend(queued_ack_refs)
            self._backoff_queue = kept
            if kept:
                log(
                    f"Backoff drain skipped {len(kept)} cross-chat entry(ies) "
                    "— leaving queued"
                )
            if queued_texts:
                queued_texts.append(text)
                if len(queued_texts) > 1:
                    log(
                        f"Draining {len(queued_texts) - 1} queued message(s) "
                        "from backoff period"
                    )
                    text = "\n---\n".join(
                        f"[queued message {i+1}]\n{t}"
                        for i, t in enumerate(queued_texts)
                    )
        return text, drained_paths, drained_ack_refs

    def _gate_if_in_backoff(
        self,
        text: str,
        sink: Any,
        consumed_paths: List[Path],
        ack_refs: Optional[List[str]] = None,
    ) -> bool:
        """Queue + notify if Claude is in failure backoff; return True if gated.

        - Queue entry: ``(text, sink, consumed_paths, ack_refs)``.
        - ``consumed_paths`` ride the queue tuple → committed only when the
          message is finally dispatched.
        - ``ack_refs`` also ride the queue so a later drain acks DONE every
          message that got RECEIVED during the outage.
        """
        if not self._failure_tracker.is_in_backoff():
            return False

        remaining_backoff_seconds = int(
            self._failure_tracker.seconds_until_next_attempt()
        )
        log(
            f"Claude backoff active "
            f"({self._failure_tracker.consecutive_failure_count} "
            f"consecutive failures, ~{remaining_backoff_seconds}s "
            f"remaining) — queueing message for retry"
        )
        try:
            sink.send_text(
                f"(Got your message. Claude is temporarily unavailable "
                f"— will auto-retry in ~{remaining_backoff_seconds}s.)",
            )
        except Exception as backoff_notify_error:
            log(f"Failed to send backoff notice: {backoff_notify_error}")

        self._backoff_queue.append((
            text, sink,
            list(consumed_paths),
            list(ack_refs or []),
        ))
        self.last_process_time = time.time()
        return True

    def _invoke_with_stale_retry(
        self, text: str, sink: Any,
    ) -> ClaudeStreamResult:
        """Invoke Claude with history injection; retry on stale/pruned-resume.

        Falls back to a fresh session with history context if --resume
        produces no output or the pruned-resume shape.
        """
        sink.send_typing()

        from landline.claude import _get_persistent_claude
        pc = _get_persistent_claude()
        current_session_id = pc.get_session_id()
        is_new_session = current_session_id is None
        notifier = self._start_still_working_notifier(sink)

        # try/finally: notifier is ALWAYS cancelled — else a raised
        # exception leaks its thread → spurious "(Still working...)" message
        # after the real response.
        try:
            effective_text = self._inject_history(text, is_new_session)
            result = self._invoke_claude_call(
                effective_text, sink, current_session_id,
                is_new=is_new_session,
                suppress_empty=(not is_new_session),
            )

            if not is_new_session and self.running:
                stale = looks_like_stale_session(result)
                pruned = looks_like_pruned_resume(result)
                if stale or pruned:
                    # Metadata only (no message text) — the one place the
                    # evidence for a session wipe gets recorded.
                    log(
                        "--resume fallback trigger: stale=%s pruned=%s %s"
                        % (stale, pruned, result.summary_for_log())
                    )
                    result = self._retry_with_fresh_session(text, sink)

            return result
        finally:
            notifier.cancel()

    def _retry_with_fresh_session(
        self, text: str, sink: Any,
    ) -> ClaudeStreamResult:
        """Reset session state and retry with a fresh session.

        Ordering: pc (source of truth) FIRST, then mirror into the state dict.
        """
        from landline.claude import _get_persistent_claude
        pc = _get_persistent_claude()
        stale_display = (pc.get_session_id() or "")[:12]
        log(f"--resume failed for session {stale_display}... — falling back to fresh")
        sink.send_text("(Previous session expired, starting fresh.)")
        pc.set_session_id(None)
        self._state["session_id"] = None
        self._state["turn_count"] = 0
        self._state.pop("_context_warned_at", None)
        save_state(self._state)

        effective_text = self._inject_history(text, is_new=True)
        return self._invoke_claude_call(
            effective_text, sink, None, is_new=True, suppress_empty=False,
        )

    def _inject_history(self, text: str, is_new: bool) -> str:
        """Prepend conversation history to text for new/fresh sessions."""
        if not is_new:
            return text
        history = read_recent_conversation_history()
        if history:
            log("Injected conversation history into new session")
            return history + "\n\n---\n\n" + text
        return text

    def _finalize_response(
        self, result: ClaudeStreamResult, sink: Any,
    ) -> None:
        """Record outcome, persist session, log conversation, notify context.

        - Call order below IS the finalize contract — do NOT reorder.
        - Session-id ordering (pc → state → save) lives in ``_reconcile_session_id``.
        """
        self._record_outcome(result, sink)
        self._route_paused_notice(result, sink)
        self._reconcile_session_id(result)
        self._record_usage_stats_from(result)
        self._fire_completion_reactions(result)
        self._warn_context_threshold(sink)
        self.last_process_time = time.time()

    def _route_paused_notice(
        self, result: ClaudeStreamResult, sink: Any,
    ) -> None:
        """Enqueue "(Paused.)" behind the interrupted turn's draining bubbles."""
        if result.interrupted:
            # Direct-send fallback if there's no live sender. Lazy facade
            # import (test patch surface + breaks circular).
            from landline.claude import try_enqueue_or_send
            try_enqueue_or_send(sink, notice="(Paused.)")
            if self._clear_pause_fn is not None:
                self._clear_pause_fn()

    def _reconcile_session_id(self, result: ClaudeStreamResult) -> None:
        """Update pc's session id from the result, mirror into state, save.

        Load-bearing ordering: pc → state dict → save_state. An interrupted /
        exit-143 turn must still land a persisted snapshot matching pc (the
        source of truth), else stale-by-default clobbers a valid session.
        """
        from landline.claude import _get_persistent_claude
        pc = _get_persistent_claude()
        current_session_id = pc.get_session_id()
        if (
            result.session_id
            and result.session_id != current_session_id
            and is_result_successful(result)
        ):
            pc.set_session_id(result.session_id)
            log(f"Session: {result.session_id[:12]}...")

        # Mirror pc → dict even when result carries no new sid (interrupted
        # turn on an existing session must still reflect pc, not stale-by-default).
        self._state["session_id"] = pc.get_session_id()

        if not result.interrupted:
            self._state["turn_count"] = int(self._state.get("turn_count", 0)) + 1
        save_state(self._state)

    def _record_usage_stats_from(self, result: ClaudeStreamResult) -> None:
        """Record daily usage/cost from a successful turn; log a reply snippet.

        Only on successful (non-interrupted, non-error) turns — interrupts/
        failures don't carry valid accounting, and counting them would double-
        count on the fresh-session retry. Defensively wrapped so a future
        raising refactor of usage_stats can't corrupt finalize.
        """
        if not result.interrupted and is_result_successful(result):
            try:
                from landline.runtime import usage_stats
                usage_stats.record_turn(
                    result_usage=result.result_usage,
                    result_model_usage=result.result_model_usage,
                    total_cost_usd=result.result_total_cost_usd,
                    duration_ms=result.result_duration_ms,
                    dispatched=True,
                )
            except Exception as stats_error:
                log(f"usage_stats.record_turn failed: {stats_error}")

        if result.streamed_text.strip():
            snippet = result.streamed_text[:200]
            if len(result.streamed_text) > 200:
                snippet += "..."
            log_conversation(AGENT_NAME, snippet)

    def _fire_completion_reactions(self, result: ClaudeStreamResult) -> None:
        """Ack DONE (Telegram 👌) the refs acked RECEIVED at classify time.

        Successful turns only. Interrupted → leave RECEIVED as a persistent
        "you paused this" visual. Failed → leave it so the user knows nothing
        landed. Outer try/except so a raising sink can never corrupt finalize.
        """
        if (
            not result.interrupted
            and is_result_successful(result)
            and self._pending_ack_refs
            and self._pending_ack_sink is not None
        ):
            try:
                self._pending_ack_sink.ack(
                    list(self._pending_ack_refs), AckState.DONE,
                )
            except Exception as reaction_error:
                log(
                    "completion reaction dispatch failed (finalize "
                    "continues): %s" % reaction_error
                )

    def _warn_context_threshold(self, sink: Any) -> None:
        """Send the one-shot context-usage heads-up on threshold crossing."""
        last_warned = self._state.get("_context_warned_at", 0)
        next_thresholds = [t for t in CONTEXT_WARN_THRESHOLDS if t > last_warned]
        if next_thresholds:
            pct = get_context_percent(self._state.get("session_id"))
            if pct is not None:
                crossed = [t for t in next_thresholds if pct >= t]
                if crossed:
                    self._state["_context_warned_at"] = crossed[-1]
                    save_state(self._state)
                    # Ordered behind the turn's bubbles; direct fallback when
                    # no live sender exists.
                    from landline.claude import try_enqueue_or_send
                    warning = (
                        f"*Heads up: context is at {pct:.0f}% of 1M window. "
                        "Send /new if you want a fresh start.*"
                    )
                    try_enqueue_or_send(sink, text=warning)

    def _seed_pc_session_from_state_once(self) -> None:
        """Lazy one-time seed of PersistentClaude from the state dict.

        Runs at the top of send_to_claude. After this, pc is the source of
        truth; state-dict reads are forbidden for session-id decisions.
        Lazy import + swallow — avoids circular import with landline.claude
        and never lets a singleton hiccup crash the dispatch.
        """
        if self._pc_seeded:
            return
        self._pc_seeded = True
        try:
            from landline.claude import _get_persistent_claude
            pc = _get_persistent_claude()
            if pc.get_session_id() is not None:
                # pc already knows — don't clobber.
                return
            seed = self._state.get("session_id")
            if seed:
                pc.set_session_id(seed)
        except Exception as seed_error:
            log(f"persistent claude session seed failed: {seed_error}")

    def _invoke_claude_call(
        self,
        text: str,
        sink: Any,
        session_id: Optional[str],
        is_new: bool,
        suppress_empty: bool,
    ) -> ClaudeStreamResult:
        """Wrap run_claude_fn with exception handling.

        Bumps the PauseFlag generation and gives the watchdog a closure that
        only honors a pause at this generation. Orchestrator always wires a
        PauseFlag; constructing without one is a programmer error.
        """
        assert self._pause_flag is not None, (
            "ClaudeDispatcher requires a pause_flag — pass one at construction"
        )
        my_generation = self._pause_flag.new_call()
        pf = self._pause_flag
        # Re-anchor a pre-existing pause request to the new generation.
        # Otherwise two bugs collapse: (1) interrupt_check() checks
        # is_requested(my_generation), returns False for a request stranded
        # at the previous generation → watchdog never fires, /pause silently
        # dropped. (2) The level-triggered _event is still set →
        # _wait_for_done_or_pause returns True every 0.5s tick → 100% CPU
        # busy-loop for the whole call. request_pause() re-records
        # _requested_gen at the current generation; safe on a cleared flag.
        if pf.is_set():
            pf.request_pause()

        def interrupt_check() -> bool:
            return pf.is_requested(my_generation)

        try:
            return self._run_claude(
                sink=sink,
                message=text,
                session_id=session_id,
                is_new=is_new,
                suppress_empty_response_notice=suppress_empty,
                shutdown_hook=self._shutdown_hook,
                interrupt_check=interrupt_check,
                pause_flag=pf,
            )
        except Exception as invocation_error:
            log(f"run_claude_streaming raised: {invocation_error}")
            failure_result = ClaudeStreamResult()
            failure_result.error = f"invocation exception: {invocation_error}"
            return failure_result

    def _record_outcome(self, result: ClaudeStreamResult, sink: Any) -> None:
        """Update the failure tracker and tell the user about a failed turn.

        Failure-notice policy (one in-band line per failed turn, at most):
        - Threshold turn (``should_send_alert_now``): the existing "Claude is
          unavailable" alert is the line; no per-turn notice on top of it.
        - Silence-watchdog kill: the freeze notice, every time. Checked
          BEFORE the shutdown-exit test: ``pc.kill()`` escalates from
          SIGTERM, so a frozen Claude usually dies with 143 / -15, the
          same codes a real shutdown produces.
        - Silence-watchdog kill AFTER partial reply text: success-shaped
          (tracker not tripped, session reconciled), but the user gets the
          "reply above may be incomplete" line and the operator alert fires.
        - Any other failure: the short resend notice, unless streaming
          already enqueued its own empty/no-response line for this turn.
        - Interrupted turns and shutdown exits get nothing (not failures).
        - Every silence kill ALSO fires the out-of-band
          ``claude-silence-kill`` health alert, floored to once per
          ``CLAUDE_SILENCE_KILL_ALERT_MIN_INTERVAL_SECONDS``.

        Runs after ``_invoke_with_stale_retry``'s ``finally`` has cancelled
        the still-working notifier, so no "(Still working...)" can land
        after the failure notice.
        """
        if result.interrupted:
            return
        if result.killed_by_silence_watchdog:
            log("silence-kill result: " + result.summary_for_log())
        repeated_freeze = self._note_silence_kill_streak(result)
        if is_result_successful(result):
            self._failure_tracker.record_success()
            # Successful stream proves auth is back; reset the alert latch
            # so a fresh incident triggers a new alert.
            self._auth_alert_sent = False
            if result.killed_by_silence_watchdog:
                # Ordered behind the partial bubbles so it reads as a tail.
                self._enqueue_turn_notice(
                    sink, partial_freeze_notice_text(repeated_freeze),
                )
                self._maybe_send_silence_kill_alert(result)
            return

        # SIGTERM/SIGINT (daemon restart / launchctl bootout) exit codes:
        # 143/130 (shell 128+sig) or -15/-2 (subprocess "killed-by-signal").
        # Shutdown, not failure — recording would trigger false backoff.
        # A watchdog kill produces the same codes and IS a failure.
        if (
            result.exit_code in (143, 130, -15, -2)
            and not result.killed_by_silence_watchdog
        ):
            log(
                "Claude exited via signal (exit %s) — treating as shutdown, "
                "not a failure" % result.exit_code
            )
            return

        self._failure_tracker.record_failure()
        log(
            f"Claude call failed (streak="
            f"{self._failure_tracker.consecutive_failure_count})"
        )

        if self._failure_tracker.should_send_alert_now():
            self._failure_tracker.mark_alert_sent()
            try:
                sink.send_text(
                    "Claude is unavailable right now — message me again "
                    "later and I'll retry then.",
                )
            except Exception as alert_error:
                log(f"Failed to send Claude-unavailable alert: {alert_error}")
        else:
            self._notify_user_of_failed_turn(result, sink, repeated_freeze)

        if result.killed_by_silence_watchdog:
            self._maybe_send_silence_kill_alert(result)

        # Auth-expiry alert runs AFTER record_failure so the streak reflects
        # this turn. Decoupled from the in-band "Claude unavailable" (10th
        # failure) — this fires out-of-band on the FIRST OAuth-stderr match
        # so the operator learns about a multi-day outage on turn 1, not 10.
        # See docs/ARCHITECTURE.md "June 2026 auth-expiry outage".
        if _stderr_looks_like_auth_failure(result.stderr_tail):
            self._maybe_send_auth_expiry_alert()

    def _note_silence_kill_streak(self, result: ClaudeStreamResult) -> bool:
        """Track consecutive watchdog kills on the current session.

        Returns:
            True iff this result is the 2nd+ consecutive kill on the same
            session (the freeze notice then carries the /new hint).

        - Keyed by pc's session id at kill time: a resume after a kill keeps
          the id (streak continues); ``/new`` changes it (streak resets).
        - Any non-kill, non-interrupted outcome resets the streak.
        """
        if not result.killed_by_silence_watchdog:
            self._consecutive_silence_kills = 0
            self._silence_kill_session_id = None
            return False
        from landline.claude import _get_persistent_claude
        current_session_id = _get_persistent_claude().get_session_id()
        if current_session_id != self._silence_kill_session_id:
            self._consecutive_silence_kills = 0
            self._silence_kill_session_id = current_session_id
        self._consecutive_silence_kills += 1
        return self._consecutive_silence_kills >= 2

    def _notify_user_of_failed_turn(
        self, result: ClaudeStreamResult, sink: Any,
        repeated_freeze: bool = False,
    ) -> None:
        """Enqueue the per-turn failure line chosen by ``failed_turn_notice_text``.

        Ordered behind any bubbles the turn did stream; direct-send fallback
        when no live sender exists. Never raises into finalize.
        """
        notice = failed_turn_notice_text(result, repeated_freeze)
        if notice is None:
            return
        self._enqueue_turn_notice(sink, notice)
        if result.killed_by_silence_watchdog:
            log("Sent silence-kill freeze notice to user")

    def _enqueue_turn_notice(self, sink: Any, notice: str) -> None:
        """Route one markdown notice through the conversation's ordered queue
        (direct-send fallback when no live sender exists). Never raises into
        finalize."""
        try:
            from landline.claude import try_enqueue_or_send
            try_enqueue_or_send(sink, text=notice)
        except Exception as notice_error:
            log(f"Failed to send turn notice: {notice_error}")

    def _maybe_send_silence_kill_alert(self, result: ClaudeStreamResult) -> None:
        """Fire the out-of-band ``claude-silence-kill`` iMessage, at most once
        per ``CLAUDE_SILENCE_KILL_ALERT_MIN_INTERVAL_SECONDS``.

        - Time floor only (no success-reset latch): a kill is a discrete
          event, and the floor alone bounds the rate. The floor timestamp is
          set only when the alert thread actually started.
        - Fire-and-forget via ``send_health_alert`` (daemon thread).
        """
        now = time.time()
        if (
            self._last_silence_kill_alert_at > 0.0
            and now - self._last_silence_kill_alert_at
            < config.CLAUDE_SILENCE_KILL_ALERT_MIN_INTERVAL_SECONDS
        ):
            return
        try:
            from landline.runtime.notifications import send_health_alert
            import socket as _socket
            started = send_health_alert(
                subject=SILENCE_KILL_ALERT_SUBJECT,
                body=silence_kill_alert_body(result, _socket.gethostname()),
            )
            if started:
                self._last_silence_kill_alert_at = time.time()
                log("Silence-kill health alert dispatched")
        except Exception as alert_error:
            log(f"Silence-kill alert failed to dispatch: {alert_error}")

    def _maybe_send_auth_expiry_alert(self) -> None:
        """Fire the one-shot iMessage auth-expiry alert.

        - Latched via ``_auth_alert_sent``; cleared on next successful stream.
        - 6h ``CLAUDE_AUTH_ALERT_MIN_INTERVAL_SECONDS`` floor as defense-in-
          depth; MUST run unconditionally — a fail→success→fail cycle resets
          the latch on success, so gating the floor behind the latch would
          skip it on the second failure and spam a second alert milliseconds
          after the first.
        - Fire-and-forget: send_health_alert spawns a daemon thread. Lazy
          import avoids the landline.claude cycle.
        """
        now = time.time()
        if (
            self._last_auth_alert_at > 0.0
            and now - self._last_auth_alert_at
            < config.CLAUDE_AUTH_ALERT_MIN_INTERVAL_SECONDS
        ):
            return
        try:
            from landline.runtime.notifications import send_health_alert
            import socket as _socket
            started = send_health_alert(
                subject="claude-auth-expired",
                body=(
                    f"[{AGENT_NAME}] Claude auth expired — re-login needed "
                    f"on {_socket.gethostname()}. Headless claude -p jobs "
                    f"may be failing with 401s."
                ),
            )
            if started:
                self._auth_alert_sent = True
                self._last_auth_alert_at = time.time()
                log("Claude auth-expiry alert dispatched (latched)")
        except Exception as alert_error:
            log(f"Auth-expiry alert failed to dispatch: {alert_error}")

    def _start_still_working_notifier(self, sink: Any) -> "_StillWorkingNotifier":
        """Fire escalating "still working…" notices on the schedule in
        ``STILL_WORKING_NOTICE_SCHEDULE_SECONDS``.

        - The last interval repeats until ``cancel()`` on turn completion, so
          a long hang always gives the operator a cue to send ``/pause``.
        - Notices only; the subprocess watchdog lives in ``landline.claude.streaming``.
        """
        notifier = _StillWorkingNotifier(
            sink=sink,
            schedule=STILL_WORKING_NOTICE_SCHEDULE_SECONDS,
        )
        notifier.start()
        return notifier


# Escalating messages, one per position in the schedule. The last entry is
# reused if the schedule keeps repeating (see ``_StillWorkingNotifier._run``).
_STILL_WORKING_MESSAGES = (
    "(Still working on your message...)",
    "(This is taking longer than usual — send /pause to abort.)",
    "(Still going, silent for a while — send /pause to recover.)",
)


class _StillWorkingNotifier:
    """Fire escalating notices on a schedule of elapsed seconds.

    The helper thread walks the whole schedule, then keeps repeating the
    last interval with the last message until ``cancel()``.
    """

    def __init__(self, sink: Any, schedule: Tuple[float, ...]) -> None:
        self._sink = sink
        # Copy so a mid-turn config mutation can't reshape a running schedule.
        self._schedule: Tuple[float, ...] = tuple(schedule)
        self._done = threading.Event()
        self._thread = threading.Thread(
            target=self._run, daemon=True, name="claude-still-working",
        )

    def start(self) -> None:
        self._thread.start()

    def cancel(self) -> None:
        self._done.set()

    def _run(self) -> None:
        try:
            schedule = self._schedule
            if not schedule:
                return
            fired = 0
            prev_offset = 0.0
            # Walk absolute-elapsed offsets in the schedule.
            for absolute_offset in schedule:
                delay = max(0.0, absolute_offset - prev_offset)
                if self._done.wait(delay):
                    return
                self._fire(_STILL_WORKING_MESSAGES[
                    min(fired, len(_STILL_WORKING_MESSAGES) - 1)
                ])
                fired += 1
                prev_offset = absolute_offset
            # Repeat the last interval indefinitely with the last message
            # until the caller cancels. A single-entry schedule keeps
            # repeating at that same interval.
            if len(schedule) >= 2:
                repeat_delay = max(0.0, schedule[-1] - schedule[-2])
            else:
                repeat_delay = max(0.0, schedule[-1])
            if repeat_delay <= 0.0:
                # Degenerate schedule (e.g. (0.0,)) — do not busy-spin.
                return
            while not self._done.is_set():
                if self._done.wait(repeat_delay):
                    return
                self._fire(_STILL_WORKING_MESSAGES[-1])
        except Exception as notifier_error:
            log(
                "still-working notifier crashed (not fatal to turn): "
                f"{notifier_error}"
            )

    def _fire(self, message: str) -> None:
        try:
            # Fires mid-turn when bubbles may already be queued — route via
            # ordered queue so it doesn't race ahead. Direct fallback when
            # no live sender exists.
            from landline.claude import try_enqueue_or_send
            try_enqueue_or_send(self._sink, notice=message)
        except Exception:
            pass
