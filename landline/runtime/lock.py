"""Session lock/unlock management for the Telegram daemon.

Encapsulates passphrase verification, lockout tracking, unlock expiry,
and state persistence.  The orchestrator holds a LockManager instance
and delegates all lock-related decisions to it.
"""

import hashlib
import hmac
import re
import time
from typing import Any, Callable, Dict

from landline.config import (
    LOCKED,
    UNLOCK_DURATION_SECONDS,
    UNLOCK_LOCKOUT_MAX_SECONDS,
    UNLOCK_LOCKOUT_SECONDS,
    UNLOCK_MAX_ATTEMPTS,
    UNLOCKED,
)
from landline.runtime.logging import log
from landline.runtime.security import keychain_get_status


_WHITESPACE_RUN = re.compile(r"\s+")


def _normalize_passphrase(raw_input: str) -> str:
    """Canonicalize a passphrase for hashing.

    - Order: lowercase → strip → collapse internal whitespace runs to one space.
    - Generic only, no word-specific rewrites: baking passphrase knowledge here
      would defeat storing only a hash, and stale rewrites would silently
      corrupt input on any passphrase change.
    - For plural-tolerance store multiple hashes in Keychain, not mutations here.
    """
    normalized = raw_input.lower().strip()
    return _WHITESPACE_RUN.sub(" ", normalized)


class LockManager:
    """Manages the locked/unlocked session state with passphrase verification.

    Thread-safety: all mutations happen on the main thread (message-processing
    loop), so no internal locking is needed.  The poller thread only reads
    is_locked indirectly via the orchestrator's gating logic.
    """

    def __init__(self, persist_state_fn: Callable[[Dict[str, Any]], None]) -> None:
        """The persist_state_fn callback is invoked whenever lock-related
        fields in the state dict change and need to be flushed to disk.
        This avoids coupling LockManager to the state module directly.
        """
        self._persist_state = persist_state_fn
        self._lock_state: str = LOCKED
        self._failed_unlock_attempts: int = 0
        self._unlock_lockout_until: float = 0.0
        # Escalation counter — persisted; reset on successful unlock.
        self._consecutive_lockouts: int = 0
        # Monotonic floor beside the persisted wall deadline; process-local
        # (PEP 418), never persisted.
        self._lockout_monotonic_until: float = 0.0
        self._state: Dict[str, Any] = {}

    @property
    def is_locked(self) -> bool:
        return self._lock_state == LOCKED

    @property
    def lock_state_label(self) -> str:
        return self._lock_state

    def restore_from_state(self, state: Dict[str, Any]) -> None:
        """Initialize lock fields from the persisted state dict loaded at startup."""
        self._state = state
        self._failed_unlock_attempts = int(
            state.get("failed_unlock_attempts", 0) or 0
        )
        self._unlock_lockout_until = float(
            state.get("unlock_lockout_until", 0.0) or 0.0
        )
        # Load escalation counter; legacy state → 0. Monotonic floor is
        # process-local; do NOT restore from persisted state.
        self._consecutive_lockouts = int(
            state.get("consecutive_lockouts", 0) or 0
        )

        stored_unlock_timestamp = float(
            state.get("unlock_timestamp", 0.0) or 0.0
        )
        unlock_age_seconds = time.time() - stored_unlock_timestamp
        if 0 < stored_unlock_timestamp <= time.time() and unlock_age_seconds < UNLOCK_DURATION_SECONDS:
            self._lock_state = UNLOCKED
            log(
                f"Restored UNLOCKED state from {unlock_age_seconds:.0f}s ago "
                f"(expires in {UNLOCK_DURATION_SECONDS - unlock_age_seconds:.0f}s)"
            )
        else:
            self._lock_state = LOCKED

    def effective_lock_state(self) -> str:
        """Read-only lock state with unlock expiry applied; safe from any thread.

        Never mutates or persists (``check_expiry`` does that on the main loop):
        an unlock past ``UNLOCK_DURATION_SECONDS`` already reads LOCKED here.
        """
        if self._lock_state != UNLOCKED:
            return LOCKED
        stored_unlock_timestamp = float(self._state.get("unlock_timestamp", 0.0) or 0.0)
        if stored_unlock_timestamp <= 0:
            return LOCKED
        if time.time() - stored_unlock_timestamp >= UNLOCK_DURATION_SECONDS:
            return LOCKED
        return UNLOCKED

    def check_expiry(self) -> bool:
        """Check whether the unlock has expired.  If so, re-lock and persist.

        Returns True if the session was re-locked (caller should gate on this).
        """
        if self._lock_state != UNLOCKED:
            return False

        stored_unlock_timestamp = float(
            self._state.get("unlock_timestamp", 0.0) or 0.0
        )
        unlock_age = time.time() - stored_unlock_timestamp
        if stored_unlock_timestamp <= 0 or unlock_age >= UNLOCK_DURATION_SECONDS:
            self._lock_state = LOCKED
            self._state["unlock_timestamp"] = 0.0
            self._persist_state(self._state)
            log("Unlock expired during runtime — re-locking")
            return True
        return False

    def reset(self) -> None:
        """Reset lock state for /new command — re-lock and clear unlock timestamp.

        Does NOT clear failed_unlock_attempts or unlock_lockout_until — a
        locked-out user must wait out the lockout even after /new.
        """
        self._lock_state = LOCKED
        self._state["unlock_timestamp"] = 0.0
        self._persist_lockout()

    def try_silent_unlock(self, text: str) -> bool:
        """Try text as a direct passphrase.

        Used when a plain message arrives while locked — lets the user type
        just the passphrase after /new instead of /unlock <passphrase>.
        Returns True if the passphrase matched and session is now unlocked.

        - A miss COUNTS as a failed guess (ordinary texts sent while locked
          included): ``UNLOCK_MAX_ATTEMPTS`` misses start an escalating lockout.
        - During a lockout every attempt returns False without hashing.
        """
        # Gate on max(wall, monotonic) — a forward wall-clock jump must not
        # retire an active lockout early.
        if self._lockout_remaining() > 0.0:
            self._check_clock_skew()
            return False

        # Classify keychain failure so a locked keychain produces an actionable
        # log line. Logging-only — never block or retry.
        expected_hash, kc_status = keychain_get_status("telegram-unlock-hash")
        if not expected_hash:
            if kc_status == "locked":
                log("Keychain locked during unlock attempt - unlock login keychain and retry")
            return False

        normalized = _normalize_passphrase(text)
        candidate_hash = hashlib.sha256(
            normalized.encode("utf-8")
        ).hexdigest()

        if hmac.compare_digest(candidate_hash, expected_hash.strip().lower()):
            self._failed_unlock_attempts = 0
            self._unlock_lockout_until = 0.0
            # Clear both floors and the escalation counter — the operator's
            # self-rescue path.
            self._lockout_monotonic_until = 0.0
            self._consecutive_lockouts = 0
            self._persist_lockout()
            self._lock_state = UNLOCKED
            self._state["unlock_timestamp"] = time.time()
            self._persist_state(self._state)
            log("Session unlocked via direct passphrase")
            return True

        self._failed_unlock_attempts += 1
        log(f"Failed silent unlock attempt #{self._failed_unlock_attempts}")
        if self._failed_unlock_attempts >= UNLOCK_MAX_ATTEMPTS:
            # Bounded lockout per OWASP ASVS V3.3.5 — escalate AND cap so the
            # operator always recovers. Successful unlock resets to 0.
            lockout_seconds = min(
                UNLOCK_LOCKOUT_SECONDS * (2 ** self._consecutive_lockouts),
                UNLOCK_LOCKOUT_MAX_SECONDS,
            )
            self._register_lockout(lockout_seconds)
            self._failed_unlock_attempts = 0
            self._consecutive_lockouts += 1
            log(
                f"Unlock locked out for {lockout_seconds}s "
                f"(consecutive_lockouts={self._consecutive_lockouts})"
            )
        self._persist_lockout()
        return False

    def unlock_status_line(self) -> str:
        """Format the lock status line for /status output."""
        if self._lock_state != UNLOCKED:
            return f"Lock: {self._lock_state}"

        stored_unlock_timestamp = float(
            self._state.get("unlock_timestamp", 0.0) or 0.0
        )
        if stored_unlock_timestamp > 0:
            unlock_expires_in_seconds = (
                UNLOCK_DURATION_SECONDS - (time.time() - stored_unlock_timestamp)
            )
            if unlock_expires_in_seconds > 0:
                unlock_expires_in_hours = unlock_expires_in_seconds / 3600
                return f"Lock: unlocked (expires in {unlock_expires_in_hours:.1f}h)"
            return "Lock: unlocked (expiry imminent)"
        return f"Lock: {self._lock_state}"

    def _lockout_remaining(self) -> float:
        """Seconds left on the active lockout (0.0 if inactive).

        - Active iff wall deadline OR monotonic floor is in the future; take the
          max so the later governs.
        - After restart the monotonic floor is gone → wall-only (still bounded
          by the escalation cap).
        """
        wall_remaining = self._unlock_lockout_until - time.time()
        mono_remaining = self._lockout_monotonic_until - time.monotonic()
        remaining = max(wall_remaining, mono_remaining)
        return remaining if remaining > 0 else 0.0

    def _register_lockout(self, duration_seconds: float) -> None:
        """Arm wall deadline (persisted) + monotonic floor (in-memory).
        Single source of truth for arming a lockout."""
        self._unlock_lockout_until = time.time() + duration_seconds
        self._lockout_monotonic_until = time.monotonic() + duration_seconds

    def _check_clock_skew(self) -> None:
        """Log if wall and monotonic clocks have diverged past tolerance.

        Logging-only — a wall jump must not become a DoS vector against
        the operator.
        """
        wall_remaining = self._unlock_lockout_until - time.time()
        mono_remaining = self._lockout_monotonic_until - time.monotonic()
        if (
            self._lockout_monotonic_until > 0.0
            and self._unlock_lockout_until > 0.0
            and abs(wall_remaining - mono_remaining) > 60.0
        ):
            log(
                f"Lockout clock skew detected: wall_remaining={wall_remaining:.0f}s "
                f"monotonic_remaining={mono_remaining:.0f}s (wall-clock jump?)"
            )

    def _persist_lockout(self) -> None:
        """Write lockout counters to state and flush to disk."""
        self._state["failed_unlock_attempts"] = self._failed_unlock_attempts
        self._state["unlock_lockout_until"] = self._unlock_lockout_until
        # Legacy state without this key round-trips via the .get(..., 0)
        # fallback in restore_from_state.
        self._state["consecutive_lockouts"] = self._consecutive_lockouts
        self._persist_state(self._state)
