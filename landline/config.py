"""Landline configuration — constants, paths, tunables + ``landline.json`` overrides.

- All values are plain constants; no behavioral side effects on import.
- Deployer-facing tunables (Keychain account, Claude binary/model, personas,
  launchd label prefix, whisper knobs, rejection posture, reaction ACKs) come
  from ``<WORKSPACE>/landline.json`` via ``_cfg``; see ``_ALLOWED_KEYS``.
- Worker-loop / thread-internal tunables (e.g.
  ``landline.claude.sender._IDLE_POLL_SECONDS`` / ``_QUEUE_HIGH_WATER``,
  ``landline.media.cache.*``, ``landline.transport.telegram.chunker.*``) intentionally
  stay local to keep this file scannable — move here only if a deployer
  would tune it from ``landline.json``.
"""

import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from landline.transport.registry import KNOWN_TRANSPORT_NAMES


# ---------------------------------------------------------------------------
# Workspace + landline.json loader
# ---------------------------------------------------------------------------

# Agent workspace. launchd sets WorkingDirectory so os.getcwd() = workspace;
# LANDLINE_WORKSPACE overrides for interactive runs and tests (autouse fixture).
WORKSPACE = Path(os.environ.get("LANDLINE_WORKSPACE", os.getcwd())).resolve()


# Value-type validators keyed by JSON key. Each returns the coerced value or
# raises ValueError. Path-like keys expanduser.
def _v_str(v: Any) -> str:
    if not isinstance(v, str):
        raise ValueError("expected string")
    return v


def _v_str_or_none(v: Any) -> Optional[str]:
    if v is None:
        return None
    if not isinstance(v, str):
        raise ValueError("expected string or null")
    return v


def _v_bool(v: Any) -> bool:
    if not isinstance(v, bool):
        raise ValueError("expected boolean")
    return v


def _v_path_str(v: Any) -> str:
    if not isinstance(v, str):
        raise ValueError("expected string (path)")
    return os.path.expanduser(v)


def _v_path_or_none(v: Any) -> Optional[str]:
    if v is None:
        return None
    if not isinstance(v, str):
        raise ValueError("expected string (path) or null")
    return os.path.expanduser(v)


# Allowed values for ``rejection_mode``. Constrained via the loader so a typo
# ("Silent", "quiet", "loud") can't silently flip the silent-by-default gate
# into a loud enumeration oracle: the invalid value fails loud at startup.
_REJECTION_MODE_ALLOWED = frozenset({"silent", "reply"})


def _v_rejection_mode(v: Any) -> str:
    if not isinstance(v, str):
        raise ValueError("expected string")
    if v not in _REJECTION_MODE_ALLOWED:
        raise ValueError(
            "expected one of %s" % (
                ", ".join(sorted(repr(x) for x in _REJECTION_MODE_ALLOWED)),
            )
        )
    return v


# Slash commands the daemon owns itself. A custom command may never take one of
# these names: /pause is intercepted before the router, the rest are router
# built-ins, and /unlock is kept back as the historical passphrase verb.
RESERVED_COMMAND_NAMES = frozenset({
    "/new",
    "/status",
    "/context",
    "/doctor",
    "/pause",
    "/unlock",
})
# Lowercase only: the router lowercases the command token before matching.
_CUSTOM_COMMAND_NAME_PATTERN = re.compile(r"/[a-z][a-z0-9_]{0,31}")


def _v_custom_commands(v: Any) -> dict:
    """Validate ``custom_commands``: an object of ``"/name": "/abs/script"``.

    - Names match ``/[a-z][a-z0-9_]{0,31}`` exactly and never shadow a
      ``RESERVED_COMMAND_NAMES`` entry.
    - Paths are non-empty strings, ``~``-expanded, and must then be absolute
      (the script runs with the workspace as cwd, so a relative path would
      silently depend on it).
    - Existence and the exec bit are checked at dispatch time, not here, so a
      script installed after the daemon starts still works.
    """
    if not isinstance(v, dict):
        raise ValueError("expected object mapping \"/name\" to a script path")
    coerced = {}
    for name, script_path in v.items():
        if not _CUSTOM_COMMAND_NAME_PATTERN.fullmatch(name):
            raise ValueError(
                "command name %r must match /[a-z][a-z0-9_]{0,31}" % (name,)
            )
        if name in RESERVED_COMMAND_NAMES:
            raise ValueError("command name %r is a built-in command" % (name,))
        if not isinstance(script_path, str) or not script_path:
            raise ValueError(
                "script for %r must be a non-empty path string" % (name,)
            )
        expanded_path = os.path.expanduser(script_path)
        if not os.path.isabs(expanded_path):
            raise ValueError(
                "script for %r must be an absolute path" % (name,)
            )
        coerced[name] = expanded_path
    return coerced


def _v_transport_name(v: Any) -> str:
    if not isinstance(v, str):
        raise ValueError("expected string")
    if v not in KNOWN_TRANSPORT_NAMES:
        raise ValueError(
            "unknown transport %r (known: %s)" % (v, ", ".join(KNOWN_TRANSPORT_NAMES))
        )
    return v


def _v_transport_names(v: Any) -> list:
    """Validate ``transports``: a non-empty list of distinct known names."""
    if not isinstance(v, list) or not v:
        raise ValueError("expected a non-empty list of transport names")
    names = [_v_transport_name(name) for name in v]
    if len(set(names)) != len(names):
        raise ValueError("transport names must not repeat")
    return names


DEFAULT_TRANSPORTS = ["telegram"]
DEFAULT_PRIMARY_TRANSPORT = "telegram"

# Web chat transport: spool poll cadence bounds (milliseconds).
WEBCHAT_DEFAULT_POLL_MS = 150
WEBCHAT_MIN_POLL_MS = 50
WEBCHAT_MAX_POLL_MS = 2000
_WEBCHAT_SUBKEYS = frozenset({"state_dir", "poll_ms", "mirror_telegram"})


def _v_webchat(v: Any) -> dict:
    """Validate ``webchat``: ``{"state_dir": "/abs/dir", "poll_ms": 150, "mirror_telegram": true}``.

    - Every subkey optional; unknown subkeys fail.
    - ``state_dir`` is ``~``-expanded and must then be absolute.
    - ``poll_ms`` is an int (never a bool) in ``[WEBCHAT_MIN_POLL_MS, WEBCHAT_MAX_POLL_MS]``.
    - ``mirror_telegram`` is a bool (default true): copy Telegram traffic into the web chat.
    """
    if not isinstance(v, dict):
        raise ValueError("expected object with state_dir / poll_ms / mirror_telegram")
    unknown = sorted(set(v) - _WEBCHAT_SUBKEYS)
    if unknown:
        raise ValueError("unknown webchat subkey(s): %s" % ", ".join(unknown))
    coerced = {}
    if "state_dir" in v:
        state_dir = v["state_dir"]
        if not isinstance(state_dir, str) or not state_dir:
            raise ValueError("state_dir must be a non-empty path string")
        expanded = os.path.expanduser(state_dir)
        if not os.path.isabs(expanded):
            raise ValueError("state_dir must be an absolute path")
        coerced["state_dir"] = expanded
    if "poll_ms" in v:
        poll_ms = v["poll_ms"]
        if isinstance(poll_ms, bool) or not isinstance(poll_ms, int):
            raise ValueError("poll_ms must be an integer")
        if not WEBCHAT_MIN_POLL_MS <= poll_ms <= WEBCHAT_MAX_POLL_MS:
            raise ValueError("poll_ms must be between %d and %d" % (
                WEBCHAT_MIN_POLL_MS, WEBCHAT_MAX_POLL_MS,
            ))
        coerced["poll_ms"] = poll_ms
    if "mirror_telegram" in v:
        if not isinstance(v["mirror_telegram"], bool):
            raise ValueError("mirror_telegram must be true or false")
        coerced["mirror_telegram"] = v["mirror_telegram"]
    return coerced


# Fixed allowlist of JSON keys → validator. Unknown key raises SystemExit at
# import (fail-fast; never run half-configured).
_ALLOWED_KEYS = {
    "keychain_account": _v_str,
    "claude_binary": _v_path_str,
    "claude_model": _v_str_or_none,
    "claude_permission_mode": _v_str,
    "user_name": _v_str,
    "agent_name": _v_str,
    "timezone": _v_str_or_none,
    "launchd_label_prefix": _v_str,
    "morning_brief_glob": _v_str_or_none,
    "doctor_script": _v_path_or_none,
    "custom_commands": _v_custom_commands,
    "whisper_bin": _v_path_str,
    "whisper_model": _v_str,
    "whisper_model_dir": _v_path_str,
    "whisper_language": _v_str,
    "ffmpeg_bin": _v_path_str,
    "reaction_acks_enabled": _v_bool,
    "rejection_mode": _v_rejection_mode,
    "archive_extractor": _v_path_or_none,
    # Cosmetic profile label for the /status header (e.g. "mineru", "staging").
    # Deployer-facing only — never a security control. Surfaced by
    # commands.py:_status_text; NOT used to key Keychain/paths (that's
    # keychain_account + LANDLINE_WORKSPACE).
    "profile_name": _v_str_or_none,
    # Messaging backends to start, and the one that receives daemon-initiated
    # output (overflow, internal error, restart continuation).
    "transports": _v_transport_names,
    "primary_transport": _v_transport_name,
    # Web chat transport settings (used only when "webchat" is in transports).
    "webchat": _v_webchat,
}


def _die(msg: str) -> None:
    """Fail-fast with a one-line stderr error. launchd's ThrottleInterval (30s)
    bounds the crash loop so a persistent typo is loud but bounded."""
    sys.stderr.write("landline config error: " + msg + "\n")
    raise SystemExit(2)


def _load_overrides(workspace: Path = None) -> dict:
    """Load ``<workspace>/landline.json`` and validate every key.

    Returns:
        {} if the file is absent.
    Raises:
        SystemExit on malformed JSON, non-object top-level, unknown key,
        or type mismatch.

    - ``workspace`` defaults to the module-level ``WORKSPACE``; tests pass a
      tmp dir explicitly so the loader logic can be exercised without
      side-effect-reloading the whole config module (which would break
      ``is`` identity for downstream constants).
    """
    if workspace is None:
        workspace = WORKSPACE
    cfg_path = workspace / "landline.json"
    if not cfg_path.exists():
        return {}
    try:
        raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        _die("cannot read %s: %s" % (cfg_path, e))
    if not isinstance(raw, dict):
        _die("%s must be a JSON object at the top level" % cfg_path)
    coerced = {}
    for key, value in raw.items():
        if key not in _ALLOWED_KEYS:
            _die("unknown key %r in %s (allowed: %s)" % (
                key, cfg_path, ", ".join(sorted(_ALLOWED_KEYS))
            ))
        try:
            coerced[key] = _ALLOWED_KEYS[key](value)
        except ValueError as e:
            _die("bad value for %r in %s: %s" % (key, cfg_path, e))
    transports = coerced.get("transports", DEFAULT_TRANSPORTS)
    primary = coerced.get("primary_transport", DEFAULT_PRIMARY_TRANSPORT)
    if primary not in transports:
        _die("primary_transport %r in %s is not in transports %r" % (
            primary, cfg_path, transports,
        ))
    return coerced


_OVERRIDES = _load_overrides()


def _cfg(key: str, default: Any) -> Any:
    """Fetch an override value or the default. Every configurable constant
    below derives from ``_cfg``; every other name is a plain constant."""
    return _OVERRIDES.get(key, default)


def _system_timezone() -> ZoneInfo:
    """Best-effort read of the system tz by inspecting ``/etc/localtime`` (a
    symlink into ``.../zoneinfo/<region>/<city>`` on macOS + most Linux).
    Falls back to UTC on parse failure.
    """
    try:
        target = os.readlink("/etc/localtime")
    except OSError:
        return ZoneInfo("UTC")
    parts = Path(target).parts
    if "zoneinfo" in parts:
        idx = parts.index("zoneinfo")
        name = "/".join(parts[idx + 1:])
        if name:
            try:
                return ZoneInfo(name)
            except Exception:
                pass
    return ZoneInfo("UTC")


# ---------------------------------------------------------------------------
# Deployer-facing constants (derived from landline.json + defaults)
# ---------------------------------------------------------------------------

# Keychain account for the ``telegram-*`` services; service names stay fixed
# (see security.py), only the account is deployer-tunable.
KEYCHAIN_ACCOUNT = _cfg("keychain_account", "landline")

# Claude Code CLI. Bare name → resolved on PATH via ``shutil.which``; absolute
# path passes through (launchd's minimal PATH makes bare names risky in prod).
CLAUDE = _cfg("claude_binary", "claude")

# Model override; ``None`` omits ``--model`` (CLI default).
CLAUDE_MODEL = _cfg("claude_model", None)

# ``claude -p --permission-mode``. Default is ``bypassPermissions`` — daemon
# runs unattended, operator can't answer tool prompts. See docs/SETUP.md.
CLAUDE_PERMISSION_MODE = _cfg("claude_permission_mode", "bypassPermissions")

# Personas surfaced in prompts, iMessage prefixes, log labels, /status header,
# daily-log role prefixes. Neutral defaults; deployers set per daily-log convention.
USER_NAME = _cfg("user_name", "User")
AGENT_NAME = _cfg("agent_name", "Assistant")

# Timezone for operator-visible datestamps. Default = system tz.
_tz_name = _cfg("timezone", None)
if _tz_name is None:
    TIMEZONE = _system_timezone()
else:
    try:
        TIMEZONE = ZoneInfo(_tz_name)
    except Exception as _tz_err:
        _die("unknown timezone %r: %s" % (_tz_name, _tz_err))

# /status ``launchctl list`` filter prefix. Explicit ``com.landline`` default
# so an empty-string doesn't match every job; deployers override to their prefix.
LAUNCHD_LABEL_PREFIX = _cfg("launchd_label_prefix", "com.landline")

# Optional cosmetic profile label. Surfaced ONLY in the /status header so an
# operator running multiple daemons on one Mac can tell them apart at a glance
# ("Rook (mineru)" vs "Rook (staging)"). None = header stays plain. NOT an
# auth/security surface — that job belongs to keychain_account + the workspace
# path, both of which already isolate multi-profile installs.
PROFILE_NAME = _cfg("profile_name", None)

# Glob (WORKSPACE-relative) for "morning brief" files surfaced by /status.
# ``None`` skips the briefs line entirely.
MORNING_BRIEF_GLOB = _cfg("morning_brief_glob", None)

# Optional /doctor handler: an executable the router spawns DETACHED with the
# operator's issue text as argv[1]. The doctor owns its own logging and report
# delivery; the router only launches it. ``None`` disables /doctor (the
# command replies with setup guidance instead).
DOCTOR_SCRIPT = _cfg("doctor_script", None)

# Optional operator-defined commands: "/name" -> executable. Each is spawned
# DETACHED like /doctor (lock-gated, no shell, argument text as one argv
# element) and owns its own output delivery. Empty = feature off.
CUSTOM_COMMANDS = _cfg("custom_commands", {})
# Longest argument text a custom command accepts; longer is refused.
CUSTOM_COMMAND_MAX_ARG_CHARS = 500

# Whisper CLI defaults; bare name works when on PATH.
WHISPER_BIN = _cfg("whisper_bin", "whisper")
WHISPER_MODEL = _cfg("whisper_model", "base")
# Validator applies expanduser when set from landline.json.
WHISPER_MODEL_DIR = _cfg("whisper_model_dir", os.path.expanduser("~/.cache/whisper"))
WHISPER_LANGUAGE = _cfg("whisper_language", "en")
# ffmpeg clips each voice note before whisper (media/voice_decode.py). A bare
# name is looked up on PATH, then next to an absolute ``whisper_bin``.
FFMPEG_BIN = _cfg("ffmpeg_bin", "ffmpeg")

# Kill switch for reaction ACKs (👀 → 👌). See reactions.py.
REACTION_ACKS_ENABLED = _cfg("reaction_acks_enabled", True)

# Rejection posture for unauthorized senders. "silent" default removes an
# enumeration oracle; daemon still logs the rejected chat_id. Flip to "reply"
# (one-line config change) to restore the loud reply for incident-response signal.
REJECTION_MODE = _cfg("rejection_mode", "silent")
REJECTION_TEXT = "This bot is private."

# Messaging backends (names from landline.transport.registry). The primary
# transport's owner conversation receives daemon-initiated output.
TRANSPORTS = list(_cfg("transports", DEFAULT_TRANSPORTS))
PRIMARY_TRANSPORT = _cfg("primary_transport", DEFAULT_PRIMARY_TRANSPORT)

# Web chat: the private chat dir shared with the web app (event log + inbound
# spool) and the spool poll cadence.
_WEBCHAT_OVERRIDES = _cfg("webchat", {})
WEBCHAT_STATE_DIR = Path(_WEBCHAT_OVERRIDES.get("state_dir") or (WORKSPACE / "state" / "chat"))
WEBCHAT_POLL_MS = _WEBCHAT_OVERRIDES.get("poll_ms", WEBCHAT_DEFAULT_POLL_MS)
# Copy Telegram traffic one way into the web chat (only when both transports run).
WEBCHAT_MIRROR_TELEGRAM = _WEBCHAT_OVERRIDES.get("mirror_telegram", True)

# Optional archive-extractor executable. Feature is OFF unless the deployer
# points this at a real binary in landline.json (e.g. a mineru-side
# safe-unzip). Contract the wrapper depends on:
#   <extractor> <archive.zip> --json [--dest DIR]
#   stdout = JSON manifest {"verdict":..., "dest":..., "extracted":[{"name":..,"size":..,"type":..}], "skipped":[...], ...}
#   exit 0 = extracted (extracted[] may be empty), 77 = archive rejected wholesale
#   (with a reject_reason slug), 78 = tool error.
# Left as an OPTIONAL path so the public daemon defaults to zip-off: a
# deployer without a trusted extractor never accepts a .zip. See
# landline/media/extract.py for the wrapper + failure branching.
ARCHIVE_EXTRACTOR = _cfg("archive_extractor", None)

# ---------------------------------------------------------------------------
# Poll / Claude / typing timing
# ---------------------------------------------------------------------------
POLL_TIMEOUT = 30
# Any-event pipe-liveness cap: kill the dispatched turn if the Claude stdout
# pipe goes TOTALLY silent (no JSON events at all) for this long.
CLAUDE_TIMEOUT = 600
TYPING_INTERVAL = 4
RATE_LIMIT_SECONDS = 1
STARTUP_DELAY = 3

# ---------------------------------------------------------------------------
# Hang-class hardening
# ---------------------------------------------------------------------------
# The 5.5h Blender-MCP incident: a dispatched turn blocked inside a tool call
# and produced no output for hours, yet CLAUDE_TIMEOUT never fired because
# background/heartbeat events on the same pipe kept resetting its clock. The
# fix is an OWNED-progress clock: it only counts the dispatched turn's OWN
# assistant text / tool_use / tool_result, so a stuck turn is caught even
# while other blocks chatter.
#
# DELIBERATELY GENEROUS. The daemon cannot distinguish a slow-but-working
# foreground tool (a long build, a deep synchronous subagent) from a true
# hang, so this must NOT be aggressive enough to clip legitimate long turns.
# 60 min bounds the worst-case hang far below 5.5h while sparing real work
# (raised from 30m per the Sep-2026 review N1: a single silent foreground tool
# call — a long build, a deep synchronous subagent, a slow MCP call — emits its
# tool_use then nothing until its tool_result, so a too-tight cap would SIGKILL
# it; 60m keeps that essentially impossible while still killing a true hang).
# The escalating notices + always-responsive /pause cover the ambiguous middle.
# An actively-progressing turn (owned events < this apart) runs unbounded —
# that is correct, it is making progress.
CLAUDE_OWNED_SILENCE_TIMEOUT_SECONDS = 3600
# Bounded write to Claude's stdin. A full pipe (Claude stopped draining) must
# never freeze the main loop before the watchdog is even armed.
CLAUDE_STDIN_WRITE_TIMEOUT_SECONDS = 30
# Poll cadence for the dispatch thread's handle.done wait loop. The loop also
# re-checks watchdog liveness each tick so a dead watchdog can't wedge the
# dispatcher forever — there is intentionally NO absolute wall-clock turn
# ceiling that could kill an actively-progressing turn.
CLAUDE_DISPATCH_WAIT_POLL_SECONDS = 5
# Escalating "(still working…)" notice schedule (seconds since dispatch). Gives
# the operator a reason to /pause a suspected hang instead of silence; the last
# interval repeats until the turn completes.
STILL_WORKING_NOTICE_SCHEDULE_SECONDS = (60, 300, 900)

# ---------------------------------------------------------------------------
# Unlock / lock state machine
# ---------------------------------------------------------------------------
UNLOCK_MAX_ATTEMPTS = 5
UNLOCK_LOCKOUT_SECONDS = 300
# 1h hard cap on exponentially-escalated lockout (OWASP ASVS V3.3.5 — escalate
# AND bound so legitimate users always recover). See docs/ARCHITECTURE.md.
UNLOCK_LOCKOUT_MAX_SECONDS = 3600
UNLOCK_DURATION_SECONDS = 604800  # 7 days

# ---------------------------------------------------------------------------
# Context / window / streaming buffers
# ---------------------------------------------------------------------------
CONTEXT_WARN_THRESHOLDS = [30, 50, 70]
CONTEXT_WINDOW_TOKENS = 1_000_000
STREAM_BUFFER_WINDOW = 0.5
STATUS_BUFFER_WINDOW = 0.3
COALESCENCE_WINDOW_SECONDS = 1.0
MAX_MESSAGE_LENGTH = 32768
MAX_QUEUED_UPDATES = 30
STDERR_BUFFER_MAX = 8192

# ---------------------------------------------------------------------------
# Uptime / logging / fatal-crash pause
# ---------------------------------------------------------------------------
MAX_UPTIME_BASE = 345600
MAX_UPTIME_JITTER = 7200
LOG_MAX_BYTES = 5 * 1024 * 1024
LOG_BACKUP_COUNT = 5
FATAL_CRASH_PAUSE_SECONDS = 60

# A poisoned continuation trigger (a message that reliably wedges the startup
# dispatch) must not induce a permanent restart doom loop. After this many
# consecutive continuation-dispatch failures the trigger is unlinked with a
# loud log. 3 (not 2) tolerates a couple of transient spawn failures
# before discarding the operator's continuation instruction.
RESTART_CONTINUATION_MAX_ATTEMPTS = 3

# ---------------------------------------------------------------------------
# Poller backoff & retry
# ---------------------------------------------------------------------------
POLL_ERROR_BACKOFF_BASE = 5
POLL_ERROR_BACKOFF_MAX = 300
POLL_ERROR_ALERT_AFTER = 300
POLL_ERROR_LOG_EVERY_N = 12
POLL_API_ERROR_BACKOFF_SECONDS = 2
# Upper clamp on a server-supplied 429 Retry-After so an arbitrarily-large (or
# hostile) value can't wedge receive for the full outage. Mirrors
# SEND_RETRY_AFTER_CAP on the send path — we still back off, we just never hand
# our poll cadence to an unbounded server value.
POLL_RETRY_AFTER_CAP_SECONDS = 300

# ---------------------------------------------------------------------------
# Outbound Telegram send retry
# ---------------------------------------------------------------------------
# 5 attempts / (1,2,4,8)s backoff rides out ~15-35s TLS/handshake stalls; 429s
# honor server Retry-After clamped [FALLBACK, CAP]. See docs/ARCHITECTURE.md.
SEND_MAX_ATTEMPTS = 5
SEND_RETRY_BACKOFF_SECONDS = (1, 2, 4, 8)
SEND_RETRY_AFTER_FALLBACK = 3
SEND_RETRY_AFTER_CAP = 30

# ---------------------------------------------------------------------------
# Dedup / media / storage
# ---------------------------------------------------------------------------
MAX_DEDUP_IDS = 100_000

# Tail-read window for the daily Telegram conversation log (rebuilding recent
# dialogue for a fresh Claude session). 32 KB ~= 20 turns.
CONVERSATION_LOG_TAIL_BYTES = 32768

# Tail-read window for the per-session Claude Code JSONL when scanning for the
# last assistant usage block (/status context-percent). 32 KB ~= 1-2 turns.
SESSION_JSONL_TAIL_BYTES = 32768

TELEGRAM_IMAGE_DIR = WORKSPACE / "cache" / "telegram_images"
TELEGRAM_FILE_DIR = WORKSPACE / "cache" / "telegram_files"
TELEGRAM_VOICE_DIR = WORKSPACE / "cache" / "telegram_voice"
TELEGRAM_VIDEO_DIR = WORKSPACE / "cache" / "telegram_videos"
# Per-archive extraction lands under here in its own 0o700 subdir. Swept
# alongside the other media caches at startup (same 24h window).
TELEGRAM_ARCHIVE_DIR = WORKSPACE / "cache" / "telegram_archives"
TELEGRAM_FILE_SIZE_LIMIT = 20 * 1024 * 1024  # 20MB - Telegram getFile limit
TELEGRAM_IMAGE_RETENTION_HOURS = 24  # Sweep cached photos older than this at startup
TELEGRAM_FILE_RETENTION_HOURS = 24  # Sweep cached documents older than this at startup
TELEGRAM_VOICE_RETENTION_HOURS = 24  # Sweep cached voice notes older than this at startup
TELEGRAM_VIDEO_RETENTION_HOURS = 24  # Sweep cached videos older than this at startup
TELEGRAM_ARCHIVE_RETENTION_HOURS = 24  # Sweep extracted zip contents older than this at startup
MEDIA_GROUP_WAIT_SECONDS = 1.5  # Time to wait for album photos to arrive

# ---------------------------------------------------------------------------
# Document ingestion
# ---------------------------------------------------------------------------
# Mirrors TELEGRAM_FILE_SIZE_LIMIT — separate name so a future PDF-only
# tightening is a one-liner.
DOCUMENT_MAX_SIZE_BYTES = 20 * 1024 * 1024

# Case-insensitive extension check is the PRIMARY content-type gate.
# ``.zip`` is admitted ONLY when a deployer has wired ``archive_extractor`` in
# landline.json — the public daemon must never accept an archive it can't
# process. The extension gate is the primary hop; the mime tuple below is
# adjusted in lockstep so Telegram's ``application/zip`` mime also passes.
_BASE_DOCUMENT_EXTENSIONS = frozenset({
    ".pdf", ".txt", ".md", ".csv", ".json", ".log", ".tsv", ".yaml", ".yml",
})
DOCUMENT_ALLOWED_EXTENSIONS = (
    _BASE_DOCUMENT_EXTENSIONS | frozenset({".zip"})
    if ARCHIVE_EXTRACTOR
    else _BASE_DOCUMENT_EXTENSIONS
)

# Belt-and-suspenders mime check when Telegram supplies mime_type; missing
# mime does NOT block acceptance.
_BASE_DOCUMENT_MIME_PREFIXES = (
    "text/",
    "application/pdf",
    "application/json",
    "application/x-yaml",
    "application/x-ndjson",
)
DOCUMENT_ALLOWED_MIME_PREFIXES = (
    _BASE_DOCUMENT_MIME_PREFIXES + (
        "application/zip", "application/x-zip-compressed",
    )
    if ARCHIVE_EXTRACTOR
    else _BASE_DOCUMENT_MIME_PREFIXES
)

# Cache dirs iterated by ``sweep_media_caches`` at startup.
MEDIA_CACHE_DIRS = (
    TELEGRAM_IMAGE_DIR,
    TELEGRAM_FILE_DIR,
    TELEGRAM_VOICE_DIR,
    TELEGRAM_VIDEO_DIR,
    TELEGRAM_ARCHIVE_DIR,
)

# Per-cache retention — each dir gets its own window so voice-note privacy
# (raw audio + transcript) tunes independently of PDF/image retention.
# Archives get the same 24h window as the other file caches; each per-archive
# subdir is 0o700 and swept as one unit (dir-mtime → rmtree).
MEDIA_CACHE_RETENTION_HOURS = {
    TELEGRAM_IMAGE_DIR: TELEGRAM_IMAGE_RETENTION_HOURS,
    TELEGRAM_FILE_DIR: TELEGRAM_FILE_RETENTION_HOURS,
    TELEGRAM_VOICE_DIR: TELEGRAM_VOICE_RETENTION_HOURS,
    TELEGRAM_VIDEO_DIR: TELEGRAM_VIDEO_RETENTION_HOURS,
    TELEGRAM_ARCHIVE_DIR: TELEGRAM_ARCHIVE_RETENTION_HOURS,
}

# 0700 for media cache dirs (workspace-wide "no umask, chmod each dir" invariant).
MEDIA_CACHE_DIR_MODE = 0o700

# The startup sweep alone lets media caches grow for the daemon's multi-week
# life. A background sweeper re-runs sweep_media_caches on this interval so
# 24h retention is actually enforced, not just applied once at boot.
MEDIA_SWEEP_INTERVAL_SECONDS = 3600

# Canonical authority for the inject-queue filename timestamp. Consumer:
# landline/inject.py parses via strptime(stem[:15], INJECT_TIMESTAMP_FORMAT).
# Producer (out-of-tree cron): keeps the literal (not an import) to stay
# landline/-import-free so cron deliveries survive any import-time error.
INJECT_TIMESTAMP_FORMAT = "%Y%m%dT%H%M%S"

# Canonical inject-queue directory. Consumers (``orchestrator/daemon.py``,
# ``media/video.py``) re-export or alias this constant so there is exactly
# one WORKSPACE-derived expression for the queue path. The daemon logs the
# resolved path at startup so multi-profile deployers can eyeball it.
INJECT_QUEUE_DIR = WORKSPACE / "cache" / "inject-queue"

# ---------------------------------------------------------------------------
# File paths
# ---------------------------------------------------------------------------
STATE_FILE = WORKSPACE / "cache" / "telegram-daemon-state.json"
LOG_FILE = WORKSPACE / "logs" / "telegram-daemon" / "daemon.log"

# Daily-log PII perms via os.fchmod (process-wide os.umask is forbidden —
# races concurrent file creation in poller/sender threads).
DAILY_LOG_DIR_MODE = 0o700
DAILY_LOG_FILE_MODE = 0o600
# State-file mode. Mirrors DAILY_LOG_FILE_MODE (defense-in-depth; cache/ is
# already 700-isolated).
STATE_FILE_MODE = 0o600

# ---------------------------------------------------------------------------
# State labels
# ---------------------------------------------------------------------------
LOCKED = "locked"
UNLOCKED = "unlocked"

LOCKED_HELP = "\U0001f512 Session is locked. Enter the passphrase to unlock."
# Reply to a correct passphrase (transports match it to flag lock state).
UNLOCKED_REPLY = "Unlocked. Send a message to begin."

# ---------------------------------------------------------------------------
# Claude failure tracker (failure_tracker imports these)
# ---------------------------------------------------------------------------
# Backoff threshold + "Claude unavailable" iMessage alert threshold.
# Ordering invariants (enforced by test_config):
#   BACKOFF_THRESHOLD < ALERT_THRESHOLD; BACKOFF_BASE < BACKOFF_CAP.
CLAUDE_FAILURE_BACKOFF_THRESHOLD = 3
CLAUDE_FAILURE_ALERT_THRESHOLD = 10
CLAUDE_FAILURE_BACKOFF_BASE_SECONDS = 30
CLAUDE_FAILURE_BACKOFF_CAP_SECONDS = 1800

# ---------------------------------------------------------------------------
# iMessage notifications + workspace perms
# ---------------------------------------------------------------------------
# osascript iMessage-send timeout; bounds a hung AppleScript event from
# holding the alert-worker thread forever.
IMESSAGE_SEND_SUBPROCESS_TIMEOUT_SECONDS = 30

# 0o700 mode applied at startup to sensitive top-level workspace dirs so a
# fresh checkout / re-mount never leaves them world-readable. Distinct from
# DAILY_LOG_DIR_MODE so a future 0o750 daily-log posture can diverge.
WORKSPACE_SENSITIVE_DIR_MODE = 0o700
WORKSPACE_SENSITIVE_DIRS = ("memory", "cache", "inbox", "outbox", "logs")

# ---------------------------------------------------------------------------
# Stale --resume auto-recovery
# ---------------------------------------------------------------------------
# Stderr fallback markers for the pruned/nonexistent --resume shape when the
# result-event path didn't populate is_error. Canonical: is_error + no init on
# the failing turn (see landline.claude.predicates.looks_like_pruned_resume).
STALE_RESUME_STDERR_MARKERS = (
    "No conversation found with session ID",
    "session not found",
)

# ---------------------------------------------------------------------------
# Claude CLI OAuth-expiry detection
# ---------------------------------------------------------------------------
# Case-insensitive stderr_tail markers. Match generously — Anthropic CLI
# strings drift and a false-positive iMessage beats missing a multi-day
# silent outage. See docs/ARCHITECTURE.md "June 2026 auth-expiry outage".
CLAUDE_AUTH_ERROR_MARKERS = (
    "invalid authentication",
    "authentication_error",
    "invalid_grant",
    # Anchored 401 shapes — bare "401" false-positives on port numbers,
    # pids, "processed 401 files", etc. Anchor to real 401-response
    # patterns to keep the match generous without numeric collisions.
    "401 unauthorized",
    "http 401",
    "http/1.1 401",
    "status 401",
    "status: 401",
    "please run /login",
    "session has expired",
)
# 6h defensive floor if the latch-reset path ever breaks (latch is primary).
CLAUDE_AUTH_ALERT_MIN_INTERVAL_SECONDS = 6 * 3600
# Out-of-band iMessage when the silence watchdog kills a frozen Claude. Each
# kill already costs the user CLAUDE_TIMEOUT of waiting, so one alert per hour
# is plenty for the operator to notice a struggling Mac without a kill storm
# (4 kills in 2 days during the Oct-2026 tccd wedge) paging them every time.
CLAUDE_SILENCE_KILL_ALERT_MIN_INTERVAL_SECONDS = 3600
# Same once-per-incident floor for the network-outage iMessage alert. The latch
# lives on the Telegram transport so it survives poller swaps; this floor is the
# defensive backstop if the reset path ever breaks.
NETWORK_ALERT_MIN_INTERVAL_SECONDS = 6 * 3600

# ---------------------------------------------------------------------------
# Poller staleness detection + in-process replacement
# ---------------------------------------------------------------------------
# 7 minutes — must exceed POLL_TIMEOUT (30s) + POLL_ERROR_BACKOFF_MAX (300s)
# so transient outages recover without a swap; headroom for bursty backoff.
POLL_STALE_ALERT_THRESHOLD_SECONDS = 420
# 30s check cadence — bounds recovery latency ~half a minute past threshold
# without spamming the check on every drain tick.
POLL_STALE_CHECK_INTERVAL_SECONDS = 30

# ---------------------------------------------------------------------------
# Outbound spool (at-least-once) + scoped keep-alive
# ---------------------------------------------------------------------------
# Disk-backed spool: persist chunk → send → unlink on 200 (else rename to
# pending for replay). Files 0o600 under 0o700 dir; filename encodes
# {created_epoch_ns}-{uid8}-{pending|inflight-<pid>}.json. Age/size caps trade
# staleness vs duration (24h keeps replays actionable; 500 files caps ~2MB).
# See docs/ARCHITECTURE.md "Outbound spool — persist-first at-least-once".
SPOOL_DIR = WORKSPACE / "cache" / "telegram-outbound-spool"
SPOOL_DIR_MODE = 0o700
SPOOL_FILE_MODE = 0o600
SPOOL_MAX_AGE_SECONDS = 24 * 3600
SPOOL_MAX_FILES = 500
SPOOL_REPLAY_INTERVAL_SECONDS = 60
# Don't touch files spooled less than this ago — primary send-path may still
# be inside _send_with_retry; the -inflight-<pid> rename also guards.
SPOOL_REPLAY_MIN_AGE_SECONDS = 5

# ---------------------------------------------------------------------------
# Voice notes — local whisper transcription
# ---------------------------------------------------------------------------
# 3 minutes matches typical use and keeps CPU well under the wall-clock cap.
VOICE_MAX_DURATION_SECONDS = 180
# 90s hard wall-clock cap defends against wedged subprocesses (torch import
# hang, corrupt model file, ffmpeg lockup) — a maxed-out 180s@4x runs ~45s.
VOICE_TRANSCRIBE_TIMEOUT_SECONDS = 90
# Whisper only ever sees a clip decoded by ffmpeg, at most cap + slack seconds
# long whatever the container claims; real audio past that is refused as too long.
# The slack covers honest notes whose declared whole seconds round down.
VOICE_DECODE_SLACK_SECONDS = 5
# Wall-clock cap on that decode; it counts against VOICE_TRANSCRIBE_TIMEOUT_SECONDS.
VOICE_DECODE_TIMEOUT_SECONDS = 20
# Belt-and-suspenders truncate — guards against whisper hallucination loops
# that emit tens of thousands of repeated chars on silence/noise.
VOICE_TRANSCRIBE_MAX_TRANSCRIPT_CHARS = 8000
VOICE_ACCEPT_TYPES = frozenset({"voice", "audio", "video_note"})

# ---------------------------------------------------------------------------
# Video ingestion
# ---------------------------------------------------------------------------
# Policy cap: reject videos over this size up front so the handler never even
# attempts the getFile call for something huge. Deliberately ABOVE the
# underlying Telegram bot download ceiling (TELEGRAM_FILE_SIZE_LIMIT, 20MB)
# because the cloud Bot API refuses to serve files >20MB — a video in the
# 20-100MB gap still fails the getFile step and the handler surfaces the
# "over Telegram's 20MB bot-download limit" notice from that. Videos above
# THIS cap get an "obviously too big" reject before we touch the network.
TELEGRAM_VIDEO_SIZE_LIMIT = 100 * 1024 * 1024  # 100 MB policy cap

# Whitelist of video extensions accepted from ``document`` messages whose
# ``mime_type`` advertises ``video/*``. Bare ``video`` messages don't need
# extension gating (Telegram already classified them as video and we
# synthesize a filename). Case-insensitive.
VIDEO_ALLOWED_EXTENSIONS = frozenset({
    ".mp4", ".mov", ".m4v", ".webm", ".mkv", ".avi", ".3gp",
})

# ---------------------------------------------------------------------------
# Archive extraction (zip)
# ---------------------------------------------------------------------------
# 60s hard wall-clock cap on the extractor subprocess. Not a landline.json
# knob — a bigger cap would let a wedged extractor starve dispatch, and a
# smaller one would false-timeout on a valid, close-to-cap archive. If a
# deployer needs to tune this later, promote it to _cfg then. Mirrors the
# whisper timeout constant's shape.
ARCHIVE_EXTRACT_TIMEOUT_SECONDS = 60
# Cap on <document_path> lines surfaced in one archive prompt. safe-unzip
# admits up to 1024 entries; a 1024-path frame is ~150 KB into one turn.
# 200 covers any real archive we'd actually process while bounding the
# prompt so a hostile "many small files" zip can't blow up dispatch cost.
# Overflow renders a compact "N more files omitted" tail — the caller
# still gets the shape of the archive.
ARCHIVE_PROMPT_MAX_PATHS = 200

# ---------------------------------------------------------------------------
# Reaction ACKs (Telegram Bot API 7.0+ setMessageReaction)
# ---------------------------------------------------------------------------
# Classify-time ack. 👀 is in the API 7.0 allowed set.
REACTION_ACK_EMOJI = "\U0001f440"  # 👀
# Completion. 👌 is in the allowed set; ✅ is NOT (verified against API docs).
REACTION_DONE_EMOJI = "\U0001f44c"  # 👌
# 5s HTTP timeout — bounds a hung Telegram edge from leaking reaction threads.
REACTION_HTTP_TIMEOUT_SECONDS = 5
# Total attempts (initial + 1 retry). Reactions are UX polish; a lost 👀/👌
# is invisible, so we retry once and swallow anything after.
REACTION_MAX_ATTEMPTS = 2
# Extensions whisper accepts via its internal ffmpeg step.
VOICE_ALLOWED_EXTENSIONS = frozenset({
    ".ogg", ".oga", ".mp3", ".m4a", ".mp4", ".mpeg", ".wav",
})

# ---------------------------------------------------------------------------
# Usage / cost stats (turn count, tokens, notional USD)
# ---------------------------------------------------------------------------
# Persistent aggregate from the CC persistent stream's terminal `result`
# event. Sibling of STATE_FILE, same 0o600 mode, under cache/ (0o700).
# Dollar amount is notional on the flat-rate Claude Max plan.
USAGE_STATS_FILE = WORKSPACE / "cache" / "usage-stats.json"
USAGE_STATS_FILE_MODE = 0o600
# 30d retention — day-buckets ~200 B/day keeps the aggregate under ~10KB.
USAGE_STATS_RETENTION_DAYS = 30
# Cap per-model label length — unknown/future model ids can't blow up JSON size.
USAGE_STATS_MODEL_LABEL_MAX = 40
