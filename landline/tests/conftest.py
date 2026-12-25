"""Shared fixtures and mocks for the Telegram daemon test suite."""

import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# Workspace isolation (must run BEFORE the first ``landline.*`` import)
# ---------------------------------------------------------------------------
# `landline.config` resolves WORKSPACE from LANDLINE_WORKSPACE at import time.
# Pytest imports conftest before any test-module `from landline...`, so
# setting the env var here wins the race.
#
# LOAD-BEARING: UNCONDITIONAL assignment, never `setdefault`. The deploy
# gate (deploy/restart.sh) exports LANDLINE_WORKSPACE pointing at the LIVE
# workspace; inheriting that would bind import-time WORKSPACE-derived
# constants (inject queue, image cache, project dir, ...) to production
# paths — the exact "tests touch production" class this suite prevents.
_TEST_WORKSPACE = tempfile.mkdtemp(prefix="landline-test-workspace-")
os.environ["LANDLINE_WORKSPACE"] = _TEST_WORKSPACE


# ---------------------------------------------------------------------------
# Keychain mock values — no real secrets
# ---------------------------------------------------------------------------

FAKE_BOT_TOKEN = "000000000:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
FAKE_CHAT_ID = "123456789"
FAKE_UNLOCK_PASSPHRASE = "coconut pudding"
FAKE_UNLOCK_HASH = hashlib.sha256("coconut pudding".encode("utf-8")).hexdigest()
FAKE_ALLOWED_CHAT_IDS = FAKE_CHAT_ID
FAKE_OWNER_HANDLE = "test-handle"

_KEYCHAIN_MAP: Dict[str, str] = {
    "telegram-bot-token": FAKE_BOT_TOKEN,
    "telegram-chat-id": FAKE_CHAT_ID,
    "telegram-unlock-hash": FAKE_UNLOCK_HASH,
    "telegram-allowed-chat-ids": FAKE_ALLOWED_CHAT_IDS,
    "owner-imsg-handle": FAKE_OWNER_HANDLE,
}


def _fake_keychain_get(service: str, account: str = "landline") -> Optional[str]:
    return _KEYCHAIN_MAP.get(service)


def _fake_keychain_get_status(service: str, account: str = "landline"):
    """Mirror of _fake_keychain_get for the status helper.
    All mocked services return (value, "ok"); unknown returns (None, "absent")."""
    value = _KEYCHAIN_MAP.get(service)
    if value is None:
        return None, "absent"
    return value, "ok"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def mock_keychain():
    """Globally replace keychain_get and keychain_get_status at every import site."""
    with patch("landline.runtime.security.keychain_get", side_effect=_fake_keychain_get), \
         patch("landline.runtime.security.keychain_get_status", side_effect=_fake_keychain_get_status), \
         patch("landline.transport.telegram.guard.keychain_get_status", side_effect=_fake_keychain_get_status), \
         patch("landline.runtime.lock.keychain_get_status", side_effect=_fake_keychain_get_status), \
         patch("landline.runtime.notifications.keychain_get", side_effect=_fake_keychain_get), \
         patch("landline.transport.telegram.adapter.keychain_get", side_effect=_fake_keychain_get):
        yield _fake_keychain_get


@pytest.fixture(autouse=True)
def reset_guard_cache():
    """Reset guard module cache between tests to prevent leakage."""
    import landline.transport.telegram.guard as g
    g._cached_allowed = None
    g._cached_at = 0.0
    yield
    g._cached_allowed = None
    g._cached_at = 0.0


@pytest.fixture(autouse=True)
def reset_persistent_claude_singleton():
    """Reset the PersistentClaude module-level singleton between tests.

    Without this reset, a sid set by one test leaks into the dispatcher's
    seed-once defensive branch (`if pc.get_session_id() is not None: return`)
    of the next test, blocking its seed — then `_finalize_response`'s
    always-mirror line writes the stale sid back into the new test's state,
    breaking every assertion on `state['session_id']`.

    Drop the reference on entry AND exit so any dispatcher-constructing test
    leaves a clean slate.
    """
    import landline.claude.persistent as pc_mod
    pc_mod._persistent_claude = None
    yield
    pc_mod._persistent_claude = None


@pytest.fixture(autouse=True)
def isolate_daemon_log(tmp_path, monkeypatch):
    """Redirect landline.runtime.logging file output to tmp_path for every test.

    LOAD-BEARING: without this, any test that calls `log()` attaches a
    RotatingFileHandler to the real production daemon.log.
    """
    from landline.runtime import logging as _dlog
    monkeypatch.setenv("LANDLINE_DAEMON_LOG", str(tmp_path / "daemon.log"))
    _dlog._reset_logger_for_tests()
    yield
    _dlog._reset_logger_for_tests()


@pytest.fixture(autouse=True)
def isolate_conversation_log(tmp_path, monkeypatch):
    """Redirect landline.runtime.state's WORKSPACE so log_conversation writes
    under tmp_path, never the real memory/daily/.

    LOAD-BEARING: without this, any orchestrator/handler path that calls
    log_conversation() appends synthetic fixture messages into the REAL
    memory/daily/YYYY-MM-DD_telegram.md — the file the live daemon writes and
    the nightly consolidation reads as the operator's actual conversation
    (observed polluting the build worktree). state.py binds WORKSPACE at
    import so patching `landline.runtime.state.WORKSPACE` is surgical —
    config.WORKSPACE and other modules are unaffected.
    """
    monkeypatch.setattr("landline.runtime.state.WORKSPACE", tmp_path)
    yield


@pytest.fixture(autouse=True)
def isolate_usage_stats_file(tmp_path, monkeypatch):
    """Redirect usage_stats.USAGE_STATS_FILE to tmp_path.

    Without this, tests exercising the dispatcher's finalize path or the
    pump's unsolicited-turn branch would persist real files into
    `cache/usage-stats.json`. Redirect at BOTH the config and usage_stats
    module references so patches through either seam land in the tmp file.
    """
    stats_file = tmp_path / "usage-stats.json"
    monkeypatch.setattr("landline.config.USAGE_STATS_FILE", stats_file)
    monkeypatch.setattr("landline.runtime.usage_stats.USAGE_STATS_FILE", stats_file)
    yield stats_file


@pytest.fixture(autouse=True)
def isolate_outbound_spool_dir(tmp_path, monkeypatch):
    """Redirect outbound_spool.SPOOL_DIR to tmp_path for every test.

    LOAD-BEARING: without this, any test hitting `_send_with_retry` (many
    do, via `send_response`) persists real files into the workspace's real
    `cache/telegram-outbound-spool/`. Subsequent integration tests would
    then find those files at startup and try to replay them — real network
    calls or spurious 30–60s stalls per test.
    """
    spool_dir = tmp_path / "telegram-outbound-spool"
    monkeypatch.setattr("landline.config.SPOOL_DIR", spool_dir)
    monkeypatch.setattr("landline.transport.telegram.spool.SPOOL_DIR", spool_dir)
    yield


def pytest_configure(config):
    """Register custom markers used by the daemon test suite."""
    config.addinivalue_line(
        "markers",
        "reactions_network: opt in to landline.transport.telegram.reactions HTTP behaviour "
        "(default autouse fixture disables REACTION_ACKS_ENABLED for the "
        "whole suite to prevent real setMessageReaction POSTs to Telegram)."
    )
    config.addinivalue_line(
        "markers",
        "real_voice_decode: run the real ffmpeg clip step in media/voice.py "
        "(default autouse fixture passes the fetched file straight to the stubbed whisper)."
    )


@pytest.fixture(autouse=True)
def disable_reactions_network(request, monkeypatch):
    """Disable REACTION_ACKS_ENABLED globally so tests can't leak real
    `setMessageReaction` POSTs to api.telegram.org.

    Classifier `_ack_and_record` and dispatcher finalize both early-return
    when the flag is False — no daemon thread, no `urlopen` call.

    Tests exercising the reactions HTTP path (test_reactions.py) opt back in
    with `pytestmark = pytest.mark.reactions_network`.
    """
    if "reactions_network" in request.keywords:
        return
    monkeypatch.setattr("landline.config.REACTION_ACKS_ENABLED", False)


@pytest.fixture()
def tmp_workspace(tmp_path):
    """Create a temporary workspace directory tree mirroring the agent workspace layout."""
    (tmp_path / "cache").mkdir()
    (tmp_path / "cache" / "inject-queue").mkdir()
    (tmp_path / "logs" / "telegram-daemon").mkdir(parents=True)
    (tmp_path / "memory" / "daily").mkdir(parents=True)
    (tmp_path / "briefs_morning").mkdir()
    return tmp_path


@pytest.fixture()
def tmp_state_file(tmp_workspace):
    """Return a Path to a temporary state file inside the tmp workspace."""
    return tmp_workspace / "cache" / "telegram-daemon-state.json"


@pytest.fixture()
def default_state():
    """A clean default state dict matching load_state() defaults."""
    return {
        "session_id": None,
        "last_update_id": 0,
        "turn_count": 0,
        "failed_unlock_attempts": 0,
        "unlock_lockout_until": 0.0,
        "unlock_timestamp": 0.0,
    }


@pytest.fixture()
def persist_state_fn():
    """A mock persist-state callback that records calls."""
    return MagicMock()


@pytest.fixture()
def mock_send_response():
    """Mock for send_response(token, chat_id, text)."""
    return MagicMock()


@pytest.fixture()
def mock_send_typing():
    """Mock for send_typing(token, chat_id)."""
    return MagicMock()


@pytest.fixture()
def mock_run_claude():
    """Mock for run_claude_streaming that returns a default successful result."""
    from landline.claude.dispatch import ClaudeStreamResult

    def _default_run_claude(**kwargs):
        result = ClaudeStreamResult()
        result.session_id = "test-session-id-0000"
        result.streamed_text = "Hello from Claude."
        result.final_result = "Hello from Claude."
        return result

    return MagicMock(side_effect=_default_run_claude)


@pytest.fixture()
def mock_guard_allow_all():
    """Guard function that allows every chat_id."""
    return MagicMock(return_value=True)


@pytest.fixture()
def mock_guard_deny_all():
    """Guard function that denies every chat_id."""
    return MagicMock(return_value=False)


@pytest.fixture()
def mock_reject():
    """Mock for reject_message(token, chat_id)."""
    return MagicMock()


@pytest.fixture()
def no_subprocess():
    """Prevent any real subprocess.run / subprocess.Popen calls."""
    with patch("subprocess.run") as mock_run, \
         patch("subprocess.Popen") as mock_popen:
        mock_run.return_value = MagicMock(
            returncode=0, stdout="", stderr=""
        )
        mock_popen.return_value = MagicMock()
        yield {"run": mock_run, "popen": mock_popen}


@pytest.fixture()
def no_network():
    """Prevent any real urllib network calls."""
    with patch("urllib.request.urlopen") as mock_urlopen:
        mock_response = MagicMock()
        mock_response.read.return_value = b'{"ok":true,"result":[]}'
        mock_response.__enter__ = MagicMock(return_value=mock_response)
        mock_response.__exit__ = MagicMock(return_value=False)
        mock_urlopen.return_value = mock_response
        yield mock_urlopen


def make_telegram_update(
    update_id: int,
    text: str,
    chat_id: str = FAKE_CHAT_ID,
    date: Optional[int] = None,
    has_photo: bool = False,
    is_edit: bool = False,
    from_id: Optional[int] = None,
) -> Dict[str, Any]:
    """Build a synthetic Telegram update dict.

    - ``from_id`` defaults to ``int(chat_id)`` so every synthetic update
      carries a ``from.id`` — the classifier's auth extraction requires it
      after the guard migration from chat.id to from.id (see
      ``landline.runtime.batch_classifier.extract_user_id``). Tests that
      specifically want to exercise the "missing from.id → drop" path pass
      ``from_id=None`` — but ``None`` here is the DEFAULT-fill trigger, so
      such tests should build the dict inline instead.
    - The 1:1 owner-bot invariant (``chat.id == from.id``) is preserved by
      the default; group / multi-user shapes override ``from_id``.
    """
    message: Dict[str, Any] = {
        "message_id": update_id * 10,
        "chat": {"id": int(chat_id)},
        "from": {"id": int(chat_id) if from_id is None else int(from_id)},
        "date": date or int(time.time()),
    }
    if text is not None:
        message["text"] = text
    if has_photo:
        message["photo"] = [{"file_id": "fake", "width": 100, "height": 100}]
    if is_edit:
        message["edit_date"] = int(time.time())
    return {"update_id": update_id, "message": message}


DEFAULT_TEST_STATE: Dict[str, Any] = {
    "session_id": None,
    "last_update_id": 0,
    "turn_count": 0,
    "failed_unlock_attempts": 0,
    "unlock_lockout_until": 0.0,
    "unlock_timestamp": 0.0,
}


def make_quiet_failure_tracker() -> MagicMock:
    """A failure tracker that never gates or alerts."""
    failure_tracker = MagicMock()
    failure_tracker.is_in_backoff.return_value = False
    failure_tracker.consecutive_failure_count = 0
    failure_tracker.should_send_alert_now.return_value = False
    return failure_tracker


def make_telegram_daemon(
    run_claude_fn: Callable[..., Any],
    send_response_fn: Optional[Callable[..., Any]] = None,
    send_typing_fn: Optional[Callable[..., Any]] = None,
    send_html_fn: Optional[Callable[..., Any]] = None,
    guard_fn: Optional[Callable[..., Any]] = None,
    reject_fn: Optional[Callable[..., Any]] = None,
    shutdown_hook: Any = None,
    failure_tracker: Any = None,
    poller_factory: Optional[Callable[..., Any]] = None,
    initial_state: Optional[Dict[str, Any]] = None,
):
    """Build a ``LandlineDaemon`` with ONE real ``TelegramTransport`` wired to mocks.

    State load/save and ``signal.signal`` are patched only during construction;
    tests that want ``save_state`` silent keep patching
    ``landline.orchestrator.daemon.save_state`` themselves.
    """
    from landline.orchestrator import LandlineDaemon
    from landline.transport.telegram.adapter import TelegramTransport

    def transport_factory(context):
        return [TelegramTransport(
            context,
            send_response_fn=send_response_fn or MagicMock(),
            send_typing_fn=send_typing_fn or MagicMock(),
            send_html_fn=send_html_fn or MagicMock(),
            guard_fn=guard_fn or MagicMock(return_value=True),
            reject_fn=reject_fn or MagicMock(),
            poller_factory=poller_factory,
        )]

    state = dict(DEFAULT_TEST_STATE if initial_state is None else initial_state)
    with patch("landline.orchestrator.daemon.load_state", return_value=state), \
         patch("landline.orchestrator.daemon.save_state"), \
         patch("signal.signal"):
        return LandlineDaemon(
            run_claude_fn=run_claude_fn,
            shutdown_hook=shutdown_hook or MagicMock(),
            failure_tracker=failure_tracker or make_quiet_failure_tracker(),
            transport_factory=transport_factory,
            primary_transport="telegram",
        )


def telegram_transport_of(daemon):
    """The daemon's ``TelegramTransport``."""
    return daemon._transports["telegram"]


def process_telegram_updates(daemon, updates: List[Dict[str, Any]]) -> None:
    """Feed raw Telegram updates through the real parser, then one core batch.

    Mirrors one main-loop iteration minus the overflow cap: transport-local
    skips run in ``items_from_updates`` and are committed there.
    """
    items = telegram_transport_of(daemon).items_from_updates(updates)
    daemon._process_item_batch(items)


@pytest.fixture(autouse=True)
def no_retry_backoff(monkeypatch):
    """Batch-retry backoff is real seconds; tests opt back in with their own patch."""
    monkeypatch.setattr("landline.orchestrator.item_isolation.RETRY_BACKOFF_SECONDS", (0.0, 0.0))


@pytest.fixture(autouse=True)
def track_webchat_writers(monkeypatch):
    """Record every web chat writer so ``webchat_helpers.read_events`` can flush queued writes.

    Every ``WebChatSink`` write is queued on a background writer; tests that
    read the log right after a sink call must wait for the queue first.
    """
    from landline.tests import webchat_helpers
    from landline.transport.webchat import background_writer

    real_init = background_writer.OrderedEventWriter.__init__

    def tracking_init(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        webchat_helpers.LIVE_WRITERS.add(self)

    monkeypatch.setattr(background_writer.OrderedEventWriter, "__init__", tracking_init)
    yield
    for writer in list(webchat_helpers.LIVE_WRITERS):
        writer.stop()
    webchat_helpers.LIVE_WRITERS.clear()


@pytest.fixture(autouse=True)
def no_quarantine_imessage(monkeypatch):
    """Core and web chat health alerts are real iMessages; tests record them instead."""
    sent = []
    record = lambda subject, body: sent.append((subject, body)) or True  # noqa: E731
    monkeypatch.setattr("landline.orchestrator.item_isolation.send_health_alert", record)
    monkeypatch.setattr("landline.transport.webchat.output_lifecycle.send_health_alert", record)
    yield sent


class _OsascriptGuardedSubprocess:
    """Stand-in for ``subprocess`` inside ``landline.runtime.notifications``.

    A test that patched ``subprocess.run`` (to inspect the argv) still gets its
    mock: the current ``subprocess.run`` is looked up per call. Only a call that
    would reach the REAL ``subprocess.run`` with ``osascript`` is blocked and
    recorded, so no test can ever send a real iMessage.
    """

    def __init__(self, real_module, real_run, blocked):
        self._real_module = real_module
        self._real_run = real_run
        self.blocked = blocked

    def __getattr__(self, name):
        return getattr(self._real_module, name)

    def run(self, argv, *args, **kwargs):
        current_run = self._real_module.run
        if current_run is self._real_run and argv and str(argv[0]).endswith("osascript"):
            self.blocked.append(list(argv))
            return self._real_module.CompletedProcess(argv, 0, b"", b"")
        return current_run(argv, *args, **kwargs)


@pytest.fixture(autouse=True)
def no_real_imessage(monkeypatch):
    """r5 n43: every test runs with real osascript sends blocked (recorded instead)."""
    import subprocess as real_subprocess
    from landline.runtime import notifications
    blocked: List[List[str]] = []
    guard = _OsascriptGuardedSubprocess(real_subprocess, real_subprocess.run, blocked)
    monkeypatch.setattr(notifications, "subprocess", guard)
    yield blocked
    notifications._wait_for_pending_alerts(timeout=2.0)


@pytest.fixture(autouse=True)
def passthrough_voice_decode(request, monkeypatch):
    """Voice tests stub whisper with fake audio bytes, so the ffmpeg clip step is a passthrough by default.

    ``@pytest.mark.real_voice_decode`` keeps the real step (``test_r1_voice_bounds.py``).
    """
    if request.node.get_closest_marker("real_voice_decode"):
        yield
        return
    from contextlib import contextmanager
    from landline.media import voice, voice_decode

    @contextmanager
    def passthrough(audio_path, max_seconds, timeout_seconds, pause_flag=None):
        yield voice_decode.BoundedVoiceClip(ok=True, wav_path=Path(audio_path), decoded_seconds=None,
                                            elapsed_seconds=0.0, error=None)

    monkeypatch.setattr(voice, "bounded_voice_clip", passthrough)
    yield
