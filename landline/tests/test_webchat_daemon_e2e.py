"""End to end: the real daemon loop with a real ``WebChatTransport`` on a tmp chat dir.

The Claude subprocess is a Popen-shaped fake behind the REAL
``run_claude_streaming`` + ``StreamPump`` + ``StreamSender``, so turn
boundaries travel the production path (pump marker -> sender queue ->
``WebChatSink.turn_boundary`` -> ``events.jsonl``).

Also proves a web chat whose dir is not private stays inert while another
transport (a fake standing in for Telegram) keeps serving the owner.
"""

import contextlib
import itertools
import json
import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from landline.config import UNLOCKED_REPLY
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE, make_quiet_failure_tracker
from landline.tests.fake_transport import FakeTransport, make_item
from landline.tests.test_golden_telegram_wire import (
    FAKE_CLAUDE_BINARY,
    GOLDEN_SESSION_ID,
    UNUSED_PID,
    EmptyStream,
    FakeClaudeStdin,
    LineQueueStream,
    write_golden_session_transcript,
)
from landline.tests.webchat_helpers import make_chat_dir, read_events, write_spool_file
from landline.transport.base import TransportContext
from landline.transport.webchat.transport import WebChatTransport

WEB_REPLY_TEXT = "Web reply: the **build** is green."
WAIT_SECONDS = 20.0


class ScriptedClaudeProcess:
    """Answers each stdin user turn with init, one assistant text, result."""

    def __init__(self) -> None:
        self.pid = UNUSED_PID
        self.returncode: Optional[int] = None
        self.exited = threading.Event()
        self.stdout = LineQueueStream()
        self.stderr = EmptyStream()
        self.stdin = FakeClaudeStdin(self.on_stdin_line)
        self.user_turns: List[str] = []

    def on_stdin_line(self, line: str) -> None:
        payload = json.loads(line)
        if payload.get("type") != "user":
            return
        self.user_turns.append(line)
        for event in (
            {"type": "system", "subtype": "init", "session_id": GOLDEN_SESSION_ID},
            {"type": "assistant", "parent_tool_use_id": None, "message": {
                "id": "msg_%d" % len(self.user_turns),
                "content": [{"type": "text", "text": WEB_REPLY_TEXT}]}},
            {"type": "result", "subtype": "success", "is_error": False,
             "result": WEB_REPLY_TEXT, "session_id": GOLDEN_SESSION_ID,
             "num_turns": 1, "duration_ms": 10},
        ):
            self.stdout.put_line(json.dumps(event) + "\n")

    def poll(self) -> Optional[int]:
        return self.returncode

    def wait(self, timeout: Optional[float] = None) -> int:
        if not self.exited.wait(timeout):
            raise subprocess.TimeoutExpired(FAKE_CLAUDE_BINARY, timeout)
        return self.returncode  # type: ignore[return-value]

    def exit_with(self, code: int) -> None:
        if self.returncode is None:
            self.returncode = code
            self.stdout.close()
            self.exited.set()

    def terminate(self) -> None:
        self.exit_with(-15)

    def kill(self) -> None:
        self.exit_with(-9)

    def send_signal(self, signal_number: int) -> None:
        self.exit_with(-signal_number)


def wait_until(predicate, what: str) -> None:
    deadline = time.time() + WAIT_SECONDS
    while not predicate():
        if time.time() > deadline:
            raise AssertionError("timed out waiting for " + what)
        time.sleep(0.02)


@pytest.fixture
def web_daemon(tmp_path):
    """(daemon, chat_dir, processes, request_pause_mock) with the real run loop on a thread."""
    from landline import claude as claude_facade
    from landline.claude import ClaudeStreamShutdownHook, run_claude_streaming
    from landline.orchestrator import LandlineDaemon

    chat_dir = make_chat_dir(tmp_path)
    inject_dir = tmp_path / "inject-queue"
    inject_dir.mkdir()
    project_dir = tmp_path / "cc-project"
    project_dir.mkdir()
    write_golden_session_transcript(project_dir / (GOLDEN_SESSION_ID + ".jsonl"))
    processes: List[ScriptedClaudeProcess] = []

    def fake_popen(args: Any, *popen_args: Any, **popen_kwargs: Any) -> ScriptedClaudeProcess:
        process = ScriptedClaudeProcess()
        if str(args[0]) != FAKE_CLAUDE_BINARY:
            process.exit_with(0)
        else:
            processes.append(process)
        return process

    with contextlib.ExitStack() as stack:
        for target, value in (
            ("landline.runtime.state.STATE_FILE", tmp_path / "daemon-state.json"),
            ("landline.runtime.state.PROJECT_DIR", project_dir),
            ("landline.orchestrator.batch.INJECT_QUEUE_DIR", inject_dir),
            ("landline.orchestrator.restart.WORKSPACE", tmp_path),
            ("landline.orchestrator.daemon.STARTUP_DELAY", 0),
            ("landline.orchestrator.daemon.WAKE_WAIT_SECONDS", 0.05),
            ("landline.claude.persistent.CLAUDE", FAKE_CLAUDE_BINARY),
        ):
            stack.enter_context(patch(target, value))
        stack.enter_context(patch("subprocess.Popen", fake_popen))
        stack.enter_context(patch("subprocess.run", return_value=subprocess.CompletedProcess(
            [], 0, stdout="", stderr="")))

        def transport_factory(context: TransportContext):
            return [WebChatTransport(context, chat_dir=chat_dir, poll_ms=50)]

        with patch("signal.signal"):
            daemon = LandlineDaemon(
                run_claude_fn=run_claude_streaming,
                shutdown_hook=ClaudeStreamShutdownHook(),
                failure_tracker=make_quiet_failure_tracker(),
                transport_factory=transport_factory,
                primary_transport="webchat",
            )
        request_pause = MagicMock(wraps=daemon._request_pause)
        daemon._request_pause = request_pause
        run_thread = threading.Thread(target=daemon.run, daemon=True)

        def stop() -> None:
            daemon._shutdown(15, None)
            run_thread.join(timeout=10)
            claude_facade._close_all_senders(timeout=2.0)
            for process in processes:
                process.kill()

        stack.callback(stop)
        run_thread.start()
        yield daemon, chat_dir, processes, request_pause


def spool_names(chat_dir: Path) -> List[str]:
    return [name for name in os.listdir(str(chat_dir / "inbound")) if not name.startswith(".")
            and name != "rejected"]


def test_unlock_text_and_pause_round_trip(web_daemon, tmp_path):
    daemon, chat_dir, processes, request_pause = web_daemon

    # 0. Lock state: the transport published "locked" at start (from the core hook).
    wait_until(lambda: any((e.get("meta") or {}).get("lock") == "locked"
                           for e in read_events(chat_dir)), "locked notice")

    # 1. Unlock: the passphrase reaches the lock manager and never any file.
    write_spool_file(chat_dir, "unlock0001", kind="unlock", text=FAKE_UNLOCK_PASSPHRASE,
                     epoch_ms=1797800000001)
    wait_until(lambda: not daemon._lock_manager.is_locked, "unlock")
    wait_until(lambda: spool_names(chat_dir) == [], "unlock file commit")
    unlocked_at = time.monotonic()
    unlocked = [event for event in read_events(chat_dir) if event["type"] == "bubble_final"]
    assert unlocked[-1]["body"] == UNLOCKED_REPLY
    assert "meta" not in unlocked[-1]   # r1 S3: text never carries lock state
    # The core's lock state reaches the log through the transport's publish, promptly.
    wait_until(lambda: any((e.get("meta") or {}).get("lock") == "unlocked"
                           for e in read_events(chat_dir)), "unlocked notice")
    assert time.monotonic() - unlocked_at < 1.5
    time.sleep(1.2)  # past the 1 s lock-check limit: the poll must not repeat "unlocked"
    lock_events = [e["meta"]["lock"] for e in read_events(chat_dir) if "lock" in (e.get("meta") or {})]
    assert lock_events == ["locked", "unlocked"]

    # 2. Text: turn_start, bubble_final, turn_end in order; the file is committed.
    write_spool_file(chat_dir, "textmsg001", text="How is the build?", epoch_ms=1797800000002,
                     payload_overrides={"user_msg_seq": None})
    wait_until(lambda: "turn_end" in [e["type"] for e in read_events(chat_dir)], "turn_end")
    wait_until(lambda: spool_names(chat_dir) == [], "text file commit")
    events = read_events(chat_dir)
    turn_events = [event for event in events if event["type"] in ("turn_start", "bubble_final", "turn_end")
                   and event.get("turn_id")]
    assert [event["type"] for event in turn_events] == ["turn_start", "bubble_final", "turn_end"]
    assert len({event["turn_id"] for event in turn_events}) == 1
    assert turn_events[1]["body"] == WEB_REPLY_TEXT
    acks = [event["meta"] for event in events if event["type"] == "ack"]
    assert {"client_msg_ids": ["textmsg001"], "state": "received"} in acks
    wait_until(lambda: {"client_msg_ids": ["textmsg001"], "state": "done"} in
               [e["meta"] for e in read_events(chat_dir) if e["type"] == "ack"], "done ack")
    assert len(processes) == 1 and "How is the build?" in processes[0].user_turns[0]
    # The session is told which transport the owner wrote from.
    assert "[via web]" in processes[0].user_turns[0]

    # 3. Pause: request_pause fires for the file; idle, so "(Nothing to pause.)".
    write_spool_file(chat_dir, "pausemsg01", kind="pause", epoch_ms=1797800000003)
    wait_until(lambda: request_pause.call_count >= 1, "request_pause")
    wait_until(lambda: spool_names(chat_dir) == [], "pause file commit")
    assert request_pause.call_args_list[0].args == ("webchat",)
    assert request_pause.call_count == 1

    # The passphrase is in no file anywhere under the test's tmp dir.
    for path in tmp_path.rglob("*"):
        if path.is_file() and not path.is_symlink():
            assert FAKE_UNLOCK_PASSPHRASE.encode("utf-8") not in path.read_bytes(), str(path)


def test_private_dir_failure_keeps_webchat_inert_and_telegram_working(tmp_path):
    from landline.orchestrator import LandlineDaemon

    chat_dir = tmp_path / "chat"
    chat_dir.mkdir()
    os.chmod(str(chat_dir), 0o755)
    fake_telegram = FakeTransport(name="telegram", owner="owner-chat")
    holder = {}

    def transport_factory(context: TransportContext):
        holder["web"] = WebChatTransport(context, chat_dir=chat_dir, poll_ms=50)
        return [fake_telegram, holder["web"]]

    run_claude = MagicMock(return_value=None)

    def successful_turn(**kwargs):
        from landline.claude.dispatch import ClaudeStreamResult
        result = ClaudeStreamResult()
        result.session_id = "fake-session"
        result.streamed_text = result.final_result = "ok"
        return result

    run_claude.side_effect = successful_turn
    with contextlib.ExitStack() as stack:
        for target, kwargs in (
            ("landline.orchestrator.daemon.load_state", {"return_value": {"last_update_id": 0}}),
            ("landline.orchestrator.daemon.save_state", {}),
            ("landline.orchestrator.batch.drain_inject_queue", {"return_value": ("", [])}),
            ("landline.claude.dispatch.save_state", {}),
            ("landline.claude.dispatch.get_context_percent", {"return_value": None}),
            ("landline.claude.dispatch.read_recent_conversation_history", {"return_value": ""}),
            ("landline.orchestrator.daemon.STARTUP_DELAY", {"new": 0}),
            ("landline.orchestrator.daemon.sweep_media_caches", {}),
            ("landline.orchestrator.daemon.MediaCacheSweeper", {}),
            ("landline.orchestrator.restart.WORKSPACE", {"new": tmp_path}),
            ("signal.signal", {}),
        ):
            stack.enter_context(patch(target, **kwargs))
        daemon = LandlineDaemon(
            run_claude_fn=run_claude, shutdown_hook=MagicMock(),
            failure_tracker=make_quiet_failure_tracker(),
            transport_factory=transport_factory, primary_transport="telegram",
        )
        daemon._lock_manager._lock_state = "unlocked"
        daemon._lock_manager._state["unlock_timestamp"] = time.time()
        run_thread = threading.Thread(target=daemon.run, daemon=True)
        run_thread.start()
        try:
            wait_until(lambda: fake_telegram.started, "transports started")
            assert holder["web"].is_inert
            fake_telegram.deliver(make_item(1, text="still here", conversation_id="owner-chat",
                                            transport_name="telegram"))
            wait_until(lambda: fake_telegram.committed_ids() == ["1"], "telegram commit")
        finally:
            daemon._shutdown(15, None)
            run_thread.join(timeout=10)
    assert "still here" in run_claude.call_args.kwargs["message"]
    assert not (chat_dir / "inbound").exists()
    assert "web chat is inert" in (tmp_path / "daemon.log").read_text()
