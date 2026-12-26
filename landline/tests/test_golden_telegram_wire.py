"""Golden wire test: recorded Telegram inbound updates -> exact outbound Telegram API calls.

Acceptance oracle for the transport refactor. A scripted sequence of inbound
Telegram updates runs through the WHOLE daemon (main loop, classifier, lock,
commands, media handlers, real ``run_claude_streaming`` + ``StreamPump`` +
``StreamSender``, real ``send_response`` / ``send_typing`` / reactions) and
every outbound HTTP call is captured at the lowest network primitive
(``urllib.request.urlopen`` and ``http.client.HTTPSConnection``). The recording
must match ``golden/telegram_wire_v1.json`` exactly.

Modes:
    default                    compare live recording to the golden JSON; fail with a per-step diff.
    LANDLINE_GOLDEN_RECORD=1   rewrite the golden JSON from the live recording.

Re-pointing contract (read this before touching the file after the refactor):
    - ``build_daemon_under_test`` and ``feed_updates`` (the first section below)
      are the ONLY code that may change when messaging moves behind the
      transport interface. They hold every reference to daemon internals.
    - Everything else (wire recorder, fake Claude subprocess, scenario, golden
      comparison) only touches stdlib seams (``urllib``, ``http.client``,
      ``subprocess``) and must stay as is. Re-recording the golden to make the
      refactor pass defeats the test.

What is recorded, per scenario step:
    - ``calls``: every non-reaction API call in order: ``{"method", "body"}``.
      ``body`` is the decoded JSON payload (dict, so key order is irrelevant);
      file downloads appear as ``file_download:<path>`` with a null body.
    - ``reactions``: ``setMessageReaction`` calls in order. They run on their
      own FIFO worker thread, so their interleaving with ``calls`` is not
      deterministic; the order WITHIN each list is.
    - The bot token is replaced by ``<BOT_TOKEN>``. ``getUpdates`` is never
      recorded (it is the inbound feed; the fake poller bypasses it anyway).

Determinism, and how each source of jitter is frozen:
    - Typing: each turn sends one typing call from the dispatcher and one from
      the streaming typing loop, which races a fast turn's end. The fake Claude
      holds its stdout until that second ``sendChatAction`` reaches the wire.
    - Batching: a fake poller hands each step to the main loop as one atomic
      batch (a real poller can split a burst across two drains).
    - Async tails (sender deadline flushes <=0.5 s, reaction worker): each step
      ends only once the main loop is idle, queues are drained, and the wire
      has been quiet for ``WIRE_QUIET_SECONDS``.
    - Clock: update dates are fixed; ``/context`` session age is ~2 days so its
      ``2d 3h`` rendering has ~30 min of slack; ``/status`` subprocesses
      (launchctl, git) return empty output.
    - StreamSender coalescing windows are NOT patched: the fake emits a turn in
      one burst, so only a >0.3 s stall mid-burst could split a status batch.
"""

import contextlib
import datetime
import difflib
import http.client
import io
import itertools
import json
import os
import queue
import subprocess
import threading
import time
import types
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest.mock import patch

import pytest

from landline.tests.conftest import FAKE_BOT_TOKEN, FAKE_CHAT_ID, FAKE_UNLOCK_PASSPHRASE

# Reactions are enabled for this run (conftest disables them unless opted in).
pytestmark = pytest.mark.reactions_network

GOLDEN_PATH = Path(__file__).parent / "golden" / "telegram_wire_v1.json"
RECORD_ENV_VAR = "LANDLINE_GOLDEN_RECORD"
BOT_TOKEN_PLACEHOLDER = "<BOT_TOKEN>"
FAKE_CLAUDE_BINARY = "/nonexistent/golden-wire/claude"
GOLDEN_SESSION_ID = "golden-session-0001"
# Context fixture: 420k of the 1M window -> 42%, which crosses the 30% heads-up.
GOLDEN_CONTEXT_INPUT_TOKENS = 420000
# Session start this far in the past renders as "2d 3h" with ~30 min of slack.
GOLDEN_SESSION_AGE_SECONDS = 2 * 86400 + 3 * 3600 + 30 * 60
# Must exceed the StreamSender text window (0.5 s) so deadline flushes land in their step.
WIRE_QUIET_SECONDS = 1.0
STEP_TIMEOUT_SECONDS = 60.0
FILE_DOWNLOAD_BYTES = b"golden wire bytes\n"
UNUSED_PID = 999999  # above macOS's pid ceiling: os.kill on it fails with ESRCH


# ============================================================================
# THE ONLY CODE THAT MAY CHANGE WHEN THE REFACTOR LANDS.
# build_daemon_under_test: construct + start the daemon with the real send stack.
# feed_updates: hand one batch of inbound updates to it and wait until idle.
# ============================================================================


def build_daemon_under_test(stack: contextlib.ExitStack, tmp_path: Path, with_web_mirror: bool = False) -> Any:
    """Start the real daemon main loop on a thread, fed by a deterministic fake poller.

    Returns a harness namespace that ``feed_updates`` understands. All
    teardown is registered on ``stack`` (it must already hold the wire and
    subprocess patches, so teardown runs while they are still active).

    ``with_web_mirror`` also runs the web chat on ``tmp_path / "chat"`` with the
    Telegram mirror on (``test_golden_telegram_wire_mirror.py``): the Telegram
    wire must stay byte-identical.
    """
    from landline import claude as claude_facade
    from landline import config
    from landline.claude import ClaudeStreamShutdownHook, run_claude_streaming
    from landline.claude.failure_tracker import ClaudeFailureTracker
    from landline.orchestrator import LandlineDaemon
    from landline.transport.registry import build_transports

    inject_dir = tmp_path / "inject-queue"
    inject_dir.mkdir()
    cc_project_dir = tmp_path / "cc-project"
    cc_project_dir.mkdir()
    write_golden_session_transcript(cc_project_dir / (GOLDEN_SESSION_ID + ".jsonl"))

    poller_holder: Dict[str, "AtomicBatchPoller"] = {}

    def make_poller(**kwargs: Any) -> "AtomicBatchPoller":
        poller = AtomicBatchPoller(on_update_queued=kwargs.get("on_update_queued"))
        poller_holder["poller"] = poller
        return poller

    for target, value in (
        ("landline.config.REACTION_ACKS_ENABLED", True),
        ("landline.runtime.state.STATE_FILE", tmp_path / "daemon-state.json"),
        ("landline.runtime.state.PROJECT_DIR", cc_project_dir),
        ("landline.orchestrator.batch.INJECT_QUEUE_DIR", inject_dir),
        ("landline.orchestrator.restart.WORKSPACE", tmp_path),
        ("landline.orchestrator.daemon.STARTUP_DELAY", 0),
        # The fake poller wakes before it queues; a short idle wait keeps steps fast.
        ("landline.orchestrator.daemon.WAKE_WAIT_SECONDS", 0.02),
        ("landline.transport.telegram.adapter.BackgroundPoller", make_poller),
        ("landline.claude.persistent.CLAUDE", FAKE_CLAUDE_BINARY),
    ):
        stack.enter_context(patch(target, value))

    transport_names = ["telegram"]
    if with_web_mirror:
        from landline.tests.webchat_helpers import make_chat_dir
        stack.enter_context(patch("landline.config.WEBCHAT_STATE_DIR", make_chat_dir(tmp_path)))
        transport_names = ["telegram", "webchat"]

    with patch("signal.signal"):  # keep pytest's own SIGINT handler
        daemon = LandlineDaemon(
            run_claude_fn=run_claude_streaming,
            shutdown_hook=ClaudeStreamShutdownHook(),
            failure_tracker=ClaudeFailureTracker(),
            transport_factory=lambda context: build_transports(transport_names, context,
                                                               mirror_telegram=with_web_mirror),
            primary_transport="telegram",
        )
    run_thread = threading.Thread(target=daemon.run, name="golden-daemon-run", daemon=True)

    def stop_daemon() -> None:
        daemon.running = False
        daemon._dispatcher.running = False
        run_thread.join(timeout=10)
        claude_facade._close_all_senders(timeout=2.0)
        from landline.transport.telegram import reactions
        reactions._wait_for_queue_idle(timeout=5.0)

    stack.callback(stop_daemon)
    run_thread.start()
    deadline = time.time() + 10
    while "poller" not in poller_holder or not poller_holder["poller"].started:
        if time.time() > deadline:
            raise AssertionError("daemon main loop never started its poller")
        time.sleep(0.01)
    assert config.REACTION_ACKS_ENABLED is True
    return types.SimpleNamespace(daemon=daemon, poller=poller_holder["poller"])


def feed_updates(harness: Any, updates: List[Dict[str, Any]]) -> None:
    """Deliver ``updates`` as one poller batch and block until the daemon is idle again."""
    from landline import claude as claude_facade
    from landline.transport.telegram import reactions

    harness.poller.deliver_and_wait(updates, timeout=STEP_TIMEOUT_SECONDS)
    if not reactions._wait_for_queue_idle(timeout=STEP_TIMEOUT_SECONDS):
        raise AssertionError("reaction worker did not drain")
    deadline = time.time() + STEP_TIMEOUT_SECONDS
    while any(not sender.q.empty() for sender in list(claude_facade._senders.values())):
        if time.time() > deadline:
            raise AssertionError("a StreamSender queue did not drain")
        time.sleep(0.01)


class AtomicBatchPoller:
    """Stand-in for ``BackgroundPoller``: each delivery is exactly one ``drain()`` batch.

    - Calls ``on_update_queued`` per update, like the real poller thread, so
      ``/pause`` sets the pause flag before the batch is processed.
    - ``deliver_and_wait`` returns once the main loop has come back for its
      next drain, i.e. the whole batch (Claude turn included) has run.
    """

    def __init__(self, on_update_queued: Optional[Callable[[Dict], None]]) -> None:
        self.on_update_queued = on_update_queued
        self.started = False
        self.batches: "queue.Queue[List[Dict]]" = queue.Queue()
        self.condition = threading.Condition()
        self.drain_call_count = 0
        self.drain_call_count_at_handoff: Optional[int] = None

    def start(self) -> None:
        self.started = True

    def stop(self, join_timeout: Optional[float] = None) -> None:
        self.started = False

    def signal_stop(self) -> None:
        self.started = False

    def has_pending(self) -> bool:
        return False

    def last_successful_poll(self) -> float:
        return time.time()

    def advance_processed_cursor(self, update_id: int) -> None:
        pass

    def discard_queued_ids(self, update_ids: Any) -> None:
        pass

    def snapshot_dedup_ids(self) -> List[int]:
        return []

    def load_dedup_ids(self, ids: Any) -> None:
        pass

    def preload_queue(self, updates: Any) -> int:
        return 0

    def callback_error_info(self) -> Dict[str, Any]:
        return {"count": 0, "last_at": None}

    def drain(self, block_timeout_seconds: float = 0) -> List[Dict]:
        with self.condition:
            self.drain_call_count += 1
            self.condition.notify_all()
        try:
            batch = self.batches.get(timeout=max(block_timeout_seconds, 0.001))
        except queue.Empty:
            return []
        with self.condition:
            self.drain_call_count_at_handoff = self.drain_call_count
        return list(batch)

    def deliver_and_wait(self, updates: List[Dict], timeout: float) -> None:
        if self.on_update_queued is not None:
            for update in updates:
                self.on_update_queued(update)
        with self.condition:
            self.drain_call_count_at_handoff = None
        self.batches.put(list(updates))
        deadline = time.time() + timeout
        with self.condition:
            while (
                self.drain_call_count_at_handoff is None
                or self.drain_call_count <= self.drain_call_count_at_handoff
            ):
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise AssertionError("daemon main loop did not finish the batch")
                self.condition.wait(remaining)


# ============================================================================
# Wire recorder: stdlib network seams only.
# ============================================================================


def decode_request_body(raw_body: Any) -> Any:
    """Decode a request body into a comparable value (dict for JSON / form, else text)."""
    if raw_body is None:
        return None
    text = raw_body.decode("utf-8") if isinstance(raw_body, bytes) else str(raw_body)
    try:
        return json.loads(text)
    except ValueError:
        pass
    form = urllib.parse.parse_qs(text, keep_blank_values=True)
    if form:
        return {key: values[0] if len(values) == 1 else values for key, values in form.items()}
    return {"raw_body": text}


def scrub_bot_token(value: Any) -> Any:
    """Replace the bot token anywhere inside ``value`` with the placeholder."""
    return json.loads(json.dumps(value, ensure_ascii=False).replace(FAKE_BOT_TOKEN, BOT_TOKEN_PLACEHOLDER))


class FakeHTTPResponse:
    """Minimal urlopen / HTTPResponse stand-in: readable in chunks, usable as a context manager."""

    def __init__(self, payload: bytes) -> None:
        self.buffer = io.BytesIO(payload)
        self.status = 200

    def read(self, size: int = -1) -> bytes:
        return self.buffer.read(size)

    def getcode(self) -> int:
        return self.status

    def close(self) -> None:
        pass

    def __enter__(self) -> "FakeHTTPResponse":
        return self

    def __exit__(self, *exc_info: Any) -> bool:
        return False


class TelegramWireRecorder:
    """Answers every Telegram HTTP call with a canned success and records it per step."""

    def __init__(self) -> None:
        self.condition = threading.Condition()
        self.steps: List[Dict[str, Any]] = []
        self.typing_call_count = 0
        self.last_call_at = time.monotonic()
        self.unexpected_hosts: List[str] = []

    def begin_step(self, step_name: str) -> None:
        with self.condition:
            self.steps.append({"step": step_name, "calls": [], "reactions": []})

    def handle_request(self, url: str, raw_body: Any) -> bytes:
        """Record one request and return the canned response bytes."""
        split_url = urllib.parse.urlsplit(url)
        if split_url.hostname != "api.telegram.org":
            with self.condition:
                self.unexpected_hosts.append(str(split_url.hostname))
            raise AssertionError("unexpected network call to %s" % split_url.hostname)
        file_prefix = "/file/bot%s/" % FAKE_BOT_TOKEN
        if split_url.path.startswith(file_prefix):
            self.record("file_download:" + split_url.path[len(file_prefix):], None)
            return FILE_DOWNLOAD_BYTES
        method = split_url.path.rsplit("/", 1)[-1]
        body = decode_request_body(raw_body)
        if method == "getUpdates":
            time.sleep(0.05)
            return b'{"ok": true, "result": []}'
        self.record(method, body)
        if method == "getFile":
            file_id = (body or {}).get("file_id", "")
            result: Any = {
                "file_id": file_id,
                "file_unique_id": "unique-" + file_id,
                "file_size": len(FILE_DOWNLOAD_BYTES),
                "file_path": "downloads/" + file_id,
            }
        elif method == "sendMessage":
            result = {"message_id": 1}
        else:
            result = True
        return json.dumps({"ok": True, "result": result}).encode("utf-8")

    def record(self, method: str, body: Any) -> None:
        entry = scrub_bot_token({"method": method, "body": body})
        with self.condition:
            if not self.steps:
                self.steps.append({"step": "before_first_step", "calls": [], "reactions": []})
            bucket = "reactions" if method == "setMessageReaction" else "calls"
            self.steps[-1][bucket].append(entry)
            if method == "sendChatAction":
                self.typing_call_count += 1
            self.last_call_at = time.monotonic()
            self.condition.notify_all()

    def wait_for_typing_count(self, minimum_count: int, timeout: float) -> None:
        deadline = time.time() + timeout
        with self.condition:
            while self.typing_call_count < minimum_count:
                remaining = deadline - time.time()
                if remaining <= 0:
                    return  # emit anyway; the missing typing call then shows in the diff
                self.condition.wait(remaining)

    def wait_for_quiet(self, quiet_seconds: float, timeout: float) -> None:
        deadline = time.time() + timeout
        while True:
            with self.condition:
                idle_for = time.monotonic() - self.last_call_at
            if idle_for >= quiet_seconds:
                return
            if time.time() > deadline:
                raise AssertionError("wire never went quiet")
            time.sleep(max(0.01, quiet_seconds - idle_for))

    def urlopen(self, request: Any, data: Any = None, timeout: Any = None, **kwargs: Any) -> FakeHTTPResponse:
        if isinstance(request, urllib.request.Request):
            return FakeHTTPResponse(self.handle_request(request.full_url, request.data))
        return FakeHTTPResponse(self.handle_request(str(request), data))

    def https_connection_class(self) -> type:
        recorder = self

        class FakeHTTPSConnection:
            """Pooled-connection stand-in: one recorded request per request()/getresponse() pair."""

            def __init__(self, host: str, *args: Any, **kwargs: Any) -> None:
                self.host = host
                self.pending_payload = b""

            def request(self, method: str, url: str, body: Any = None, headers: Any = None, **kwargs: Any) -> None:
                self.pending_payload = recorder.handle_request("https://%s%s" % (self.host, url), body)

            def getresponse(self) -> FakeHTTPResponse:
                return FakeHTTPResponse(self.pending_payload)

            def close(self) -> None:
                pass

        return FakeHTTPSConnection


# ============================================================================
# Fake Claude subprocess: the real PersistentClaude spawns this via subprocess.Popen.
# ============================================================================


def scripted_turn_events(turn_number: int) -> List[Dict[str, Any]]:
    """One stream-json turn: init, Bash, skill Read, 3 identical Bash (collapse), Agent, text, result."""
    reply_text = (
        "Reply %d: the **build** is green.\n\n- `make test` passed\n- notes are in the _changelog_"
        % turn_number
    )

    def tool_use(index: int, name: str, tool_input: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "type": "assistant",
            "parent_tool_use_id": None,
            "message": {
                "id": "msg_%d_%d" % (turn_number, index),
                "content": [{"type": "tool_use", "id": "toolu_%d_%d" % (turn_number, index),
                             "name": name, "input": tool_input}],
            },
        }

    return [
        {"type": "system", "subtype": "init", "session_id": GOLDEN_SESSION_ID},
        tool_use(1, "Bash", {"command": "git status --short"}),
        {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "toolu_%d_1" % turn_number, "content": "ok"}]}},
        tool_use(2, "Read", {"file_path": "/opt/agent/skills/weather-lookup/SKILL.md"}),
        tool_use(3, "Bash", {"command": "sleep 1"}),
        tool_use(4, "Bash", {"command": "sleep 1"}),
        tool_use(5, "Bash", {"command": "sleep 1"}),
        tool_use(6, "Agent", {"description": "Survey the release notes", "prompt": "Summarize."}),
        {"type": "assistant", "parent_tool_use_id": None, "message": {
            "id": "msg_%d_7" % turn_number, "content": [{"type": "text", "text": reply_text}]}},
        {"type": "result", "subtype": "success", "is_error": False, "result": reply_text,
         "session_id": GOLDEN_SESSION_ID, "num_turns": 4, "duration_ms": 1200,
         "total_cost_usd": 0.0125,
         "usage": {"input_tokens": 1000, "output_tokens": 200,
                   "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}},
    ]


class LineQueueStream:
    """Blocking line iterator for the fake process's stdout; close() ends iteration."""

    END_OF_STREAM = object()

    def __init__(self) -> None:
        self.lines: "queue.Queue[Any]" = queue.Queue()

    def put_line(self, line: str) -> None:
        self.lines.put(line)

    def close(self) -> None:
        self.lines.put(self.END_OF_STREAM)

    def __iter__(self) -> "LineQueueStream":
        return self

    def __next__(self) -> str:
        item = self.lines.get()
        if item is self.END_OF_STREAM:
            self.lines.put(item)  # stay closed for any later reader
            raise StopIteration
        return item


class FakeClaudeStdin:
    """Collects NDJSON written by PersistentClaude and reports each complete line."""

    def __init__(self, on_line: Callable[[str], None]) -> None:
        self.on_line = on_line
        self.partial = ""

    def write(self, text: str) -> int:
        self.partial += text
        while "\n" in self.partial:
            line, self.partial = self.partial.split("\n", 1)
            if line.strip():
                self.on_line(line)
        return len(text)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


class EmptyStream:
    """Stderr stand-in: iterates nothing, closes cleanly."""

    def __iter__(self) -> Any:
        return iter(())

    def close(self) -> None:
        pass


class FakeClaudeProcess:
    """Popen-shaped Claude: answers each stdin user turn with ``scripted_turn_events``."""

    def __init__(self, recorder: TelegramWireRecorder, turn_counter: Any) -> None:
        self.recorder = recorder
        self.turn_counter = turn_counter
        self.pid = UNUSED_PID
        self.returncode: Optional[int] = None
        self.exited = threading.Event()
        self.stdout = LineQueueStream()
        self.stderr = EmptyStream()
        self.stdin = FakeClaudeStdin(self.on_stdin_line)

    def on_stdin_line(self, line: str) -> None:
        if json.loads(line).get("type") != "user":
            return
        turn_number = next(self.turn_counter)
        typing_baseline = self.recorder.typing_call_count
        threading.Thread(target=self.emit_turn, args=(turn_number, typing_baseline), daemon=True).start()

    def emit_turn(self, turn_number: int, typing_baseline: int) -> None:
        # Hold output until the streaming typing loop's first call is on the wire.
        self.recorder.wait_for_typing_count(typing_baseline + 1, timeout=10.0)
        for event in scripted_turn_events(turn_number):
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


class FakeSubprocessLayer:
    """Replaces subprocess.Popen / subprocess.run: Claude gets the fake, nothing else may spawn."""

    def __init__(self, recorder: TelegramWireRecorder) -> None:
        self.recorder = recorder
        self.turn_counter = itertools.count(1)
        self.claude_processes: List[FakeClaudeProcess] = []
        self.unexpected_popen_programs: List[str] = []

    def popen(self, args: Any, *popen_args: Any, **popen_kwargs: Any) -> Any:
        program = str(args[0]) if isinstance(args, (list, tuple)) else str(args)
        if program == FAKE_CLAUDE_BINARY:
            process = FakeClaudeProcess(self.recorder, self.turn_counter)
            self.claude_processes.append(process)
            return process
        self.unexpected_popen_programs.append(os.path.basename(program))
        inert_process = FakeClaudeProcess(self.recorder, self.turn_counter)
        inert_process.exit_with(0)
        return inert_process

    def run(self, args: Any, *run_args: Any, **run_kwargs: Any) -> subprocess.CompletedProcess:
        # /status shells out to launchctl and git; empty output keeps it machine-independent.
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    def kill_all(self) -> None:
        for process in self.claude_processes:
            process.kill()


def write_golden_session_transcript(transcript_path: Path) -> None:
    """Fake Claude Code session JSONL: fixed context usage and a ~2-day-old start."""
    started_at = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(
        seconds=GOLDEN_SESSION_AGE_SECONDS)
    lines = [
        {"type": "user", "timestamp": started_at.strftime("%Y-%m-%dT%H:%M:%S.000Z")},
        {"type": "assistant", "message": {"usage": {
            "input_tokens": GOLDEN_CONTEXT_INPUT_TOKENS,
            "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}},
    ]
    transcript_path.write_text("".join(json.dumps(line) + "\n" for line in lines))


# ============================================================================
# Scenario: one ordered script, each step is one inbound batch.
# ============================================================================

GOLDEN_MESSAGE_DATE = 1797800000  # fixed unix time (Dec 2026); the clock never enters the oracle
NON_ALLOWLISTED_USER_ID = 987654321
TOO_LONG_TEXT_LENGTH = 32769  # MAX_MESSAGE_LENGTH + 1
OVERFLOW_BATCH_SIZE = 31  # MAX_QUEUED_UPDATES + 1


def build_golden_scenario() -> List[Tuple[str, List[Dict[str, Any]]]]:
    """The scripted inbound conversation, as (step_name, updates) pairs."""
    update_ids = itertools.count(100)

    def update(from_id: int = int(FAKE_CHAT_ID), **message_fields: Any) -> Dict[str, Any]:
        update_id = next(update_ids)
        message = {
            "message_id": update_id * 10,
            "chat": {"id": from_id, "type": "private"},
            "from": {"id": from_id, "is_bot": False, "first_name": "Tester"},
            "date": GOLDEN_MESSAGE_DATE + update_id,
        }
        message.update(message_fields)
        return {"update_id": update_id, "message": message}

    def photo_sizes(file_id_prefix: str) -> List[Dict[str, Any]]:
        return [
            {"file_id": file_id_prefix + "-small", "file_unique_id": file_id_prefix + "-s",
             "width": 90, "height": 90, "file_size": 1200},
            {"file_id": file_id_prefix + "-large", "file_unique_id": file_id_prefix + "-l",
             "width": 1280, "height": 960, "file_size": 64000},
        ]

    edited_text_update = update(text="typo fixed", edit_date=GOLDEN_MESSAGE_DATE + 5000)
    edited_message_update = {"update_id": next(update_ids), "edited_message": {
        "message_id": 1, "chat": {"id": int(FAKE_CHAT_ID)}, "from": {"id": int(FAKE_CHAT_ID)},
        "date": GOLDEN_MESSAGE_DATE, "edit_date": GOLDEN_MESSAGE_DATE + 1, "text": "edited"}}

    return [
        ("text_while_locked", [update(text="hello there")]),
        ("unlock_passphrase", [update(text=FAKE_UNLOCK_PASSPHRASE)]),
        ("text_claude_turn", [update(text="How is the build?")]),
        ("two_texts_coalesced", [update(text="first thought"), update(text="second thought")]),
        ("status_command", [update(text="/status")]),
        ("context_command", [update(text="/context")]),
        ("pause_with_nothing_running", [update(text="/pause")]),
        ("photo_with_caption", [update(photo=photo_sizes("photo-a"), caption="Look at this receipt")]),
        ("photo_album_of_two", [
            update(photo=photo_sizes("album-1"), media_group_id="album-group-1", caption="Two views"),
            update(photo=photo_sizes("album-2"), media_group_id="album-group-1"),
        ]),
        ("acceptable_txt_document", [update(document={
            "file_id": "doc-txt-1", "file_unique_id": "doc-txt-1-u", "file_name": "notes.txt",
            "mime_type": "text/plain", "file_size": len(FILE_DOWNLOAD_BYTES)})]),
        ("unacceptable_exe_document", [update(document={
            "file_id": "doc-exe-1", "file_unique_id": "doc-exe-1-u", "file_name": "setup.exe",
            "mime_type": "application/x-msdownload", "file_size": 2048})]),
        ("sticker", [update(sticker={
            "file_id": "sticker-1", "file_unique_id": "sticker-1-u", "type": "regular",
            "width": 512, "height": 512, "is_animated": False, "is_video": False, "emoji": "👍"})]),
        ("edited_messages_are_silent", [edited_text_update, edited_message_update]),
        ("non_allowlisted_sender_is_silent", [update(from_id=NON_ALLOWLISTED_USER_ID, text="hi bot")]),
        ("too_long_text", [update(text="x" * TOO_LONG_TEXT_LENGTH)]),
        ("overflow_batch_of_31", [update(text="burst %d" % i) for i in range(OVERFLOW_BATCH_SIZE)]),
        ("new_command", [update(text="/new")]),
    ]


# ============================================================================
# The test: record, then compare (or rewrite with LANDLINE_GOLDEN_RECORD=1).
# ============================================================================


def record_golden_scenario(tmp_path: Path) -> List[Dict[str, Any]]:
    """Run the scenario through the daemon and return the per-step wire recording."""
    recorder = TelegramWireRecorder()
    subprocess_layer = FakeSubprocessLayer(recorder)
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch("urllib.request.urlopen", recorder.urlopen))
        stack.enter_context(patch("http.client.HTTPSConnection", recorder.https_connection_class()))
        stack.enter_context(patch("subprocess.Popen", subprocess_layer.popen))
        stack.enter_context(patch("subprocess.run", subprocess_layer.run))
        stack.callback(subprocess_layer.kill_all)
        recorder.begin_step("daemon_startup")
        harness = build_daemon_under_test(stack, tmp_path)
        recorder.wait_for_quiet(WIRE_QUIET_SECONDS, timeout=STEP_TIMEOUT_SECONDS)
        for step_name, updates in build_golden_scenario():
            recorder.begin_step(step_name)
            feed_updates(harness, updates)
            recorder.wait_for_quiet(WIRE_QUIET_SECONDS, timeout=STEP_TIMEOUT_SECONDS)
    assert not recorder.unexpected_hosts, recorder.unexpected_hosts
    assert not subprocess_layer.unexpected_popen_programs, subprocess_layer.unexpected_popen_programs
    return recorder.steps


def describe_step_mismatches(expected_steps: List[Dict], actual_steps: List[Dict]) -> str:
    """Readable per-step unified diff of expected vs actual recordings."""
    def render(step: Optional[Dict]) -> List[str]:
        if step is None:
            return ["<missing step>"]
        return json.dumps(step, indent=2, sort_keys=True, ensure_ascii=False).splitlines()

    report: List[str] = []
    step_count = max(len(expected_steps), len(actual_steps))
    for index in range(step_count):
        expected = expected_steps[index] if index < len(expected_steps) else None
        actual = actual_steps[index] if index < len(actual_steps) else None
        if expected == actual:
            continue
        name = (expected or actual or {}).get("step", "step %d" % index)
        report.append("--- step %d (%s) differs ---" % (index, name))
        report.extend(itertools.islice(difflib.unified_diff(
            render(expected), render(actual), "golden", "live", lineterm="", n=2), 200))
    return "\n".join(report)


def test_golden_telegram_wire(tmp_path: Path) -> None:
    """Recorded inbound updates must produce exactly the golden outbound Telegram calls."""
    actual_steps = record_golden_scenario(tmp_path)

    if os.environ.get(RECORD_ENV_VAR) == "1":
        GOLDEN_PATH.parent.mkdir(parents=True, exist_ok=True)
        golden_document = {
            "format_version": 1,
            "description": "Outbound Telegram API calls per inbound step; see test_golden_telegram_wire.py.",
            "steps": actual_steps,
        }
        GOLDEN_PATH.write_text(
            json.dumps(golden_document, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return

    if not GOLDEN_PATH.exists():
        pytest.fail("golden file missing: run with %s=1 against the pre-refactor commit" % RECORD_ENV_VAR)
    expected_steps = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))["steps"]
    if expected_steps != actual_steps:
        pytest.fail("Telegram wire output drifted from the golden recording:\n"
                    + describe_step_mismatches(expected_steps, actual_steps))
