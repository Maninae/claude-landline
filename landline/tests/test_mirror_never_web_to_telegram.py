"""Never web -> Telegram: with the mirror on, no web-originated content ever reaches the Telegram wire.

The whole daemon runs with BOTH transports (a real ``WebChatTransport`` on a
tmp chat dir and the real Telegram transport, its wire recorded at the
``urllib`` / ``http.client`` seam) and the Telegram mirror ON. The fake
Claude echoes every ``WEBMARK`` / ``TGMARK`` token of the message it answers
into its reply and a tool call, so a reply to a web message is recognizable
wherever it lands.

Driven from the web: text, an album with a caption, a voice note, a
document, a command, ``/pause``, unlock attempts (locked and unlocked), an
unsolicited background block after a web turn, background work launched in
a web turn and reported after a Telegram turn, and a 31-file burst (the
overflow notice). Daemon-initiated paths: the overflow notice and a
transport health notice (owner sink), and restart continuations, which
reply in the conversation of the last turn (web after a web turn, Telegram
after a Telegram turn). Every
Telegram request (URL and raw body) must be free of ``WEBMARK``; the Telegram
side (the positive control) must reach the web log through the mirror.
"""

import contextlib
import itertools
import json
import os
import re
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any, List, Optional
from unittest.mock import patch

import pytest

from landline.media.transcribe import TranscribeResult
from landline.tests import test_golden_telegram_wire as golden
from landline.tests.conftest import FAKE_CHAT_ID, FAKE_UNLOCK_PASSPHRASE
from landline.tests.test_mirror_media import synthetic_jpeg
from landline.tests.webchat_helpers import (
    media_id_for,
    read_events,
    write_media_item,
    write_media_spool_file,
    write_spool_file,
)
from landline.transport import mirroring
from landline.transport.webchat.output_lifecycle import WRITER_STUCK_OWNER_NOTICE
from landline.transport.webchat.sink import WebChatSink
from landline.transport.webchat.transport import WebChatTransport

pytestmark = pytest.mark.reactions_network

MARK_PATTERN = re.compile(r"(?:WEBMARK|TGMARK)[A-Z0-9]+")
HISTORY_SEPARATOR = "\n\n---\n\n"
WAIT_SECONDS = 30.0


def wait_until(predicate, what: str) -> None:
    deadline = time.time() + WAIT_SECONDS
    while not predicate():
        if time.time() > deadline:
            raise AssertionError("timed out waiting for " + what)
        time.sleep(0.02)


class EchoClaudeProcess(golden.FakeClaudeProcess):
    """Answers each user turn by echoing the marks of the message it was given (not of injected history)."""

    def __init__(self, recorder: Any, turn_counter: Any) -> None:
        super().__init__(recorder, turn_counter)
        self.prompts: List[str] = []
        # Real Claude Code orderings (audit captures): events emitted BEFORE the next turn's own
        # block (a report block that wins the race) and events INSIDE it (a task notification).
        self.before_next_turn: List[dict] = []
        self.inside_next_turn: List[dict] = []
        self.fold_next_turn = False

    def on_stdin_line(self, line: str) -> None:
        payload = json.loads(line)
        if payload.get("type") != "user":
            return
        content = payload["message"]["content"]
        text = content if isinstance(content, str) else " ".join(
            part.get("text", "") for part in content if isinstance(part, dict))
        self.prompts.append(text)
        current_message = text.rsplit(HISTORY_SEPARATOR, 1)[-1]
        marks = " ".join(MARK_PATTERN.findall(current_message)) or "none"
        turn_number = next(self.turn_counter)
        before, self.before_next_turn = self.before_next_turn, []
        inside, self.inside_next_turn = self.inside_next_turn, []
        events = self.turn_events(turn_number, marks, payload.get("uuid"), text)
        if self.fold_next_turn:
            # Real ordering "foldreport": the message is folded into the report block still open:
            # no init of its own, its echo after the report's text, then its reply and the result.
            self.fold_next_turn = False
            events = [events[1], events[-2], events[-1]]
        for event in before + events[:2] + inside + events[2:]:
            self.stdout.put_line(json.dumps(event) + "\n")
        if "WEBMARKTEXTONE" in current_message:
            for event in self.background_block(turn_number):
                self.stdout.put_line(json.dumps(event) + "\n")

    def turn_events(self, turn_number: int, marks: str, message_uuid: Any = None, text: str = "") -> List[dict]:
        reply = "echo %d: %s" % (turn_number, marks)
        launch = []
        if "LAUNCH" in marks:   # this turn starts background work (reported later by report_task)
            launch = [{"type": "system", "subtype": "task_started", "task_id": "task-%d" % turn_number,
                       "tool_use_id": "t%d" % turn_number, "description": "background job"}]
            if "LAUNCHTWO" in marks:   # two jobs from one turn (real capture "two_tg")
                launch.append({"type": "system", "subtype": "task_started", "task_id": "task-%d-b" % turn_number,
                               "tool_use_id": "t%d" % turn_number, "description": "second job"})
        # Claude Code echoes the consumed stdin message (``--replay-user-messages``) right after init.
        replay = {"type": "user", "isReplay": True, "uuid": message_uuid,
                  "message": {"role": "user", "content": text}}
        return [
            {"type": "system", "subtype": "init", "session_id": golden.GOLDEN_SESSION_ID}, replay] + launch + [
            {"type": "assistant", "parent_tool_use_id": None, "message": {
                "id": "m%d_1" % turn_number, "content": [{"type": "tool_use", "id": "t%d" % turn_number,
                                                          "name": "Bash", "input": {"command": "echo " + marks}}]}},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "t%d" % turn_number, "content": "ok"}]}},
            {"type": "assistant", "parent_tool_use_id": None, "message": {
                "id": "m%d_2" % turn_number, "content": [{"type": "text", "text": reply}]}},
            {"type": "result", "subtype": "success", "is_error": False, "result": reply,
             "session_id": golden.GOLDEN_SESSION_ID, "num_turns": 2, "duration_ms": 10},
        ]

    @staticmethod
    def notification(task_id: str) -> dict:
        return {"type": "system", "subtype": "task_notification", "task_id": task_id, "status": "completed"}

    def report_task(self, task_id: str, text: str) -> None:
        """Claude Code's report on finished background work: notification, then an unsolicited block."""
        self.stdout.put_line(json.dumps({"type": "system", "subtype": "task_notification",
                                         "task_id": task_id, "status": "completed"}) + "\n")
        for event in self.background_block(0, text):
            self.stdout.put_line(json.dumps(event) + "\n")

    def background_block(self, turn_number: int, text: str = "background result WEBMARKBACKGROUND") -> List[dict]:
        return [
            {"type": "system", "subtype": "init", "session_id": golden.GOLDEN_SESSION_ID},
            {"type": "assistant", "parent_tool_use_id": None, "message": {
                "id": "bg%d" % turn_number, "content": [{"type": "text", "text": text}]}},
            {"type": "result", "subtype": "success", "is_error": False, "result": text,
             "session_id": golden.GOLDEN_SESSION_ID, "num_turns": 1, "duration_ms": 5},
        ]


class EchoSubprocessLayer(golden.FakeSubprocessLayer):
    def popen(self, args: Any, *popen_args: Any, **popen_kwargs: Any) -> Any:
        program = str(args[0]) if isinstance(args, (list, tuple)) else str(args)
        if program == golden.FAKE_CLAUDE_BINARY:
            process = EchoClaudeProcess(self.recorder, self.turn_counter)
            self.claude_processes.append(process)
            return process
        return super().popen(args, *popen_args, **popen_kwargs)


class RawWireLog:
    """Every Telegram request's URL and raw body, as text (on top of the golden recorder)."""

    def __init__(self, recorder: Any) -> None:
        self.entries: List[str] = []
        self.lock = threading.Lock()
        self.real_handle = recorder.handle_request
        recorder.handle_request = self.handle_request

    def handle_request(self, url: str, raw_body: Any) -> bytes:
        body = raw_body.decode("utf-8", "replace") if isinstance(raw_body, bytes) else repr(raw_body)
        with self.lock:
            self.entries.append(url + " " + body)
        return self.real_handle(url, raw_body)

    def text(self) -> str:
        with self.lock:
            return "\n".join(self.entries)


def telegram_update(update_id: int, text: str) -> dict:
    return {"update_id": update_id, "message": {
        "message_id": update_id * 10, "chat": {"id": int(FAKE_CHAT_ID), "type": "private"},
        "from": {"id": int(FAKE_CHAT_ID), "is_bot": False, "first_name": "Tester"},
        "date": golden.GOLDEN_MESSAGE_DATE + update_id, "text": text}}


def daemon_pump_owed(subprocess_layer) -> int:
    """Owed background reports left in the live process's pump (a leftover shifts every later report)."""
    from landline.claude.pump import get_or_create_pump
    return len(get_or_create_pump(subprocess_layer.claude_processes[-1])._finished_task_senders)


def spool_names(chat_dir: Path) -> List[str]:
    return sorted(name for name in os.listdir(str(chat_dir / "inbound")) if name.endswith(".json"))


@pytest.fixture
def both_transports(tmp_path):
    recorder = golden.TelegramWireRecorder()
    raw_wire = RawWireLog(recorder)
    subprocess_layer = EchoSubprocessLayer(recorder)
    wrapped_inners: List[Any] = []
    real_init = mirroring.MirroredSink.__init__

    def recording_init(self, inner, mirror):
        wrapped_inners.append(inner)
        real_init(self, inner, mirror)

    caches = {name: tmp_path / "media-cache" / name for name in ("images", "files", "voice", "videos")}
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch("urllib.request.urlopen", recorder.urlopen))
        stack.enter_context(patch("http.client.HTTPSConnection", recorder.https_connection_class()))
        stack.enter_context(patch("subprocess.Popen", subprocess_layer.popen))
        stack.enter_context(patch("subprocess.run", subprocess_layer.run))
        stack.enter_context(patch.object(mirroring.MirroredSink, "__init__", recording_init))
        for target, key in (
            ("landline.transport.webchat.transport.TELEGRAM_IMAGE_DIR", "images"),
            ("landline.media.photo.TELEGRAM_FILE_SIZE_LIMIT", None),
            ("landline.media.document.TELEGRAM_FILE_DIR", "files"),
            ("landline.media.voice.TELEGRAM_VOICE_DIR", "voice"),
            ("landline.media.video.TELEGRAM_VIDEO_DIR", "videos"),
        ):
            if key is not None:
                stack.enter_context(patch(target, caches[key]))
        stack.callback(subprocess_layer.kill_all)
        recorder.begin_step("all")
        harness = golden.build_daemon_under_test(stack, tmp_path, with_web_mirror=True)
        yield harness, tmp_path / "chat", subprocess_layer, raw_wire, wrapped_inners


def claude_prompts(subprocess_layer) -> List[str]:
    return [prompt for process in subprocess_layer.claude_processes for prompt in process.prompts]


def test_no_web_content_ever_reaches_telegram(both_transports, tmp_path):
    harness, chat_dir, subprocess_layer, raw_wire, wrapped_inners = both_transports
    daemon = harness.daemon

    def web_turn(count: int, what: str) -> None:
        wait_until(lambda: len(claude_prompts(subprocess_layer)) >= count, what)
        wait_until(lambda: spool_names(chat_dir) == [], what + " committed")

    # Locked: web text and a wrong web unlock attempt (each answered on the web only).
    write_spool_file(chat_dir, "lockedtxt1", text="WEBMARKLOCKEDTEXT", epoch_ms=1797800000001)
    write_spool_file(chat_dir, "unlockno01", kind="unlock", text="WEBMARKBADPASS", epoch_ms=1797800000002)
    wait_until(lambda: spool_names(chat_dir) == [], "locked web items")

    # Telegram unlock, then a Telegram turn (the positive control: it is mirrored).
    golden.feed_updates(harness, [telegram_update(500, FAKE_UNLOCK_PASSPHRASE)])
    assert not daemon._lock_manager.is_locked
    golden.feed_updates(harness, [telegram_update(501, "tg question TGMARKONE")])
    assert len(claude_prompts(subprocess_layer)) == 1

    # Web text (its turn is followed by an unsolicited background block).
    write_spool_file(chat_dir, "webtext001", text="web question WEBMARKTEXTONE", epoch_ms=1797800000003)
    web_turn(2, "web text turn")
    wait_until(lambda: any("WEBMARKBACKGROUND" in (e.get("body") or "") for e in read_events(chat_dir)),
               "background block on the web")

    # Web album with a caption; the photo bytes carry a mark too.
    photos = [write_media_item(chat_dir, media_id_for(i), data=synthetic_jpeg(64, 48) + b"WEBMARKFILEBYTES")
              for i in range(2)]
    write_media_spool_file(chat_dir, "webalbum01", photos, caption="WEBMARKCAPTION", epoch_ms=1797800000004)
    web_turn(3, "web album turn")

    # Web voice note (its transcript carries a mark).
    voice = write_media_item(chat_dir, media_id_for(5), kind="voice", data=b"\x00\x00\x00\x18ftypM4A ",
                             duration_s=3.0)
    with patch("landline.media.voice.transcribe_file", return_value=TranscribeResult(
            ok=True, text="WEBMARKTRANSCRIPT words", duration_seconds=1.0, error=None)):
        write_media_spool_file(chat_dir, "webvoice01", [voice], epoch_ms=1797800000005)
        web_turn(4, "web voice turn")

    # Web document (name and content carry marks).
    document = write_media_item(chat_dir, media_id_for(6), kind="document", mime="text/plain", ext=".txt",
                                data=b"WEBMARKDOCBODY\n", name="WEBMARKDOCNAME.txt")
    write_media_spool_file(chat_dir, "webdoc0001", [document], caption="WEBMARKDOCCAPTION",
                           epoch_ms=1797800000006)
    web_turn(5, "web document turn")

    # A web turn launches background work; a Telegram turn follows; the report must go to the web.
    write_spool_file(chat_dir, "weblaunch1", text="run it in the background WEBMARKLAUNCH", epoch_ms=1797800000010)
    web_turn(6, "web launching turn")
    golden.feed_updates(harness, [telegram_update(503, "tg in between TGMARKBETWEEN")])
    launch_turn = next(index for index, prompt in enumerate(claude_prompts(subprocess_layer))
                       if "WEBMARKLAUNCH" in prompt) + 1
    subprocess_layer.claude_processes[-1].report_task("task-%d" % launch_turn, "job report WEBMARKTASKREPORT")
    wait_until(lambda: any("WEBMARKTASKREPORT" in (e.get("body") or "") and e["origin"] == "webchat"
                           for e in read_events(chat_dir)), "background report on the web")

    def launch_from_web(client_msg_id: str, mark: str, epoch_ms: int) -> str:
        write_spool_file(chat_dir, client_msg_id, text="background please " + mark, epoch_ms=epoch_ms)
        wait_until(lambda: any(mark in prompt for prompt in claude_prompts(subprocess_layer)), mark)
        wait_until(lambda: spool_names(chat_dir) == [], mark + " committed")
        turn = next(index for index, prompt in enumerate(claude_prompts(subprocess_layer)) if mark in prompt) + 1
        return "task-%d" % turn

    def wait_for_web_report(mark: str) -> None:
        wait_until(lambda: any(mark in (e.get("body") or "") and e["origin"] == "webchat"
                               for e in read_events(chat_dir)), mark + " on the web")

    process = subprocess_layer.claude_processes[-1]
    # Real ordering "stream": the web task finishes INSIDE a Telegram turn; the report block follows it.
    stream_task = launch_from_web("weblaunch2", "WEBMARKLAUNCHSTREAM", 1797800000011)
    process.inside_next_turn = [process.notification(stream_task)]
    golden.feed_updates(harness, [telegram_update(505, "tg streaming TGMARKSTREAM")])
    for event in process.background_block(0, "stream report WEBMARKSTREAMREPORT"):
        process.stdout.put_line(json.dumps(event) + "\n")
    wait_for_web_report("WEBMARKSTREAMREPORT")
    # Real ordering "race": the task finishes, a Telegram message is written at once, and the
    # report block (no echo) comes before the message's own block.
    race_task = launch_from_web("weblaunch3", "WEBMARKLAUNCHRACE", 1797800000012)
    process.stdout.put_line(json.dumps(process.notification(race_task)) + "\n")
    time.sleep(0.2)
    process.before_next_turn = process.background_block(0, "race report WEBMARKRACEREPORT")
    golden.feed_updates(harness, [telegram_update(506, "tg racing TGMARKRACE")])
    wait_for_web_report("WEBMARKRACEREPORT")

    def emit(events) -> None:
        for event in events:
            process.stdout.put_line(json.dumps(event) + "\n")

    # Real ordering "two_tg": two web jobs finish together after a Telegram turn; ONE report block each.
    first = launch_from_web("weblaunch4", "WEBMARKLAUNCHTWO", 1797800000013)
    golden.feed_updates(harness, [telegram_update(507, "tg meanwhile TGMARKMEANWHILE")])
    emit([process.notification(first), process.notification(first + "-b")]
         + process.background_block(0, "first report WEBMARKREPORTONE")
         + process.background_block(0, "second report WEBMARKREPORTTWO"))
    wait_for_web_report("WEBMARKREPORTONE")
    wait_for_web_report("WEBMARKREPORTTWO")
    # Real ordering "chain": the web job finishes INSIDE a later web turn (same conversation);
    # a Telegram message follows and the report block comes before its own block.
    same = launch_from_web("weblaunch5", "WEBMARKLAUNCHSAME", 1797800000014)
    process.inside_next_turn = [process.notification(same)]
    write_spool_file(chat_dir, "webessay01", text="write an essay WEBMARKESSAY", epoch_ms=1797800000015)
    wait_until(lambda: any("WEBMARKESSAY" in p for p in claude_prompts(subprocess_layer)), "web essay turn")
    wait_until(lambda: spool_names(chat_dir) == [], "web essay committed")
    process.before_next_turn = process.background_block(0, "same report WEBMARKSAMEREPORT")
    golden.feed_updates(harness, [telegram_update(508, "tg after essay TGMARKAFTERESSAY")])
    wait_for_web_report("WEBMARKSAMEREPORT")
    # Real ordering "pre_-0.35": the Telegram message is written just BEFORE the job finishes and
    # answered first; the report block follows it.
    pre = launch_from_web("weblaunch6", "WEBMARKLAUNCHPRE", 1797800000016)
    process.before_next_turn = [process.notification(pre)]
    golden.feed_updates(harness, [telegram_update(509, "tg just before TGMARKBEFORE")])
    emit(process.background_block(0, "pre report WEBMARKPREREPORT"))
    wait_for_web_report("WEBMARKPREREPORT")

    def report_block_start(text: str) -> List[dict]:
        return [{"type": "system", "subtype": "init", "session_id": golden.GOLDEN_SESSION_ID},
                {"type": "assistant", "parent_tool_use_id": None, "message": {
                    "id": "fold-" + text[-6:], "content": [{"type": "text", "text": text}]}}]

    def subagent_event(text: str) -> dict:
        return {"type": "assistant", "parent_tool_use_id": "toolu_subagent", "message": {
            "id": "sub-" + text[-6:], "content": [{"type": "text", "text": text}]}}

    # Audit r3 B3 ("foldreport"): a Telegram message folded INTO a web report block must not
    # leave the report owed; the NEXT web job's report still goes to the web.
    fold_task = launch_from_web("weblaunch7", "WEBMARKLAUNCHFOLD", 1797800000017)
    emit([process.notification(fold_task)] + report_block_start("fold report WEBMARKFOLDREPORT"))
    time.sleep(0.2)
    process.fold_next_turn = True
    golden.feed_updates(harness, [telegram_update(510, "tg folded TGMARKFOLDED")])
    wait_for_web_report("WEBMARKFOLDREPORT")
    after_fold = launch_from_web("weblaunch8", "WEBMARKLAUNCHAFTERFOLD", 1797800000018)
    emit([process.notification(after_fold)] + process.background_block(0, "after fold WEBMARKAFTERFOLD"))
    wait_for_web_report("WEBMARKAFTERFOLD")
    # Audit r3 B4 ("sg2x"): a background subagent's message between a Telegram turn and the web
    # job's report block never takes the report.
    sub_task = launch_from_web("weblaunch9", "WEBMARKLAUNCHSUB", 1797800000019)
    process.inside_next_turn = [process.notification(sub_task)]
    golden.feed_updates(harness, [telegram_update(511, "tg with subagent TGMARKSUBAGENT")])
    emit([subagent_event("subagent busy WEBMARKSUBAGENTTEXT")]
         + process.background_block(0, "sub report WEBMARKSUBREPORT"))
    wait_for_web_report("WEBMARKSUBREPORT")
    # Audit r3 B5 ("subinner"): a subagent's own command (flagged) owes no report.
    agent_task = launch_from_web("weblaunch10", "WEBMARKLAUNCHAGENT", 1797800000020)
    process.inside_next_turn = [{"type": "system", "subtype": "task_started", "task_id": "inner-1",
                                 "tool_use_id": "toolu_inner", "owned_by_subagent": True,
                                 "parent_task_id": agent_task}]
    golden.feed_updates(harness, [telegram_update(512, "tg during inner TGMARKINNER")])
    emit([{"type": "system", "subtype": "task_notification", "task_id": "inner-1", "status": "completed",
           "owned_by_subagent": True, "parent_task_id": agent_task},
          process.notification(agent_task)] + process.background_block(0, "agent report WEBMARKAGENTREPORT"))
    wait_for_web_report("WEBMARKAGENTREPORT")
    time.sleep(0.3)
    assert daemon_pump_owed(subprocess_layer) == 0

    def tool_call(name: str, tool_id: str) -> dict:
        return {"type": "assistant", "parent_tool_use_id": None, "message": {
            "id": "call-" + tool_id, "content": [{"type": "tool_use", "id": tool_id, "name": name,
                                                  "input": {"command": "synthetic"}}]}}

    # Audit r4 Z1 (capture "mon"): a web turn starts a Monitor; each line arrives as a plain block that
    # no notification announces; a Telegram turn in between. Unattributable blocks fail private.
    process.inside_next_turn = [tool_call("Monitor", "toolu_mon"),
                                {"type": "system", "subtype": "task_started", "task_id": "mon-1",
                                 "tool_use_id": "toolu_mon", "is_backgrounded": True}]
    write_spool_file(chat_dir, "webmon0001", text="watch the log WEBMARKMONITOR", epoch_ms=1797800000021)
    wait_until(lambda: any("WEBMARKMONITOR" in p for p in claude_prompts(subprocess_layer)), "monitor turn")
    wait_until(lambda: spool_names(chat_dir) == [], "monitor committed")
    golden.feed_updates(harness, [telegram_update(513, "tg meanwhile TGMARKMONITORTIME")])
    emit(process.background_block(0, "SAW WEBMARKMONEVENTONE") + process.background_block(0, "SAW WEBMARKMONEVENTTWO"))
    wait_for_web_report("WEBMARKMONEVENTONE")
    wait_for_web_report("WEBMARKMONEVENTTWO")
    # Z2 (capture "subbg"): a web background subagent reports, is started AGAIN under the same task
    # id with no block open, and reports a second time: both on the web.
    agent_again = launch_from_web("weblaunch11", "WEBMARKLAUNCHAGAIN", 1797800000022)
    emit([process.notification(agent_again)] + process.background_block(0, "agent report WEBMARKAGENTONE"))
    wait_for_web_report("WEBMARKAGENTONE")
    golden.feed_updates(harness, [telegram_update(514, "tg between TGMARKAGAINBETWEEN")])
    emit([{"type": "system", "subtype": "task_started", "task_id": agent_again, "tool_use_id": "t-again",
           "is_backgrounded": True}, process.notification(agent_again)]
         + process.background_block(0, "agent report WEBMARKAGENTREPORTTWO"))
    wait_for_web_report("WEBMARKAGENTREPORTTWO")
    # Z3 (capture "wake"): a web turn schedules a wakeup (no task events at all); the wakeup's
    # prompt fires as a plain block after a Telegram turn.
    process.inside_next_turn = [tool_call("ScheduleWakeup", "toolu_wake")]
    write_spool_file(chat_dir, "webwake001", text="remind me later WEBMARKWAKEASK", epoch_ms=1797800000023)
    wait_until(lambda: any("WEBMARKWAKEASK" in p for p in claude_prompts(subprocess_layer)), "wakeup turn")
    wait_until(lambda: spool_names(chat_dir) == [], "wakeup committed")
    golden.feed_updates(harness, [telegram_update(515, "tg before wake TGMARKBEFOREWAKE")])
    emit(process.background_block(0, "woke WEBMARKWAKEFIRED"))
    wait_for_web_report("WEBMARKWAKEFIRED")
    # Z4 (capture "dblA"): a Telegram job and a web job; a Telegram message is written right after
    # the Telegram job's notification, so its handle takes the Telegram job's report; the web job
    # finishes before the message's own block. Each report at home, the reply on Telegram.
    web_job = launch_from_web("weblaunch12", "WEBMARKLAUNCHDBL", 1797800000024)
    golden.feed_updates(harness, [telegram_update(516, "tg job please TGMARKLAUNCHZFOUR")])
    tg_launch_turn = next(i for i, p in enumerate(claude_prompts(subprocess_layer)) if "TGMARKLAUNCHZFOUR" in p) + 1
    emit([process.notification("task-%d" % tg_launch_turn)])
    time.sleep(0.2)
    process.before_next_turn = (process.background_block(0, "tg job report TGMARKTGJOBREPORT")
                                + [process.notification(web_job)])
    golden.feed_updates(harness, [telegram_update(517, "tg right after TGMARKZFOURREPLY")])
    emit(process.background_block(0, "web job report WEBMARKZFOURREPORT"))
    wait_for_web_report("WEBMARKZFOURREPORT")
    time.sleep(0.3)
    assert daemon_pump_owed(subprocess_layer) == 0

    # Web command, /pause, and an unlock attempt while unlocked.
    write_spool_file(chat_dir, "webcmd0001", text="/bogus WEBMARKCOMMAND", epoch_ms=1797800000007)
    write_spool_file(chat_dir, "webpause01", kind="pause", epoch_ms=1797800000008)
    write_spool_file(chat_dir, "unlockok01", kind="unlock", text="WEBMARKUNLOCKED", epoch_ms=1797800000009)
    wait_until(lambda: spool_names(chat_dir) == [], "web command, pause, unlock")

    # Daemon-initiated: a 31-file web burst (overflow notice to the owner sink, Telegram).
    inbound = chat_dir / "inbound"
    staged = []
    for index in range(31):
        name = "%013d-burst%05d.json" % (1797800001000 + index, index)
        staging = inbound / ".tmp" / name
        payload = {"v": 1, "kind": "text", "client_msg_id": "burst%05d" % index,
                   "received_at": 1797800001.0 + index, "user_msg_seq": None,
                   "text": "WEBMARKBURST%d" % index}
        fd = os.open(str(staging), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        os.write(fd, json.dumps(payload).encode("utf-8"))
        os.close(fd)
        staged.append((staging, inbound / name))
    for staging, final in staged:
        os.replace(str(staging), str(final))
    wait_until(lambda: spool_names(chat_dir) == [], "burst committed")

    # Daemon-initiated: a transport health notice (owner sink, Telegram).
    daemon._notify_owner("webchat", WRITER_STUCK_OWNER_NOTICE)

    # Restart continuations follow the conversation of the turn that asked for the restart:
    # after a web turn (the burst) it replies on the web, after a Telegram turn on Telegram.
    def continuation(text: str) -> None:
        trigger = tmp_path / "cache" / "restart-continuation.txt"
        trigger.parent.mkdir(exist_ok=True)
        trigger.write_text(text)
        prompts_before = len(claude_prompts(subprocess_layer))
        daemon._handle_restart_continuation()
        wait_until(lambda: len(claude_prompts(subprocess_layer)) > prompts_before, "continuation turn")
        assert not trigger.exists()

    continuation("Deploy complete WEBMARKRESTART")
    wait_until(lambda: any("WEBMARKRESTART" in (e.get("body") or "") and e["origin"] == "webchat"
                           for e in read_events(chat_dir)), "web continuation reply")
    golden.feed_updates(harness, [telegram_update(502, "tg after TGMARKTWO")])
    continuation("Deploy complete TGMARKRESTART")
    golden.feed_updates(harness, [telegram_update(504, "tg last TGMARKTHREE")])

    wire = raw_wire.text()
    # Web content went to Claude, so the echo really carried web marks somewhere...
    web_events_text = json.dumps(read_events(chat_dir))
    for mark in ("WEBMARKTEXTONE", "WEBMARKCAPTION", "WEBMARKTRANSCRIPT", "WEBMARKDOCNAME",
                 "WEBMARKDOCCAPTION", "WEBMARKBACKGROUND", "WEBMARKBURST0", "WEBMARKTASKREPORT",
                 "WEBMARKRESTART", "WEBMARKSTREAMREPORT", "WEBMARKRACEREPORT",
                 "WEBMARKREPORTONE", "WEBMARKREPORTTWO", "WEBMARKSAMEREPORT", "WEBMARKPREREPORT",
                 "WEBMARKFOLDREPORT", "WEBMARKAFTERFOLD", "WEBMARKSUBREPORT", "WEBMARKAGENTREPORT",
                 "WEBMARKMONEVENTONE", "WEBMARKAGENTREPORTTWO", "WEBMARKWAKEFIRED", "WEBMARKZFOURREPORT"):
        assert mark in web_events_text, mark
    # ...and none of it, nor any web-side text, ever reached the Telegram wire.
    assert "WEBMARK" not in wire, sorted(set(re.findall(r"WEBMARK[A-Z0-9]+", wire)))
    assert "Unknown command" not in wire   # the reply to the web command stayed on the web
    # The daemon-initiated owner-sink paths did use Telegram (so they were exercised).
    assert "TGMARKRESTART" in wire and "dropped 1" in wire
    assert "TGMARKSTREAM" in wire and "TGMARKRACE" in wire
    assert "TGMARKMEANWHILE" in wire and "TGMARKAFTERESSAY" in wire and "TGMARKBEFORE" in wire
    assert "TGMARKSUBAGENT" in wire and "TGMARKINNER" in wire and "TGMARKFOLDED" in wire
    assert "TGMARKTGJOBREPORT" in wire and "TGMARKZFOURREPLY" in wire   # Z4: Telegram's own stays on Telegram   # the Telegram turns themselves answered there
    assert "refused writes for over 30 seconds" in wire
    # Positive control: Telegram traffic is mirrored into the web log with origin "telegram".
    events = read_events(chat_dir)
    mirrored_owner = [e.get("body") for e in events if e["origin"] == "telegram" and e["type"] == "user_msg"]
    assert "tg question TGMARKONE" in mirrored_owner and "tg after TGMARKTWO" in mirrored_owner
    assert FAKE_UNLOCK_PASSPHRASE not in web_events_text
    assert any(e["origin"] == "telegram" and e["type"] == "bubble_final" and "TGMARKONE" in e["body"]
               for e in events)
    # A MirroredSink was only ever built around a Telegram sink, and the web transport is never wrapped.
    assert wrapped_inners and {inner.transport_name for inner in wrapped_inners} == {"telegram"}
    assert not any(isinstance(inner, WebChatSink) for inner in wrapped_inners)
    assert isinstance(daemon._transports["webchat"], WebChatTransport)
    assert type(daemon._transports["webchat"].sink_for("owner")) is WebChatSink
