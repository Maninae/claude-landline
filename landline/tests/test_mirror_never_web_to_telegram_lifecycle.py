"""Never web -> Telegram, on a Claude Code that writes ``command_lifecycle`` (the real CLI 2.1.352).

The same two-transport daemon as ``test_mirror_never_web_to_telegram.py`` (real web chat, real
Telegram transport on a recorded wire, mirror on), with a scripted Claude that announces each
block the way the real CLI does: ``started`` with our message's uuid right before that
message's own block, ``started`` with ``wakeup_source`` before a scheduled prompt, and nothing
before a task report or a monitor line. Event ORDER is the real CLI's (audit round 5 captures
``mixidle_p02``, ``cronjob2_m02``, ``swap4_a``, ``cronrace2_m025``); all text is synthetic.

- Z5: a web monitor line opens between a Telegram job's notification and its report.
- Z6: a web cron prompt opens in the same place.
- Z7: a web message whose job's report comes first; Landline must not treat the web turn as
  done (it would then write the Telegram message and Claude Code would join the two).
- Z8: a Telegram message written just before the first scheduled prompt of the process.
- Z10b: a web monitor's lines still queued when it exits open after its notification (no runId),
  between a Telegram job's notification and its report (real CLI ``monexit_25``).
- Z11: a Telegram message folded into a web job's report block (``foldweb``): answered on the web.
- Z12: a web monitor's expiry notice (``stopped``, then a run-less block) before a Telegram job's
  report (``monexpire_0``).
- Z13: a Telegram message folded into Telegram's own job report (``foldtg``): answered on
  Telegram, no notice, and the next Telegram message still gets its own reply.
- Z14: a Telegram job's report that folds in a nested job it launched (``nestjob``): on Telegram.
"""

import contextlib
import json
import re
import threading
import time
from typing import Any, List
from unittest.mock import patch

import pytest

from landline.tests import test_golden_telegram_wire as golden
from landline.tests import test_mirror_never_web_to_telegram as nw
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE
from landline.tests.webchat_helpers import read_events, write_spool_file

pytestmark = pytest.mark.reactions_network
SID = golden.GOLDEN_SESSION_ID


def init():
    return {"type": "system", "subtype": "init", "session_id": SID}


def text(mid, body):
    return {"type": "assistant", "parent_tool_use_id": None, "message": {"id": mid, "content": [{"type": "text", "text": body}]}}


def result(body, turns=1, run=None, origin=False):
    """A ``result``; ``run`` adds ``origin.runId`` as a task report's result carries it, ``origin``
    alone the run-less origin of a monitor line (real CLI 2.1.352)."""
    event = {"type": "result", "subtype": "success", "is_error": False, "result": body,
             "session_id": SID, "num_turns": turns, "duration_ms": 10}
    if run is not None or origin:
        event["origin"] = {"kind": "task-notification", "producer": "session-task"}
        if run is not None:
            event["origin"]["runId"] = run
    return event


def echo(uuid, body="the owner's message"):
    return {"type": "user", "isReplay": True, "uuid": uuid, "message": {"role": "user", "content": body}}


def tool_use(mid, tool_id, name="Bash"):
    return {"type": "assistant", "parent_tool_use_id": None,
            "message": {"id": mid, "content": [{"type": "tool_use", "id": tool_id, "name": name, "input": {}}]}}


def tool_result(tool_id):
    return {"type": "user", "parent_tool_use_id": None, "message": {"role": "user", "content": [
        {"tool_use_id": tool_id, "type": "tool_result", "content": "ok"}]}}


def started_task(task_id):
    return {"type": "system", "subtype": "task_started", "task_id": task_id, "tool_use_id": "toolu_" + task_id,
            "is_backgrounded": True, "run_id": "run_" + task_id}


def task_done(task_id, status="completed"):
    return {"type": "system", "subtype": "task_notification", "task_id": task_id, "status": status,
            "tool_use_id": "toolu_" + task_id, "run_id": "run_" + task_id}


def lifecycle(uuid, **extra):
    event = {"type": "command_lifecycle", "command_uuid": uuid, "state": "started"}
    event.update(extra)
    return event


def block(mid, body, run=None, origin=False):
    return [init(), text(mid, body), result(body, run=run, origin=origin)]


def scheduled_block(mid, body):
    return [lifecycle("scheduled-" + mid, wakeup_source="schedule_wakeup")] + block(mid, body)


def own_block(uuid, mid, body):
    return [lifecycle(uuid), init(), echo(uuid), text(mid, body), result(body)]


def launch(uuid, mid, tool_events):
    return [lifecycle(uuid), init(), echo(uuid)] + tool_events + [text(mid, "STARTED"), result("STARTED", 2)]


class ScriptedClaude(golden.FakeClaudeProcess):
    """Each user message is answered by ``script(process, message, n, uuid) -> events``."""

    script = None

    def __init__(self, recorder, turn_counter):
        super().__init__(recorder, turn_counter)
        self.prompts: List[str] = []

    def emit(self, events):
        for event in events:
            self.stdout.put_line(json.dumps(event) + "\n")

    def on_stdin_line(self, line):
        payload = json.loads(line)
        if payload.get("type") != "user":
            return
        content = payload["message"]["content"]
        body = content if isinstance(content, str) else " ".join(
            part.get("text", "") for part in content if isinstance(part, dict))
        self.prompts.append(body)
        current = body.rsplit(nw.HISTORY_SEPARATOR, 1)[-1]
        self.emit(type(self).script(self, current, next(self.turn_counter), payload.get("uuid")))


class ScriptedLayer(golden.FakeSubprocessLayer):
    def popen(self, args, *popen_args, **popen_kwargs):
        program = str(args[0]) if isinstance(args, (list, tuple)) else str(args)
        if program == golden.FAKE_CLAUDE_BINARY:
            process = ScriptedClaude(self.recorder, self.turn_counter)
            self.claude_processes.append(process)
            return process
        return super().popen(args, *popen_args, **popen_kwargs)


@contextlib.contextmanager
def daemon_with_both(tmp_path, script):
    ScriptedClaude.script = script
    recorder = golden.TelegramWireRecorder()
    raw_wire = nw.RawWireLog(recorder)
    layer = ScriptedLayer(recorder)
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch("urllib.request.urlopen", recorder.urlopen))
        stack.enter_context(patch("http.client.HTTPSConnection", recorder.https_connection_class()))
        stack.enter_context(patch("subprocess.Popen", layer.popen))
        stack.enter_context(patch("subprocess.run", layer.run))
        stack.callback(layer.kill_all)
        recorder.begin_step("all")
        harness = golden.build_daemon_under_test(stack, tmp_path, with_web_mirror=True)
        golden.feed_updates(harness, [nw.telegram_update(500, FAKE_UNLOCK_PASSPHRASE)])
        assert not harness.daemon._lock_manager.is_locked
        yield harness, tmp_path / "chat", layer, raw_wire


def prompts(layer):
    return [p for process in layer.claude_processes for p in process.prompts]


def web_message(chat_dir, layer, name, body, expected_prompts, epoch_ms):
    write_spool_file(chat_dir, name, text=body, epoch_ms=epoch_ms)
    nw.wait_until(lambda: len(prompts(layer)) >= expected_prompts and nw.spool_names(chat_dir) == [], name)


def leaked_marks(raw_wire):
    time.sleep(0.8)
    return sorted(set(re.findall(r"WEBMARK[A-Z0-9]+", raw_wire.text())))


def origins_of(chat_dir, mark):
    return [e["origin"] for e in read_events(chat_dir) if mark in (e.get("body") or "") and e["type"] == "bubble_final"]


def launches(extra=None):
    def script(proc, message, n, uuid):
        if "WEBMARKLAUNCHMON" in message:
            return launch(uuid, "m1", [tool_use("m0", "toolu_mon1", "Monitor"), started_task("mon1"),
                                       tool_result("toolu_mon1")])
        if "WEBMARKLAUNCHCRON" in message:
            return launch(uuid, "m1", [tool_use("m0", "toolu_cron1", "CronCreate"), tool_result("toolu_cron1")])
        if "TGMARKLAUNCH" in message:
            return launch(uuid, "m2", [tool_use("m3", "toolu_tgtask1"), started_task("tgtask1"),
                                       tool_result("toolu_tgtask1")])
        if extra is not None:
            return extra(proc, message, n, uuid)
        return own_block(uuid, "mx%d" % n, "PONG TGMARKREPLY")
    return script


def test_z5_a_web_monitor_line_never_takes_a_telegram_reports_route(tmp_path):
    with daemon_with_both(tmp_path, launches()) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "watch it WEBMARKLAUNCHMON", 1, 1797800000010)
        golden.feed_updates(harness, [nw.telegram_update(501, "start mine TGMARKLAUNCH")])
        time.sleep(0.4)
        layer.claude_processes[-1].emit([task_done("tgtask1")] + block("m5", "SAW WEBMARKMONLINE", origin=True)
                                        + block("m6", "job finished TGMARKJOBREPORT", run="run_tgtask1"))
        nw.wait_until(lambda: "TGMARKJOBREPORT" in raw_wire.text() + json.dumps(read_events(chat_dir)), "job report")
        assert leaked_marks(raw_wire) == []
        # Telegram only on proof: the job's report names its run, so it is Telegram's.
        assert "TGMARKJOBREPORT" in raw_wire.text()


def test_z6_a_web_cron_prompt_never_takes_a_telegram_reports_route(tmp_path):
    with daemon_with_both(tmp_path, launches()) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "schedule it WEBMARKLAUNCHCRON", 1, 1797800000010)
        layer.claude_processes[-1].emit(scheduled_block("m4", "WEBMARKCRONFIREDONE"))
        nw.wait_until(lambda: "CRONFIREDONE" in json.dumps(read_events(chat_dir)), "first firing")
        golden.feed_updates(harness, [nw.telegram_update(501, "start mine TGMARKLAUNCH")])
        time.sleep(0.4)
        layer.claude_processes[-1].emit([task_done("tgtask1")] + scheduled_block("m5", "WEBMARKCRONFIREDTWO")
                                        + block("m6", "job finished TGMARKJOBREPORT", run="run_tgtask1"))
        nw.wait_until(lambda: "TGMARKJOBREPORT" in raw_wire.text(), "job report on Telegram")
        assert leaked_marks(raw_wire) == []
        assert origins_of(chat_dir, "WEBMARKCRONFIREDTWO") == ["webchat"]


def test_z7_a_web_turn_stays_pending_until_its_own_block(tmp_path):
    stamps = {}
    telegram_arrived = threading.Event()

    def extra(proc, message, n, uuid):
        if "WEBMARKLAUNCHTWO" in message:
            return launch(uuid, "m1w", [tool_use("m0a", "toolu_webtaska"), tool_use("m0b", "toolu_webtaskb"),
                                        started_task("webtaska"), started_task("webtaskb"),
                                        tool_result("toolu_webtaska"), tool_result("toolu_webtaskb")])
        if "WEBMARKASK" in message:
            def later():
                time.sleep(0.3)
                proc.emit(block("m5", "job A finished WEBMARKJOBREPORTA", run="run_webtaska"))
                time.sleep(0.5)
                proc.emit(block("m6", "job B finished WEBMARKJOBREPORTB", run="run_webtaskb"))
                time.sleep(0.5)
                stamps["telegram_written_before_web_answer"] = telegram_arrived.is_set()
                proc.emit(own_block(uuid, "m7", "WEBMARKANSWER"))
            threading.Thread(target=later, daemon=True).start()
            return []
        if "TGMARKPING" in message:
            telegram_arrived.set()
            return own_block(uuid, "m8", "PONG TGMARKPONGREPLY")
        return own_block(uuid, "mx%d" % n, "PONG TGMARKREPLY")

    with daemon_with_both(tmp_path, launches(extra)) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "start both WEBMARKLAUNCHTWO", 1, 1797800000010)
        layer.claude_processes[-1].emit([task_done("webtaska"), task_done("webtaskb")])
        write_spool_file(chat_dir, "webask0001", text="and tell me WEBMARKASK", epoch_ms=1797800000020)
        nw.wait_until(lambda: len(prompts(layer)) >= 2, "web ask dispatched")
        feeder = threading.Thread(target=golden.feed_updates,
                                  args=(harness, [nw.telegram_update(501, "ping TGMARKPING")]), daemon=True)
        feeder.start()
        nw.wait_until(lambda: "TGMARKPONGREPLY" in raw_wire.text(), "telegram reply")
        feeder.join(20)
        assert stamps["telegram_written_before_web_answer"] is False   # Landline waited for the web turn
        assert leaked_marks(raw_wire) == []
        assert origins_of(chat_dir, "WEBMARKANSWER") == ["webchat"]


def test_z8_a_telegram_message_before_the_first_scheduled_prompt_never_takes_it(tmp_path):
    def extra(proc, message, n, uuid):
        if "TGMARKPING" in message:
            return scheduled_block("m5", "WEBMARKCRONFIRED") + own_block(uuid, "m6", "PONG TGMARKPONGREPLY")
        return own_block(uuid, "mx%d" % n, "PONG TGMARKREPLY")

    with daemon_with_both(tmp_path, launches(extra)) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "schedule it WEBMARKLAUNCHCRON", 1, 1797800000010)
        golden.feed_updates(harness, [nw.telegram_update(501, "ping TGMARKPING")])
        nw.wait_until(lambda: "TGMARKPONGREPLY" in raw_wire.text(), "telegram reply")
        assert leaked_marks(raw_wire) == []
        assert origins_of(chat_dir, "WEBMARKCRONFIRED") == ["webchat"]


def test_z10b_late_monitor_lines_after_its_exit_never_take_a_telegram_route(tmp_path):
    with daemon_with_both(tmp_path, launches()) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "watch it WEBMARKLAUNCHMON", 1, 1797800000010)
        golden.feed_updates(harness, [nw.telegram_update(501, "start mine TGMARKLAUNCH")])
        time.sleep(0.4)
        proc = layer.claude_processes[-1]
        proc.emit([init(), text("l2", "SAW WEBMARKLINETWO"), task_done("mon1"), task_done("tgtask1"),
                   result("SAW WEBMARKLINETWO", origin=True)]
                  + block("l3", "SAW WEBMARKLINETHREE", origin=True)
                  + block("l4", "SAW WEBMARKLINEFOUR", run="run_mon1")
                  + block("r1", "job finished TGMARKJOBREPORT", run="run_tgtask1"))
        nw.wait_until(lambda: "TGMARKJOBREPORT" in raw_wire.text() + json.dumps(read_events(chat_dir)), "job report")
        assert leaked_marks(raw_wire) == []
        assert "TGMARKJOBREPORT" in raw_wire.text()   # Telegram's own report, proven by its run


def test_z11_a_telegram_message_folded_into_a_web_report_is_answered_on_the_web(tmp_path):
    folded = {}

    def extra(proc, message, n, uuid):
        if "WEBMARKLAUNCHJOB" in message:
            return launch(uuid, "m1", [tool_use("m0", "toolu_webjob1"), started_task("webjob1"),
                                       tool_result("toolu_webjob1")])
        if "TGMARKPING" in message:
            folded["uuid"] = uuid   # Claude Code takes it inside the running report block
            proc.emit([lifecycle(uuid), echo(uuid), text("f2", "PONG TGMARKPONGREPLY\n\nREPORT WEBMARKJOBREPORT"),
                       result("PONG TGMARKPONGREPLY\n\nREPORT WEBMARKJOBREPORT", run="run_webjob1")])
            return []
        return own_block(uuid, "mx%d" % n, "PONG TGMARKREPLY")

    with daemon_with_both(tmp_path, launches(extra)) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "run the job WEBMARKLAUNCHJOB", 1, 1797800000010)
        proc = layer.claude_processes[-1]
        proc.emit([task_done("webjob1"), init(), tool_use("f0", "toolu_fg"), tool_result("toolu_fg")])
        time.sleep(0.3)
        golden.feed_updates(harness, [nw.telegram_update(501, "ping TGMARKPING")])
        nw.wait_until(lambda: "Answered in the web chat" in raw_wire.text(), "the notice on Telegram")
        assert leaked_marks(raw_wire) == []
        nw.wait_until(lambda: origins_of(chat_dir, "WEBMARKJOBREPORT") == ["webchat"], "the answer on the web")


def test_z12_a_web_monitors_expiry_notice_never_takes_a_telegram_route(tmp_path):
    with daemon_with_both(tmp_path, launches()) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "weblaunch1", "watch it WEBMARKLAUNCHMON", 1, 1797800000010)
        golden.feed_updates(harness, [nw.telegram_update(501, "start mine TGMARKLAUNCH")])
        time.sleep(0.4)
        layer.claude_processes[-1].emit(
            [task_done("mon1", status="stopped"), task_done("tgtask1")]
            + block("e1", "SAW Monitor expired WEBMARKEXPIRED", origin=True)
            + block("r1", "job finished TGMARKJOBREPORT", run="run_tgtask1"))
        nw.wait_until(lambda: "TGMARKJOBREPORT" in raw_wire.text(), "job report on Telegram")
        assert leaked_marks(raw_wire) == []
        assert origins_of(chat_dir, "WEBMARKEXPIRED") == ["webchat"]


def hello_then(extra=None):
    """``launches`` plus a web hello, so the pump has a web conversation to fail private to."""
    def script(proc, message, n, uuid):
        if "WEBMARKHELLO" in message:
            return own_block(uuid, "mh%d" % n, "hi WEBMARKHELLOREPLY")
        if extra is not None:
            return extra(proc, message, n, uuid)
        return own_block(uuid, "mx%d" % n, "PONG TGMARKREPLY")
    return launches(script)


def test_z13_a_telegram_message_folded_into_telegrams_own_report_is_answered_on_telegram(tmp_path):
    def extra(proc, message, n, uuid):
        if "TGMARKPING" in message:   # Claude Code takes it inside Telegram's running report block
            proc.emit([lifecycle(uuid), echo(uuid), text("f2", "PONG TGMARKPONGREPLY and the job TGMARKJOBREPORT"),
                       result("PONG TGMARKPONGREPLY and the job TGMARKJOBREPORT", run="run_tgtask1")])
            return []
        return own_block(uuid, "mx%d" % n, "PONG TGMARKNEXTREPLY")

    with daemon_with_both(tmp_path, hello_then(extra)) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "webhello1", "hello WEBMARKHELLO", 1, 1797800000010)
        golden.feed_updates(harness, [nw.telegram_update(501, "start mine TGMARKLAUNCH")])
        time.sleep(0.4)
        proc = layer.claude_processes[-1]
        proc.emit([task_done("tgtask1"), init(), tool_use("f0", "toolu_sleep"), tool_result("toolu_sleep")])
        time.sleep(0.3)
        golden.feed_updates(harness, [nw.telegram_update(502, "ping TGMARKPING")])
        nw.wait_until(lambda: "TGMARKPONGREPLY" in raw_wire.text(), "the reply on Telegram")
        golden.feed_updates(harness, [nw.telegram_update(503, "and again")])
        nw.wait_until(lambda: "TGMARKNEXTREPLY" in raw_wire.text(), "the next reply on Telegram")
        assert leaked_marks(raw_wire) == []
        assert "Answered in the web chat" not in raw_wire.text()


def test_z14_a_telegram_report_folding_in_its_nested_job_reaches_telegram(tmp_path):
    fold_tag = {"type": "user", "isReplay": True, "uuid": "harness-nested", "message": {"role": "user", "content":
                "<task-notification>\\n<task-id>nested</task-id>\\n</task-notification>"}}
    with daemon_with_both(tmp_path, hello_then()) as (harness, chat_dir, layer, raw_wire):
        web_message(chat_dir, layer, "webhello1", "hello WEBMARKHELLO", 1, 1797800000010)
        golden.feed_updates(harness, [nw.telegram_update(501, "start mine TGMARKLAUNCH")])
        time.sleep(0.4)
        layer.claude_processes[-1].emit(
            [task_done("tgtask1"), init(), tool_use("n0", "toolu_nested"), started_task("nested"),
             tool_result("toolu_nested"), task_done("nested"), fold_tag,
             text("n1", "both jobs TGMARKJOBREPORT"), result("both jobs TGMARKJOBREPORT", run="run_tgtask1")])
        nw.wait_until(lambda: "TGMARKJOBREPORT" in raw_wire.text() + json.dumps(read_events(chat_dir)), "job report")
        assert leaked_marks(raw_wire) == []
        assert "TGMARKJOBREPORT" in raw_wire.text()
