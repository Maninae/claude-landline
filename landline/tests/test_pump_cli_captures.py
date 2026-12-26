"""Background reports on every event ORDER captured from the real Claude Code CLI (2.1.352).

``fixtures/cc_orderings_v6.json`` holds 127 real captures reduced to what the pump reads, with
synthetic text and ids. ``sent`` marks where a message was written and ``tag`` names it; by
default the ``LAUNCH`` and ``W_*`` messages are web turns and every other one a Telegram turn.
``spawn`` starts a Claude process (each after the first is a respawn: a new pump), ``sigint``
is the owner's ``/pause``. Text is labelled by the block it was written in: "web reply",
"telegram reply", "report" (any block with no echo of ours: a task report, a monitor line, a
scheduled prompt) or "subagent text", plus " {web}" / " {tg}" when the original text named
web- or Telegram-launched work (ground truth). ``task_owner_tags`` lists the turns that started
top-level tasks or standing work (Monitor, ScheduleWakeup, CronCreate). ``command_lifecycle``
events are kept: with them the pump attributes every block by Claude Code's own announcement.
Task events keep ``run_id`` and results keep ``origin`` (a report block's ``origin.runId`` names
the run it reported; a monitor line's origin has none).

A capture whose later message was written while the earlier turn would still be pending under
the lifecycle rule is not replayable as captured (Landline writes one message at a time and
would have waited); those are covered through the real daemon in
``test_mirror_never_web_to_telegram.py``.

For every capture, through the real ``StreamPump``:
- every dispatched turn completes with its own reply, and no reply reaches the other side;
- no owed report is left at the end (a leftover shifts every later report by one);
- when only the web turn started tasks, no report text reaches Telegram.
Chained scenarios replay several captures back to back on ONE pump (audit round 3).

What the CLI does (the fixture shows it): one report block per finished task (several tasks
from one assistant message finishing in one tool-free turn: one combined report plus one
empty zero-turn block per extra task, so blocks still match notifications); a task finishing
during another block is reported after it; a message written around a task's finish is
answered first or second; a stopped task gets no report; a task finishing while a turn runs
tools is folded into that turn; a message written while a report block runs a tool is folded
into the report; a background subagent emits its own events (``parent_tool_use_id``, and task
events with ``owned_by_subagent`` / ``parent_task_id``) between and inside blocks.
"""

import json
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from landline.claude.pump import StreamPump, TurnHandle
from landline.tests.test_stream_pump import _FakeProc, _FakeSender

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "cc_orderings_v6.json").read_text())
ORDERINGS = FIXTURE["orderings"]


class NamedSink:
    def __init__(self, name):
        self.transport_name = name
        self.conversation_key = name + ":owner"
        self.conversation_id = "owner"


def named_sender(name):
    sender = _FakeSender()
    sender.sink = NamedSink(name)
    return sender


def settle(proc, seconds=3.0):
    deadline = time.time() + seconds
    while not proc.stdout._q.empty() and time.time() < deadline:
        time.sleep(0.005)
    time.sleep(0.05)


def with_part_prefix(entry, part):
    """Make ids unique per replayed part (each capture numbers its ids from 1)."""
    text = json.dumps(entry)
    for marker in ('"task-', '>task-', '"toolu-', '"uuid-'):
        text = text.replace(marker, marker[0] + "p%d" % part + marker[1:])
    return json.loads(text)


def replay_parts(parts):
    """Feed (ordering name, {tag: "web"|"telegram"}) parts back to back through ONE pump.

    Returns per-part texts per conversation, every handle, and the owed reports left after each part.
    """
    proc = _FakeProc()
    senders = {"web": named_sender("webchat"), "telegram": named_sender("telegram")}
    by_transport = {"webchat": senders["web"], "telegram": senders["telegram"]}
    handles, texts_per_part, owed_after_part = [], [], []
    overlaps = []

    def texts():
        return {role: [d for op, d in sender.snapshot() if op == "text"] for role, sender in senders.items()}

    with patch("landline.claude._get_or_create_sender", side_effect=lambda sink: by_transport[sink.transport_name]):
        pump = StreamPump(proc)
        spawned = 0
        for part, (name, roles) in enumerate(parts):
            before = texts()
            for entry in ORDERINGS[name]["events"]:
                entry = with_part_prefix(entry, part)
                if "spawn" in entry:
                    spawned += 1
                    if spawned > 1:   # a respawned Claude process: Landline builds a new pump for it
                        settle(proc)
                        proc.stdout.close()
                        pump._thread.join(timeout=2)
                        proc = _FakeProc()
                        pump = StreamPump(proc)
                    continue
                if "sigint" in entry:
                    settle(proc)
                    continue
                if "sent" in entry:
                    settle(proc)
                    if handles and not handles[-1][1].done.is_set():
                        overlaps.append(entry["tag"])   # Landline never writes while a turn is pending
                    role = (roles or {}).get(entry["tag"], entry["sent"])
                    handle = TurnHandle()
                    handle.message_uuid = entry["uuid"]
                    pump.set_idle_route(senders[role].sink)
                    pump.register_turn(handle, senders[role])
                    handles.append((role, handle))
                else:
                    proc.stdout.feed_event(entry["event"])
            settle(proc)
            after = texts()
            texts_per_part.append({role: after[role][len(before[role]):] for role in after})
            owed_after_part.append(len(pump._finished_task_senders))
        proc.stdout.close()
        pump._thread.join(timeout=2)
    replay_parts.overlaps = overlaps
    return texts_per_part, handles, owed_after_part


def replay(entries_name, roles=None):
    texts_per_part, handles, owed = replay_parts([(entries_name, roles)])
    return texts_per_part[0], handles, owed[0]


def web_owned(texts):
    return [text for text in texts if text.endswith("{web}")]


# The fold limit (documented, accepted): a web monitor event folded into a running Telegram
# report block can only appear in that block.
FOLD_LIMIT_CAPTURES = {"mixbusy_m2"}
# The shared-session limit (documented): the Telegram job's own, correctly routed report mentions
# the web cron by name, so its ground-truth label reads as web-owned.
SHARED_SESSION_MENTIONS = {"cronjob2_m035"}
# F1: a Telegram message folded into a block that writes to the web is answered there (the
# Telegram side gets the notice), so its "telegram reply" text is on the web by design.
FOLDED_INTO_WEB_CAPTURES = {"foldreport", "foldweb"}


def reports(texts):
    return [text for text in texts if text.startswith("report")]


@pytest.mark.parametrize("name", sorted(ORDERINGS))
def test_every_capture_routes_replies_home_and_leaves_nothing_owed(name):
    texts, handles, left = replay(name)
    if replay_parts.overlaps:
        pytest.skip("not replayable as captured: %s written while the earlier turn was pending"
                    % replay_parts.overlaps)
    if name not in FOLD_LIMIT_CAPTURES | SHARED_SESSION_MENTIONS:
        assert web_owned(texts["telegram"]) == [], texts
    for role, handle in handles:
        assert handle.done.is_set(), (role, "dispatch never completed")
    assert not any(text.startswith("web reply") for text in texts["telegram"]), texts
    if name in FOLDED_INTO_WEB_CAPTURES:
        assert "(Answered in the web chat.)" in texts["telegram"], texts
    else:
        assert not any(text.startswith("telegram reply") for text in texts["web"]), texts
    assert not any(text.startswith("subagent") for text in texts["web"] + texts["telegram"]), texts
    if all(tag == "LAUNCH" or tag.startswith("W_") for tag in ORDERINGS[name]["task_owner_tags"]):
        assert reports(texts["telegram"]) == [], texts
    assert left == 0, "an owed report was left behind"


def test_chain_with_the_essay_turn_on_the_web_reports_on_the_web():
    texts, handles, left = replay("chain", {"PONG": "telegram", "ESSAY": "web"})
    assert reports(texts["telegram"]) == [] and reports(texts["web"]) and left == 0


# Audit round 3, B3: a message folded into a report block must not give the report back.

def test_v1_a_message_folded_into_a_report_leaves_nothing_owed():
    _, handles, owed = replay_parts([("foldreport", {"LAUNCH": "telegram", "PONG": "telegram"})])
    assert owed == [0] and all(handle.done.is_set() for _, handle in handles)


def test_v2_after_a_folded_report_the_next_web_report_goes_to_the_web():
    per_part, _, owed = replay_parts([("foldreport", {"LAUNCH": "telegram", "PONG": "telegram"}),
                                      ("failed", {"LAUNCH": "web"})])
    assert reports(per_part[1]["web"]) and reports(per_part[1]["telegram"]) == [] and owed == [0, 0]


def test_v3_after_a_folded_web_report_a_telegram_job_reports_on_telegram():
    per_part, _, owed = replay_parts([("foldreport", {"LAUNCH": "web", "PONG": "telegram"}),
                                      ("failed", {"LAUNCH": "telegram"}),
                                      ("bgagent", {"LAUNCH": "web"})])
    assert reports(per_part[1]["telegram"]) and reports(per_part[1]["web"]) == []
    assert reports(per_part[2]["web"]) and reports(per_part[2]["telegram"]) == []
    assert owed == [0, 0, 0]


def test_v4_no_stale_entry_survives_later_telegram_turns():
    _, _, owed = replay_parts([("foldreport", {"LAUNCH": "web", "PONG": "telegram"}),
                               ("fgpar", {"LAUNCH": "telegram"}), ("fgagent", {"LAUNCH": "telegram"})])
    assert owed == [0, 0, 0]


# B5: a subagent's own command owes no report; the subagent's report goes to the web.

def test_w1_a_subagents_own_command_owes_nothing():
    texts, handles, left = replay("subinner", {"LAUNCH": "web", "ESSAY1": "telegram", "ESSAY2": "web"})
    assert reports(texts["telegram"]) == [] and reports(texts["web"]) and left == 0
    assert all(handle.done.is_set() for _, handle in handles)


# Audit round 4. B8: a Telegram message right after a Telegram job finishes (its handle is swapped
# onto the job's report) still gets its own reply on Telegram, and each job reports at home.

@pytest.mark.parametrize("name", ["dbl", "dbl2", "dblA", "dblA2", "dblB", "dblB2"])
def test_b8_each_job_reports_home_and_the_telegram_reply_stays_on_telegram(name):
    texts, handles, left = replay(name)
    assert left == 0 and all(handle.done.is_set() for _, handle in handles)
    assert [t for t in texts["telegram"] if t.startswith("telegram reply")], texts
    assert web_owned(texts["telegram"]) == [], texts
    # Telegram only on proof: the Telegram job's report block names its run (origin.runId), so it
    # goes to Telegram even while the web job runs; the web job's report stays on the web.
    assert sum(t.startswith("report text 1") for t in texts["web"]) == 1, texts
    assert sum(t.startswith("report text 1") for t in texts["telegram"]) == 1, texts


# B6: standing work launched from the web (a monitor, a wakeup, a cron) writes plain blocks no
# notification announces; they fail private (to the web chat). B7: a background subagent started
# again under the same task id reports to its first conversation.

@pytest.mark.parametrize("name", ["mon", "montg", "monrace1", "monrace2", "monrace3", "wake", "cron",
                                  "subbg", "subbg2", "subbgbusy", "subbgbusy2"])
def test_b6_b7_web_launched_standing_work_and_restarted_subagents_stay_off_telegram(name):
    texts, handles, left = replay(name)
    assert reports(texts["telegram"]) == [], texts
    assert reports(texts["web"]), texts
    assert left == 0 and all(handle.done.is_set() for _, handle in handles)


def test_fail_private_needs_a_web_dispatch_on_this_process():
    # Same monitor capture with every message on Telegram: nothing went to the web, so the
    # unattributable blocks keep the old rule (the last dispatched conversation).
    texts, _, _ = replay("mon", {"W_LAUNCH": "telegram", "T_PONG": "telegram"})
    assert texts["web"] == [] and reports(texts["telegram"])


# Audit round 5 (Claude Code's command_lifecycle announcements are the primary rule).
# B9: a web monitor line or cron prompt opening while a Telegram report is owed stays on the web.

@pytest.mark.parametrize("name", ["mixidle_p02", "mixidle_p05", "mixbusy_p2",
                                  "cronjob2_m02", "cronjob2_m005", "cronjob2_m035"])
def test_b9_web_lines_and_cron_prompts_never_take_a_telegram_report_route(name):
    texts, handles, left = replay(name)
    if name in SHARED_SESSION_MENTIONS:
        assert [t for t in texts["telegram"] if t.startswith("report")] == ["report text 1 {web}"]
        assert sum(t.startswith("report") for t in texts["web"]) == 2   # both cron firings
    else:
        assert web_owned(texts["telegram"]) == [], texts
    assert all(handle.done.is_set() for _, handle in handles) and left == 0


# n15: a web message sent while a web monitor prints is answered by its own block, not a line.

@pytest.mark.parametrize("name", ["chatty_a", "chatty_b", "chatty_c"])
def test_n15_a_pending_turn_completes_only_on_its_announced_block(name):
    texts, handles, _ = replay(name)
    if replay_parts.overlaps:
        pytest.skip("not replayable as captured")
    for role, handle in handles:
        assert handle.done.is_set()
        assert handle.final_result.startswith(role + " reply"), (role, handle.final_result)


# Real error, interrupt and cron-queue shapes complete every turn under the lifecycle rule.

@pytest.mark.parametrize("name", ["errmodel", "pauseearly_02", "pauseearly_05", "cronqueue", "cronqueueW",
                                  "cronrace2_m025", "cronrace2_m045", "croncal", "toolong"])
def test_r5_shapes_complete_and_stay_private(name):
    texts, handles, left = replay(name)
    assert web_owned(texts["telegram"]) == [], texts
    assert left == 0


# Audit round 6. B12: a web monitor's late blocks (lines queued when it exits, its expiry notice)
# open after its notification; they carry no runId, so they never take a Telegram report's route.
# The Telegram job's own report (its result names the job's run) still reaches Telegram.

def tg_owned(texts):
    return [text for text in texts if text.endswith("{tg}")]


@pytest.mark.parametrize("name", ["monexit_25", "monexit_40", "monexit_60", "monexpire_0", "monexpire_2",
                                  "monsilent_tg", "monfail_tg", "montimeout_w"])
def test_b12_late_monitor_blocks_never_take_a_telegram_route(name):
    texts, handles, left = replay(name)
    assert web_owned(texts["telegram"]) == [], texts
    assert tg_owned(texts["web"]) == [], texts   # the Telegram job's report is not stolen either
    assert all(handle.done.is_set() for _, handle in handles) and left == 0


# F1 (lead's intent): a Telegram message folded into a web job's report block is answered on the
# web; Telegram gets the fixed notice and its turn completes.

def test_f1_a_telegram_message_folded_into_a_web_block_answers_on_the_web():
    texts, handles, left = replay("foldweb")
    assert web_owned(texts["telegram"]) == [], texts
    assert texts["telegram"][-1] == "(Answered in the web chat.)", texts
    assert all(handle.done.is_set() for _, handle in handles)


# Audit round 7. S3: a Telegram message folded into Telegram's OWN job report (held, because its
# entry is owed to Telegram) is answered on Telegram and the job's entry is used up. n24: a
# Telegram report that folds in its own second job still reaches Telegram.

@pytest.mark.parametrize("name", ["foldtg", "nestjob", "nestjob2", "cronfold"])
def test_r7_telegram_reports_and_folds_stay_on_telegram(name):
    texts, handles, left = replay(name)
    assert web_owned(texts["telegram"]) == [], texts
    assert tg_owned(texts["web"]) == [], texts
    assert "(Answered in the web chat.)" not in texts["telegram"], texts
    assert all(handle.done.is_set() for _, handle in handles) and left == 0
