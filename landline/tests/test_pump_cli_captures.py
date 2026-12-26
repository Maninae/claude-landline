"""Background reports on every event ORDER captured from the real Claude Code CLI (2.1.352).

``fixtures/cc_orderings_v1.json`` holds ten real captures reduced to what the pump reads,
with synthetic text and ids (``sent`` marks where a message was written). Each ordering is
replayed through the real ``StreamPump``; the launching message is a web turn, every other
message a Telegram turn (``chain_essay_on_web`` also makes the second message a web turn).

Assertions, for every ordering:
- every dispatched turn completes, with its own reply;
- every report block (text labelled "report") streams to the web sender, never Telegram;
- every reply goes to its own conversation;
- no task route is left queued at the end (a stopped task owes no report).

What the CLI does (the fixture shows it): one report block PER finished task; a task that
finishes during another block is reported in a separate block after it; a message written
just before a task finishes is answered first and the report follows; a task stopped by a
turn gets no report; a task finishing while a turn runs tools is folded into that turn.
"""

import json
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from landline.claude.pump import StreamPump, TurnHandle
from landline.tests.test_stream_pump import _FakeProc, _FakeSender

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "cc_orderings_v1.json").read_text())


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


def replay(entries, roles_by_message_index=None):
    """Feed one ordering; returns (texts per conversation, handles, queued routes left)."""
    proc = _FakeProc()
    senders = {"web": named_sender("webchat"), "telegram": named_sender("telegram")}
    by_transport = {"webchat": senders["web"], "telegram": senders["telegram"]}
    handles = []
    with patch("landline.claude._get_or_create_sender", side_effect=lambda sink: by_transport[sink.transport_name]):
        pump = StreamPump(proc)
        message_index = 0
        for entry in entries:
            if "sent" in entry:
                settle(proc)
                role = (roles_by_message_index or {}).get(message_index, entry["sent"])
                message_index += 1
                handle = TurnHandle()
                handle.message_uuid = entry["uuid"]
                pump.set_idle_route(senders[role].sink)
                pump.register_turn(handle, senders[role])
                handles.append((role, handle))
            else:
                proc.stdout.feed_event(entry["event"])
        settle(proc)
        texts = {role: [d for op, d in sender.snapshot() if op == "text"] for role, sender in senders.items()}
        left = len(pump._finished_task_senders)
        proc.stdout.close()
        pump._thread.join(timeout=2)
    return texts, handles, left


CASES = [(name, None) for name in sorted(FIXTURE["orderings"])] + [("chain", {1: "web"})]


@pytest.mark.parametrize("name, roles", CASES, ids=[n + ("_essay_on_web" if r else "") for n, r in CASES])
def test_reports_go_to_the_web_and_replies_to_their_own_conversation(name, roles):
    texts, handles, left = replay(FIXTURE["orderings"][name], roles)
    for role, handle in handles:
        assert handle.done.is_set(), (role, "dispatch never completed")
        assert handle.final_result.startswith(("web reply", "telegram reply")), handle.final_result
    assert not any(text.startswith("report") for text in texts["telegram"]), texts
    assert not any(text.startswith("web reply") for text in texts["telegram"]), texts
    reports_in_fixture = sum(1 for e in FIXTURE["orderings"][name]
                             if e.get("event", {}).get("type") == "result"
                             and e["event"]["result"].startswith("report"))
    assert sum(1 for text in texts["web"] if text.startswith("report")) == reports_in_fixture
    telegram_replies = [h for role, h in handles if role == "telegram"]
    for handle in telegram_replies:
        assert handle.final_result.startswith("telegram reply")
    assert left == 0, "a task route was left queued"
