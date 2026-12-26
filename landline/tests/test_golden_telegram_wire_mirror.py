"""The golden Telegram scenario with the web chat running and the Telegram mirror ON.

The Telegram wire must be byte-identical to ``golden/telegram_wire_v1.json``
(the mirror only ever runs after the Telegram call returned), and the web log
must hold the mirrored side of that same conversation, labelled origin
``"telegram"``, with nothing from the locked part of the session.
"""

import functools
import json

import pytest

from landline.tests import test_golden_telegram_wire as golden
from landline.tests.conftest import FAKE_UNLOCK_PASSPHRASE
from landline.tests.webchat_helpers import read_events

pytestmark = pytest.mark.reactions_network


def test_golden_wire_is_identical_with_the_web_mirror_on(tmp_path, monkeypatch):
    monkeypatch.setattr(golden, "build_daemon_under_test",
                        functools.partial(golden.build_daemon_under_test, with_web_mirror=True))
    actual_steps = golden.record_golden_scenario(tmp_path)
    expected_steps = json.loads(golden.GOLDEN_PATH.read_text(encoding="utf-8"))["steps"]
    if expected_steps != actual_steps:
        pytest.fail("Telegram wire drifted with the mirror on:\n"
                    + golden.describe_step_mismatches(expected_steps, actual_steps))

    events = read_events(tmp_path / "chat")
    mirrored = [event for event in events if event["origin"] == "telegram"]
    owner_bodies = [event.get("body") for event in mirrored if event["type"] == "user_msg"]
    # Locked text and the passphrase never reach the web log; unlocked traffic does, in order.
    assert "hello there" not in owner_bodies and FAKE_UNLOCK_PASSPHRASE not in owner_bodies
    assert not any(FAKE_UNLOCK_PASSPHRASE in json.dumps(event) for event in events)
    assert owner_bodies[:4] == ["How is the build?", "first thought", "second thought", "/status"]
    assert "/new" in owner_bodies and "/pause" in owner_bodies
    assert any(event["type"] == "bubble_final" and "Reply 1:" in event["body"] for event in mirrored)
    assert not [event for event in mirrored if event["type"] in ("turn_start", "turn_end", "typing", "ack")]
    for event in mirrored:
        assert not {"lock", "client_msg_id", "client_msg_ids"} & set(event.get("meta") or {})
    album = [event for event in mirrored if event["type"] == "user_msg" and event.get("body") == "Two views"]
    assert len(album) == 1 and len(album[0]["meta"]["attachments"]) == 2
    # The golden "photos" are not JPEGs: never copied, shown as placeholders.
    assert all(entry["media_id"] is None for entry in album[0]["meta"]["attachments"])
