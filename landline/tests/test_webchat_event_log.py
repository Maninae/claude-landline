"""Tests for the vendored chat event log (``landline.transport.webchat.event_log``).

The same file ships in the web app engine as ``lib/chat_event_log.py``; these
tests pin the shared format: seq monotonicity under concurrent writers,
private file modes, follower behaviour across compaction and archiving.
"""

import json
import multiprocessing
import os
import stat

import pytest

from landline.transport.webchat import event_log


def _append_many(chat_dir: str, count: int) -> None:
    for index in range(count):
        event_log.append_event(chat_dir, "user_msg", "test", body=f"m{index}")


def test_append_assigns_increasing_seq_and_private_modes(tmp_path):
    chat_dir = tmp_path / "chat"
    first = event_log.append_event(chat_dir, "user_msg", "webchat", body="hi", meta={"client_msg_id": "abc12345"})
    second = event_log.append_event(chat_dir, "turn_start", "webchat", turn_id="t1")
    assert (first["seq"], second["seq"]) == (1, 2)
    assert first["v"] == event_log.CHAT_EVENT_LOG_FORMAT_VERSION
    assert stat.S_IMODE(os.stat(chat_dir).st_mode) == 0o700
    for name in (event_log.LOG_FILENAME, event_log.SEQ_FILENAME, event_log.LOCK_FILENAME):
        assert stat.S_IMODE(os.stat(chat_dir / name).st_mode) == 0o600
    lines = (chat_dir / event_log.LOG_FILENAME).read_text().splitlines()
    assert json.loads(lines[0])["body"] == "hi"


def test_concurrent_writers_never_share_a_seq(tmp_path):
    chat_dir = str(tmp_path / "chat")
    event_log.ensure_chat_dir(tmp_path / "chat")
    workers = [multiprocessing.Process(target=_append_many, args=(chat_dir, 50)) for _ in range(4)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(30)
    seqs = [event["seq"] for event in event_log.iter_log_events(tmp_path / "chat" / event_log.LOG_FILENAME)]
    assert sorted(seqs) == list(range(1, 201))
    assert seqs == sorted(seqs)


def test_unknown_type_and_oversize_are_refused(tmp_path):
    with pytest.raises(event_log.ChatEventLogError):
        event_log.append_event(tmp_path / "c", "nope", "x")
    with pytest.raises(event_log.ChatEventLogError):
        event_log.append_event(tmp_path / "c", "user_msg", "x", body="a" * event_log.MAX_EVENT_LINE_BYTES)


def test_ensure_chat_dir_refuses_loose_modes_and_symlinks(tmp_path):
    loose = tmp_path / "loose"
    loose.mkdir()
    os.chmod(loose, 0o755)
    with pytest.raises(PermissionError):
        event_log.ensure_chat_dir(loose)
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "link"
    link.symlink_to(real)
    with pytest.raises(PermissionError):
        event_log.ensure_chat_dir(link)


def test_lost_seq_file_resumes_from_log(tmp_path):
    chat_dir = tmp_path / "chat"
    for _ in range(3):
        event_log.append_event(chat_dir, "notice", "webchat", body="n")
    (chat_dir / event_log.SEQ_FILENAME).unlink()
    assert event_log.append_event(chat_dir, "notice", "webchat")["seq"] == 4


def test_partial_trailing_line_is_ignored(tmp_path):
    chat_dir = tmp_path / "chat"
    event_log.append_event(chat_dir, "notice", "webchat", body="ok")
    with open(chat_dir / event_log.LOG_FILENAME, "ab") as handle:
        handle.write(b'{"v":1,"seq":99')
    assert [event["seq"] for event in event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME)] == [1]


def test_read_after_and_tail(tmp_path):
    chat_dir = tmp_path / "chat"
    for index in range(10):
        event_log.append_event(chat_dir, "user_msg" if index % 2 else "status", "webchat", body=str(index))
    events, has_more = event_log.read_events_after(chat_dir, 3, limit=4)
    assert [event["seq"] for event in events] == [4, 5, 6, 7] and has_more
    events, has_more = event_log.read_events_after(chat_dir, 7, limit=10)
    assert [event["seq"] for event in events] == [8, 9, 10] and not has_more
    tail = event_log.read_tail(chat_dir, 2, types=["user_msg"])
    assert [event["seq"] for event in tail] == [8, 10]
    assert event_log.current_seq(chat_dir) == 10


def test_follower_survives_compaction_without_replay(tmp_path, monkeypatch):
    monkeypatch.setattr(event_log, "COMPACT_THRESHOLD_BYTES", 2000)
    monkeypatch.setattr(event_log, "COMPACT_KEEP_RECENT_EVENTS", 3)
    chat_dir = tmp_path / "chat"
    event_log.append_event(chat_dir, "user_msg", "webchat", body="first")
    follower = event_log.EventLogFollower(chat_dir, after_seq=0)
    assert [event["seq"] for event in follower.poll()] == [1]
    for _ in range(40):
        event_log.append_event(chat_dir, "status", "webchat", body="x" * 60)
    event_log.append_event(chat_dir, "bubble_final", "webchat", body="reply")
    seen = follower.poll(max_events=10_000)
    seqs = [event["seq"] for event in seen]
    assert seqs == sorted(set(seqs)) and seqs[-1] == 42
    assert all(seq > 1 for seq in seqs)
    remaining_types = [event["type"] for event in event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME)]
    assert remaining_types.count("user_msg") == 1 and remaining_types[-1] == "bubble_final"
    assert len(remaining_types) < 42


def test_archive_keeps_seq_monotonic(tmp_path, monkeypatch):
    monkeypatch.setattr(event_log, "COMPACT_THRESHOLD_BYTES", 1000)
    monkeypatch.setattr(event_log, "ARCHIVE_TRIGGER_BYTES", 500)
    monkeypatch.setattr(event_log, "ARCHIVE_KEEP_BYTES", 250)
    chat_dir = tmp_path / "chat"
    for _ in range(30):
        event_log.append_event(chat_dir, "user_msg", "webchat", body="y" * 80)
    archived = list((chat_dir / event_log.ARCHIVE_DIRNAME).iterdir())
    assert archived and stat.S_IMODE(os.stat(chat_dir / event_log.ARCHIVE_DIRNAME).st_mode) == 0o700
    assert event_log.append_event(chat_dir, "notice", "webchat")["seq"] == 31


def test_conversation_heavy_log_does_not_compact_on_every_append(tmp_path, monkeypatch):
    monkeypatch.setattr(event_log, "COMPACT_THRESHOLD_BYTES", 4000)
    monkeypatch.setattr(event_log, "ARCHIVE_TRIGGER_BYTES", 2000)
    monkeypatch.setattr(event_log, "ARCHIVE_KEEP_BYTES", 1000)
    chat_dir = tmp_path / "chat"
    log_path = chat_dir / event_log.LOG_FILENAME
    inode_changes = 0
    last_inode = None
    for _ in range(200):
        event_log.append_event(chat_dir, "bubble_final", "webchat", body="z" * 90)
        inode = os.stat(log_path).st_ino
        if last_inode is not None and inode != last_inode:
            inode_changes += 1
        last_inode = inode
    assert 0 < inode_changes <= 10
    assert os.stat(log_path).st_size < 4000
    assert event_log.current_seq(chat_dir) == 200


def test_current_seq_ignores_a_seq_file_ahead_of_the_log(tmp_path):
    chat_dir = tmp_path / "chat"
    event_log.append_event(chat_dir, "notice", "webchat")
    (chat_dir / event_log.SEQ_FILENAME).write_text("9")
    assert event_log.current_seq(chat_dir) == 1


def test_torn_tail_is_sealed_and_does_not_swallow_the_next_event(tmp_path):
    chat_dir = tmp_path / "chat"
    event_log.append_event(chat_dir, "notice", "webchat", body="one")
    with open(chat_dir / event_log.LOG_FILENAME, "ab") as handle:
        handle.write(b'{"v":1,"seq":2,"ty')
    appended = event_log.append_event(chat_dir, "notice", "webchat", body="three")
    seqs = [event["seq"] for event in event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME)]
    assert appended["seq"] in seqs and seqs[0] == 1


def test_rolled_back_seq_file_never_duplicates(tmp_path):
    chat_dir = tmp_path / "chat"
    for _ in range(5):
        event_log.append_event(chat_dir, "notice", "webchat")
    (chat_dir / event_log.SEQ_FILENAME).write_text("2")
    assert event_log.append_event(chat_dir, "notice", "webchat")["seq"] == 6


def test_lone_surrogate_body_is_stored_readably(tmp_path):
    chat_dir = tmp_path / "chat"
    event_log.append_event(chat_dir, "bubble_final", "webchat", body="a\ud800b")
    events = list(event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME))
    assert events[0]["body"] == "a?b"


def test_compaction_failure_does_not_fail_the_append(tmp_path, monkeypatch):
    chat_dir = tmp_path / "chat"

    def broken_compaction(_chat_dir):
        raise OSError("disk full")

    monkeypatch.setattr(event_log, "_compact_locked", broken_compaction)
    event = event_log.append_event(chat_dir, "user_msg", "webchat", body="kept")
    assert [e["seq"] for e in event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME)] == [event["seq"]]


def test_archive_keeps_the_newest_lock_event(tmp_path, monkeypatch):
    monkeypatch.setattr(event_log, "COMPACT_THRESHOLD_BYTES", 1000)
    monkeypatch.setattr(event_log, "ARCHIVE_TRIGGER_BYTES", 500)
    monkeypatch.setattr(event_log, "ARCHIVE_KEEP_BYTES", 250)
    chat_dir = tmp_path / "chat"
    event_log.append_event(chat_dir, "notice", "webchat", body="locked", meta={"lock": "locked"})
    for _ in range(30):
        event_log.append_event(chat_dir, "user_msg", "webchat", body="y" * 80)
    events = list(event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME))
    assert events[0]["meta"] == {"lock": "locked"} and events[0]["seq"] == 1
    assert [e["seq"] for e in events] == sorted(e["seq"] for e in events)


def test_append_gives_up_when_the_lock_is_held(tmp_path, monkeypatch):
    import fcntl
    import time as time_module

    monkeypatch.setattr(event_log, "LOCK_WAIT_DEADLINE_SECONDS", 0.3)
    chat_dir = tmp_path / "chat"
    event_log.ensure_chat_dir(chat_dir)
    holder = os.open(str(chat_dir / event_log.LOCK_FILENAME), os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(holder, fcntl.LOCK_EX)
    started = time_module.monotonic()
    with pytest.raises(event_log.ChatEventLogLockTimeout):
        event_log.append_event(chat_dir, "notice", "webchat")
    assert time_module.monotonic() - started < 1.0
    fcntl.flock(holder, fcntl.LOCK_UN)
    os.close(holder)
    assert event_log.append_event(chat_dir, "notice", "webchat")["seq"] == 1
