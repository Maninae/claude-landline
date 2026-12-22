"""Shared helpers for the web chat transport tests: a private chat dir and spool writers."""

import json
import os
import time
import weakref
from pathlib import Path
from typing import Any, Dict, List, Optional

from landline.transport.webchat import event_log, spool

FIXED_EPOCH_MS = 1797800000000


def make_chat_dir(tmp_path: Path) -> Path:
    """A private (0700) chat dir with the spool subdirs, as the web app would leave it."""
    chat_dir = tmp_path / "chat"
    event_log.ensure_chat_dir(chat_dir)
    spool.ensure_spool_dirs(chat_dir)
    return chat_dir


def spool_filename(client_msg_id: str, epoch_ms: int = FIXED_EPOCH_MS) -> str:
    return "%013d-%s.json" % (epoch_ms, client_msg_id)


def write_spool_file(
    chat_dir: Path,
    client_msg_id: str,
    kind: str = "text",
    text: Optional[str] = "hello",
    epoch_ms: int = FIXED_EPOCH_MS,
    payload_overrides: Optional[Dict[str, Any]] = None,
    raw_bytes: Optional[bytes] = None,
    mode: int = 0o600,
    filename: Optional[str] = None,
) -> Path:
    """Write one spool file the way the web app does (staging + atomic replace).

    An ``unlock`` gets the current time as ``received_at`` (the daemon
    rejects unlocks that are not recent); its filename keeps ``epoch_ms``.
    """
    payload: Dict[str, Any] = {
        "v": 1,
        "kind": kind,
        "client_msg_id": client_msg_id,
        "received_at": time.time() if kind == "unlock" else epoch_ms / 1000.0,
        "user_msg_seq": None,
    }
    if kind != "pause":
        payload["text"] = text
    payload.update(payload_overrides or {})
    name = filename or spool_filename(client_msg_id, epoch_ms)
    inbound_dir = chat_dir / spool.INBOUND_DIRNAME
    staging_path = inbound_dir / spool.STAGING_DIRNAME / name
    data = raw_bytes if raw_bytes is not None else json.dumps(payload).encode("utf-8")
    fd = os.open(str(staging_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, data)
        os.fchmod(fd, mode)
    finally:
        os.close(fd)
    final_path = inbound_dir / name
    os.replace(str(staging_path), str(final_path))
    return final_path


# Every OrderedEventWriter built during a test (filled by conftest.track_webchat_writers).
LIVE_WRITERS: "weakref.WeakSet" = weakref.WeakSet()


def flush_webchat_writers(timeout: float = 5.0) -> None:
    """Wait for every queued web chat write to land (sink writes are asynchronous)."""
    for writer in list(LIVE_WRITERS):
        writer.flush(timeout)


def read_events(chat_dir: Path) -> List[Dict[str, Any]]:
    flush_webchat_writers()
    return list(event_log.iter_log_events(chat_dir / event_log.LOG_FILENAME))


def event_types(chat_dir: Path) -> List[str]:
    return [event["type"] for event in read_events(chat_dir)]
