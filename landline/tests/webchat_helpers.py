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


# Media store (the web app's layout; Landline only reads it)

MEDIA_PAIRS = {
    "photo": ("image/jpeg", ".jpg"),
    "voice": ("audio/mp4", ".m4a"),
    "video": ("video/mp4", ".mp4"),
    "document": ("application/pdf", ".pdf"),
}


def ensure_media_dir(chat_dir: Path) -> Path:
    media_dir = chat_dir / "media"
    if not media_dir.exists():
        media_dir.mkdir(mode=0o700)
        os.chmod(str(media_dir), 0o700)
    return media_dir


def write_media_item(
    chat_dir: Path,
    media_id: str,
    kind: str = "photo",
    data: bytes = b"\xff\xd8\xff\xe0fake-jpeg",
    mime: Optional[str] = None,
    ext: Optional[str] = None,
    name: Optional[str] = None,
    duration_s: Optional[float] = None,
    write_sidecar: bool = True,
) -> Dict[str, Any]:
    """Write ``media/<id><ext>`` and its sidecar (0600) as the web app's store does; return the attachment."""
    default_mime, default_ext = MEDIA_PAIRS[kind]
    mime = mime or default_mime
    ext = ext or default_ext
    media_dir = ensure_media_dir(chat_dir)
    content_path = media_dir / (media_id + ext)
    fd = os.open(str(content_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)
    if write_sidecar:
        sidecar = {
            "v": 1, "media_id": media_id, "kind": kind, "mime": mime, "ext": ext, "size": len(data),
            "created": time.time(), "origin": "upload", "state": "sent", "client_msg_id": None,
            "duration_s": duration_s, "width": None, "height": None, "name": name,
        }
        fd = os.open(str(media_dir / (media_id + ".meta.json")), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, json.dumps(sidecar).encode("utf-8"))
        finally:
            os.close(fd)
    return {"media_id": media_id, "kind": kind, "mime": mime, "ext": ext, "size": len(data),
            "duration_s": duration_s}


def write_media_spool_file(
    chat_dir: Path,
    client_msg_id: str,
    attachments: List[Dict[str, Any]],
    caption: str = "",
    epoch_ms: int = FIXED_EPOCH_MS,
) -> Path:
    """One ``media`` spool file (the web app's send route output)."""
    return write_spool_file(chat_dir, client_msg_id, kind="media", text=caption, epoch_ms=epoch_ms,
                            payload_overrides={"attachments": attachments})


def media_id_for(index: int) -> str:
    """A valid 24-hex media id distinct per ``index``."""
    return "%024x" % (0xabc000 + index)
