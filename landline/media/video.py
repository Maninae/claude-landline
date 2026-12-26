"""Video handling: background fetch, then a prompt dropped into the inject queue.

- Videos arrive as bare ``video`` or as a ``video/*`` document (the transport
  labels both VIDEO). They never form albums.
- ``dispatch_video`` (main loop) does NO network work: lock gate, policy cap
  and filename checks, a "Receiving video" notice, CLEAR 👀, commit, then a
  daemon thread fetches in the background.
- The thread, on success, writes the ``<video_path>`` prompt into the inject
  queue (the same mechanism cron reports use), so Claude sees it prepended to
  the next dispatched turn, plus a "Video downloaded" notice. On failure it
  sends a notice instead. No dispatch from the thread: the dispatcher, rate
  limit, backoff queue and pause flag are main-loop-only.
- Trade-off: a video with no follow-up message waits in the inject queue until
  the next message; the notices make that visible.
- Telegram's cloud Bot API refuses ``getFile`` above 20MB, which is the real
  ceiling; a failed fetch maps to the "use Drive / iMessage / email" notice.
  ``TELEGRAM_VIDEO_SIZE_LIMIT`` (above 20MB on purpose) rejects obviously huge
  videos before spending a round trip.
- A transport whose files are not bound by the bot-download limit declares
  ``max_video_fetch_bytes`` (web chat: 100 MB); the fetch then uses that cap
  and a failed fetch gets a generic notice instead of the 20MB one. Without
  the attribute (Telegram) both stay exactly as before.
- Prompt-injection safety: bare videos usually carry no name, so
  ``video_<ts>.mp4`` is synthesized; an advertised name is UNTRUSTED and goes
  through ``safe_basename``. Name and path are neutralized inside
  ``<video_filename>`` / ``<video_path>``. Never logged.
"""

import json
import os
import tempfile
import threading
import uuid
from datetime import datetime
from pathlib import Path
from typing import Callable, List, Optional, TYPE_CHECKING

from landline.config import (
    INJECT_QUEUE_DIR,
    INJECT_TIMESTAMP_FORMAT,
    MEDIA_CACHE_DIR_MODE,
    TELEGRAM_FILE_SIZE_LIMIT,
    TELEGRAM_VIDEO_DIR,
    TELEGRAM_VIDEO_SIZE_LIMIT,
    TIMEZONE,
    USER_NAME,
    VIDEO_ALLOWED_EXTENSIONS,
)
from landline.media.common import clear_acks, file_timestamp, format_size, neutralize_for_frame
from landline.media.filenames import safe_basename
from landline.runtime.logging import log
from landline.runtime.prompt_guard import neutralize_caption_text
from landline.runtime.source_tag import prefix_source_tag
from landline.runtime.owner_mirror import mirror_file_item
from landline.runtime.state import log_conversation
from landline.transport.base import InboundItem, MediaRef, Sink

if TYPE_CHECKING:  # pragma: no cover - typing-only
    from landline.orchestrator.daemon import LandlineDaemon

# Read at call time so tests can monkeypatch this module attribute.
_INJECT_QUEUE_DIR = INJECT_QUEUE_DIR

# Synthesized extension when the sender omits a file name (camera-roll uploads).
_DEFAULT_VIDEO_EXT = ".mp4"

GENERIC_VIDEO_FETCH_FAILED_NOTICE = "(Couldn't open that video. Please try sending it again.)"

_VIDEO_FRAME_TAGS = (
    "</video_path>", "<video_path>",
    "</video_filename>", "<video_filename>",
)

FetchMediaFn = Callable[..., Optional[str]]


def process_video_batch(daemon: "LandlineDaemon", items: List[InboundItem]) -> None:
    """Dispatch each video via the background-fetch path.

    One batch-level lock gate (one LOCKED_HELP per batch); a locked batch
    clears 👀 on every item.
    """
    if not items:
        return
    if daemon._check_lock_gate(items):
        clear_acks(daemon, items)
        return
    for item in items:
        dispatch_video(daemon, item)


def _neutralize_for_frame(text: str) -> str:
    """``common.neutralize_for_frame`` over the video frame tags."""
    return neutralize_for_frame(text, _VIDEO_FRAME_TAGS)


def _video_filename(media: MediaRef) -> Optional[str]:
    """Safe local filename for a fetched video.

    - An advertised ``original_filename`` is sanitized against
      ``VIDEO_ALLOWED_EXTENSIONS``; None when it fails (caller rejects).
    - No advertised name: synthesize ``video_<ts>.mp4``.
    """
    raw_name = media.original_filename
    if isinstance(raw_name, str) and raw_name:
        return safe_basename(raw_name, VIDEO_ALLOWED_EXTENSIONS) or None
    return "video_%s%s" % (file_timestamp(), _DEFAULT_VIDEO_EXT)


def _build_video_prompt(
    safe_name: str, local_path: str, file_size: int, caption: Optional[str],
) -> str:
    """Assemble the Claude prompt for one fetched video.

    Shape: ``[video: <size>]`` then ``<video_filename>`` then ``<video_path>``;
    a caption rides above the frame.
    """
    size_display = format_size(file_size) if file_size else "unknown size"
    path_section = (
        "[video: %s]\n"
        "<video_filename>%s</video_filename>\n"
        "<video_path>%s</video_path>"
    ) % (size_display, _neutralize_for_frame(safe_name), _neutralize_for_frame(local_path))
    if caption:
        return "%s\n\n%s" % (neutralize_caption_text(caption), path_section)
    return "%s sent a video:\n\n%s" % (USER_NAME, path_section)


def _write_inject_file(
    label: str, content: str,
    uid_token: str,
    queue_dir: Optional[Path] = None,
) -> Optional[Path]:
    """Drop one ``<ts>_video_<uid>.json`` inject file with the video prompt.

    Args:
        label / content: the payload ``{"label", "content"}`` read by ``runtime/inject.py``.
        uid_token: per-video token, also in the on-disk video filename, so
            same-second videos never collide and each inject maps to one file.
        queue_dir: defaults to ``_INJECT_QUEUE_DIR`` read at call time.
    Returns:
        The written path, or None on failure (logged; the caller notifies).

    - Filename stem starts with ``INJECT_TIMESTAMP_FORMAT`` (the drain parses it back).
    - Atomic: written to a ``*.json.tmp`` sibling (outside the drain's
      ``*.json`` glob) then ``os.replace``d, so a concurrent drain never sees
      (and unlinks) a partial file. ``mkstemp`` gives 0o600; never ``os.umask``.
    """
    if queue_dir is None:
        queue_dir = _INJECT_QUEUE_DIR
    tmp_path: Optional[Path] = None
    try:
        queue_dir.mkdir(parents=True, exist_ok=True, mode=MEDIA_CACHE_DIR_MODE)
        try:
            os.chmod(str(queue_dir), MEDIA_CACHE_DIR_MODE)
        except OSError:
            pass
        ts = datetime.now(tz=TIMEZONE).strftime(INJECT_TIMESTAMP_FORMAT)
        stem = "%s_video_%s" % (ts, uid_token)
        final_path = queue_dir / (stem + ".json")
        payload = json.dumps({"label": label, "content": content}).encode("utf-8")
        # Same-dir temp file keeps os.replace a same-filesystem rename.
        tmp_fd, tmp_name = tempfile.mkstemp(
            prefix=stem + ".", suffix=".json.tmp", dir=str(queue_dir),
        )
        tmp_path = Path(tmp_name)
        try:
            os.write(tmp_fd, payload)
        finally:
            os.close(tmp_fd)
        os.replace(str(tmp_path), str(final_path))
        tmp_path = None
        return final_path
    except Exception as write_error:
        log(
            "Video inject file write failed (exc=%s): %s"
            % (type(write_error).__name__, write_error)
        )
        if tmp_path is not None:
            try:
                tmp_path.unlink()
            except OSError:
                pass
        return None


def _send_or_log(sink: Sink, text: str, failure_label: str, chat_id: str) -> None:
    """Send a background-thread notice; a failed send is logged, never raised."""
    try:
        sink.send_text(text)
    except Exception as notify_error:
        log(
            "Video %s notice send failed (chat=%s, exc=%s)"
            % (failure_label, chat_id, type(notify_error).__name__)
        )


def _download_and_inject(
    item: InboundItem,
    media: MediaRef,
    fetch_media_fn: FetchMediaFn,
    sink: Sink,
    filename: str,
    file_size: int,
    caption: Optional[str],
    uid_token: str,
    fetch_size_cap: Optional[int] = None,
) -> None:
    """Background-thread body: fetch the video, then inject + notify.

    Touches nothing main-loop-only (dispatcher, pause flag, commits). It uses
    only what ``dispatch_video`` captured: ``fetch_media_fn`` (network + FS),
    ``_write_inject_file`` (atomic, unique per video) and ``sink`` (the
    outbound path is thread-safe).

    - Fetch failure: the 20MB-limit notice, no inject.
    - Inject write failure: "mention the video" notice.
    - Success: inject file, dialogue-log line, "Video downloaded" notice; the
      size in the prompt and the notice is the copied file's, not the hint.
    """
    chat_id = item.conversation_id
    local_path = fetch_media_fn(
        item,
        media,
        filename,
        target_dir=TELEGRAM_VIDEO_DIR,
        size_cap=fetch_size_cap if fetch_size_cap is not None else TELEGRAM_FILE_SIZE_LIMIT,
    )
    if not local_path and fetch_size_cap is not None:
        log("Video background fetch failed (chat=%s, size=%d bytes)" % (chat_id, file_size))
        _send_or_log(sink, GENERIC_VIDEO_FETCH_FAILED_NOTICE, "failure", chat_id)
        return
    if not local_path:
        log(
            "Video background download failed (chat=%s, size=%d bytes) — "
            "assuming Telegram 20MB bot-download limit or network error"
            % (chat_id, file_size)
        )
        _send_or_log(
            sink,
            (
                "(Couldn't download that video. Telegram bots can only "
                "fetch files up to 20MB — for anything larger, send it "
                "via Google Drive, iMessage, or email instead.)"
            ),
            "failure", chat_id,
        )
        return

    # The size shown is the copied file's own; the transport's number is only a hint.
    file_size = copied_file_size(local_path, file_size)
    prompt_text = prefix_source_tag(
        _build_video_prompt(filename, local_path, file_size, caption), [item],
    )
    inject_path = _write_inject_file(label="video", content=prompt_text, uid_token=uid_token)
    if inject_path is None:
        _send_or_log(
            sink,
            (
                "(Video downloaded, but I couldn't queue it for the next "
                "turn — mention the video when you next message me and "
                "I'll open it from cache.)"
            ),
            "partial-success", chat_id,
        )
        return

    size_display = format_size(file_size) if file_size else "unknown size"
    log(
        "Video ready + inject-queued: chat=%s size=%s"
        % (chat_id, size_display)
    )
    try:
        # The 0600 dialogue log may hold the name, delimited like the prompt.
        log_conversation(
            USER_NAME,
            "[video] <video_filename>%s</video_filename>" % (
                _neutralize_for_frame(filename),
            ),
        )
    except Exception as conv_log_error:
        log(
            "Video log_conversation failed (exc=%s)"
            % type(conv_log_error).__name__
        )

    _send_or_log(
        sink,
        (
            "(Video downloaded (%s). I'll open it on our next message — "
            "or send another now with your question about it.)"
        ) % size_display,
        "success", chat_id,
    )


def dispatch_video(daemon: "LandlineDaemon", item: InboundItem) -> None:
    """Start the background video fetch and hand the main loop back.

    - No network work, no blocking waits on the main loop.
    - Commits immediately (the background thread now owns the outcome) and
      clears 👀 (accepted for background processing).
    - The thread is a daemon thread: a mid-download shutdown loses the
      partial file but never leaves a hung worker.
    """
    # Per-item re-check: the batch-level gate may have raced a lock transition.
    if daemon._check_lock_gate([item]):
        clear_acks(daemon, [item])
        return
    mirror_file_item(daemon, item, "video")

    chat_id = item.conversation_id
    if not item.media:
        log(
            "Video dispatch: message had no recognized video field "
            "(chat=%s)" % chat_id
        )
        clear_acks(daemon, [item])
        daemon._commit_item(item)
        return
    media = item.media[0]
    source_key = media.source_field
    file_size = int(media.size_bytes or 0)
    sink = daemon._sink_for_item(item)

    if file_size and file_size > TELEGRAM_VIDEO_SIZE_LIMIT:
        log(
            "Video too large (%d bytes > %d cap), chat=%s"
            % (file_size, TELEGRAM_VIDEO_SIZE_LIMIT, chat_id)
        )
        cap_mb = TELEGRAM_VIDEO_SIZE_LIMIT // (1024 * 1024)
        size_mb = file_size / (1024.0 * 1024.0)
        sink.send_text(
            (
                "(That video is %.1f MB — over the %d MB cap for videos. "
                "Send a shorter clip, or share via Google Drive / iMessage.)"
            ) % (size_mb, cap_mb),
        )
        clear_acks(daemon, [item])
        daemon._commit_item(item)
        return

    filename = _video_filename(media)
    if filename is None:
        log(
            "Video dispatch rejected — unsafe filename "
            "(chat=%s, size=%d, source=%s)" % (chat_id, file_size, source_key)
        )
        sink.send_text("(That video type isn't supported.)")
        clear_acks(daemon, [item])
        daemon._commit_item(item)
        return

    # Per-video token: same-second uploads would otherwise share both the
    # on-disk path and the inject filename (corrupt file / lost inject).
    uid_token = uuid.uuid4().hex[:8]
    local_filename = "%s_%s_%s" % (file_timestamp(), uid_token, filename)

    size_hint = " (%s)" % format_size(file_size) if file_size else ""
    try:
        sink.send_text(
            "(Receiving video%s — downloading in the background...)" % size_hint,
        )
    except Exception as notify_error:
        # Cosmetic: the thread still runs and sends its own outcome notice.
        log(
            "Video receive-notice send failed (chat=%s, exc=%s)"
            % (chat_id, type(notify_error).__name__)
        )

    # Commit + clear BEFORE spawning, so a spawn failure can't cause a
    # redelivery loop or a stuck 👀.
    clear_acks(daemon, [item])
    daemon._commit_item(item)

    log(
        "Video dispatch: starting background download "
        "(chat=%s, size=%d bytes, source=%s)"
        % (chat_id, file_size, source_key)
    )

    thread = threading.Thread(
        target=_download_and_inject,
        kwargs={
            "item": item,
            "media": media,
            "fetch_media_fn": daemon._fetch_media,
            "sink": sink,
            "filename": local_filename,
            "file_size": file_size,
            "caption": item.text,
            "uid_token": uid_token,
            "fetch_size_cap": transport_video_fetch_cap(daemon, item),
        },
        name="video-download-%s" % item.item_id,
        daemon=True,
    )
    thread.start()


def copied_file_size(local_path: str, advertised_size: int) -> int:
    """Size of the fetched file on disk; ``advertised_size`` only when it cannot be read."""
    try:
        return os.path.getsize(local_path)
    except OSError:
        return advertised_size


def transport_video_fetch_cap(daemon: "LandlineDaemon", item: InboundItem) -> Optional[int]:
    """The item transport's own video fetch cap (``max_video_fetch_bytes``), None when it has none."""
    transport_for = getattr(daemon, "_transport_for", None)
    if transport_for is None:
        return None
    try:
        cap = getattr(transport_for(item), "max_video_fetch_bytes", None)
    except Exception:
        return None
    if isinstance(cap, bool) or not isinstance(cap, int) or cap <= 0:
        return None
    return cap
