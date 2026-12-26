"""Copy a photo Telegram already delivered into the web media store, for the mirror.

The one place Landline WRITES ``<chat_dir>/media/``: a mirrored Telegram photo
becomes ``media/<media_id>.jpg`` plus its sidecar ``media/<media_id>.meta.json``
in the web app's exact sidecar shape (engine ``lib/chat_media_sidecar.py``),
``origin`` ``"mirror"``, ``state`` ``"sent"``. Everything else stays read-only.

Before copying (any failure: no copy, the caller shows ``media_id: null``):
- The source (the core's cached download) opens ``O_NOFOLLOW | O_NONBLOCK``,
  must be a regular file we own, ``1..PHOTO_MAX_BYTES`` bytes, start
  ``FF D8 FF``, and its header walk (``jpeg_dimensions``: first 4 MiB, at most
  1024 markers) must give a size with long edge <= ``PHOTO_MAX_LONG_EDGE`` and
  at most ``PHOTO_MAX_PIXELS``.
- The chat dir must already be private (never created here). ``media/`` and
  ``media/.tmp/`` are created 0700 if missing and must be real dirs we own with
  no group/other bits.
- A copy that would leave under ``MIN_FREE_BYTES`` on the chat dir's
  filesystem is refused.

Writes: content into ``media/.tmp/`` (0600, ``O_EXCL | O_NOFOLLOW``), fsync,
``os.replace``; the sidecar LAST the same way (a sidecar means the content is
complete); the dir is fsynced after each. A failure removes what it wrote.
Logs carry fixed reason labels and class names only, never paths or names.

Python 3.9, stdlib only.
"""

import json
import os
import secrets
import stat
import time
from pathlib import Path
from typing import Any, Dict, Optional

from landline.runtime.logging import log
from landline.transport.webchat import media_layout
from landline.transport.webchat.jpeg_dimensions import JPEG_MAGIC, JPEG_SCAN_MAX_BYTES, jpeg_dimensions

PHOTO_MAX_BYTES = media_layout.MEDIA_SIZE_CAPS[media_layout.KIND_PHOTO]
PHOTO_MAX_LONG_EDGE = 16384
PHOTO_MAX_PIXELS = 64 * 1000 * 1000
MIN_FREE_BYTES = 5 * 1024 * 1024 * 1024
TEMP_DIRNAME = ".tmp"
PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600
COPY_CHUNK_BYTES = 64 * 1024
SIDECAR_VERSION = 1
MIRROR_ORIGIN = "mirror"
PHOTO_MIME = "image/jpeg"
PHOTO_EXT = ".jpg"


class MirrorCopyRefused(Exception):
    """A photo that must not be copied; ``args[0]`` is a fixed label (never a name)."""


def require_private_dir(path: Path) -> None:
    """Refuse a symlink, a non-directory, a foreign owner, or any group/other bit."""
    info = os.lstat(str(path))
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise MirrorCopyRefused("dir_not_dir")
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise MirrorCopyRefused("dir_not_private")


def ensure_private_subdir(path: Path) -> None:
    """Create ``path`` 0700 if missing (never through a symlink), then check it."""
    try:
        os.mkdir(str(path), PRIVATE_DIR_MODE)
        os.chmod(str(path), PRIVATE_DIR_MODE)
    except FileExistsError:
        pass
    require_private_dir(path)


def open_source_photo(local_path: str) -> int:
    """fd of the cached download (regular, ours, never a symlink); caller closes it."""
    try:
        fd = os.open(str(local_path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        raise MirrorCopyRefused("source_unreadable") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise MirrorCopyRefused("source_not_regular")
    except BaseException:
        os.close(fd)
        raise
    return fd


def read_head(fd: int, limit: int) -> bytes:
    chunks, total = [], 0
    while total < limit:
        chunk = os.read(fd, min(COPY_CHUNK_BYTES, limit - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


def checked_dimensions(fd: int, size: int) -> Dict[str, int]:
    """Width and height of the source photo, or ``MirrorCopyRefused``."""
    head = read_head(fd, min(size, JPEG_SCAN_MAX_BYTES))
    if not head.startswith(JPEG_MAGIC):
        raise MirrorCopyRefused("not_jpeg")
    dimensions = jpeg_dimensions(head)
    if dimensions is None:
        raise MirrorCopyRefused("no_dimensions")
    width, height = dimensions
    if max(width, height) > PHOTO_MAX_LONG_EDGE or width * height > PHOTO_MAX_PIXELS:
        raise MirrorCopyRefused("too_many_pixels")
    return {"width": width, "height": height}


def free_bytes_at(directory: Path) -> int:
    info = os.statvfs(str(directory))
    return info.f_bavail * info.f_frsize


def fsync_dir(directory: Path) -> None:
    fd = os.open(str(directory), os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def unlink_quietly(path: Path) -> None:
    try:
        os.unlink(str(path))
    except OSError:
        pass


def write_atomically(temp_dir: Path, final_path: Path, write_body: Any) -> None:
    """A fresh 0600 temp file in ``temp_dir`` filled by ``write_body(fd)``, fsynced, renamed."""
    temp_path = temp_dir / ("%s.%d.part" % (secrets.token_hex(8), os.getpid()))
    fd = os.open(str(temp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, PRIVATE_FILE_MODE)
    try:
        try:
            os.fchmod(fd, PRIVATE_FILE_MODE)
            write_body(fd)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(str(temp_path), str(final_path))
    except BaseException:
        unlink_quietly(temp_path)
        raise


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def copy_exactly(source_fd: int, size: int) -> Any:
    """A ``write_body`` that copies ``source_fd`` from the start; refused unless it is ``size`` bytes."""
    def write_body(dest_fd: int) -> None:
        os.lseek(source_fd, 0, os.SEEK_SET)
        copied = 0
        while True:
            chunk = os.read(source_fd, COPY_CHUNK_BYTES)
            if not chunk:
                break
            copied += len(chunk)
            if copied > size:
                raise MirrorCopyRefused("size_changed")
            write_all(dest_fd, chunk)
        if copied != size:
            raise MirrorCopyRefused("size_changed")
    return write_body


def mirror_sidecar_record(media_id: str, size: int, width: int, height: int) -> Dict[str, Any]:
    """The sidecar for a mirrored photo: the engine's exact key set."""
    return {
        "v": SIDECAR_VERSION, "media_id": media_id, "kind": media_layout.KIND_PHOTO,
        "mime": PHOTO_MIME, "ext": PHOTO_EXT, "size": size, "created": round(time.time(), 3),
        "origin": MIRROR_ORIGIN, "state": "sent", "client_msg_id": None, "duration_s": None,
        "width": width, "height": height, "name": None,
    }


def copy_photo_into_store(chat_dir: Path, local_path: str) -> Dict[str, Any]:
    """Copy one cached photo into ``<chat_dir>/media/``; returns its sidecar record.

    Raises:
        MirrorCopyRefused (fixed label) or OSError; nothing is left behind either way.
    """
    chat_dir = Path(chat_dir)
    source_fd = open_source_photo(local_path)
    try:
        size = os.fstat(source_fd).st_size
        if not 1 <= size <= PHOTO_MAX_BYTES:
            raise MirrorCopyRefused("bad_size")
        dimensions = checked_dimensions(source_fd, size)
        require_private_dir(chat_dir)
        media_dir = chat_dir / media_layout.MEDIA_DIRNAME
        temp_dir = media_dir / TEMP_DIRNAME
        ensure_private_subdir(media_dir)
        ensure_private_subdir(temp_dir)
        if free_bytes_at(media_dir) - size < MIN_FREE_BYTES:
            raise MirrorCopyRefused("low_disk")
        media_id = secrets.token_hex(12)
        content_path = media_dir / (media_id + PHOTO_EXT)
        record = mirror_sidecar_record(media_id, size, dimensions["width"], dimensions["height"])
        write_atomically(temp_dir, content_path, copy_exactly(source_fd, size))
        try:
            fsync_dir(media_dir)
            encoded = json.dumps(record, ensure_ascii=True, separators=(",", ":")).encode("ascii")
            write_atomically(temp_dir, media_dir / (media_id + media_layout.SIDECAR_SUFFIX),
                             lambda fd: write_all(fd, encoded))
            fsync_dir(media_dir)
        except BaseException:
            unlink_quietly(content_path)
            raise
        return record
    finally:
        os.close(source_fd)


def try_copy_photo(chat_dir: Path, local_path: Optional[str]) -> Optional[Dict[str, Any]]:
    """``copy_photo_into_store``, or None on any refusal or fault (logged by label / class only)."""
    if not local_path:
        return None
    try:
        return copy_photo_into_store(chat_dir, local_path)
    except MirrorCopyRefused as refusal:
        log("webchat mirror: photo not copied (%s)" % refusal.args[0])
    except Exception as copy_error:
        log("webchat mirror: photo copy failed (%s)" % type(copy_error).__name__)
    return None
