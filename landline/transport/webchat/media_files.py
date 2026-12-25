"""Reading the web app's media store: the document name from a sidecar, and a safe local copy.

Landline never writes ``<chat_dir>/media/``; the web app owns it (layout in
``media_layout``). Two reads happen here:

- ``read_document_name`` (drain time): the sanitized client filename from the
  sidecar, re-checked against the store's own rules; None when anything is off
  (the caller falls back to ``document<ext>``).
- ``copy_media_to_cache`` (``WebChatTransport.fetch_media``): copy, never move
  (the web app still serves the file), one content file into a Landline cache.

Safety:
- ``media_id`` regex-checked before any path is built; ``media/`` must be a
  real dir we own with no group/other bits.
- Sources open with ``O_NOFOLLOW | O_NONBLOCK`` and must be regular files we
  own; content must fit both the caller's cap and the kind's cap, checked on
  ``fstat`` and again while copying (a file growing under us is refused), and
  a copy that ends at any size other than the one measured at open is refused.
- A copy that would leave less than ``CACHE_MIN_FREE_BYTES`` free on the cache's
  filesystem is refused (``low_disk``), the same floor the web app keeps for uploads.
- The destination name is a bare basename (no separators, not ``.``/``..``,
  no NUL); the copy goes to a 0600 temp file (``O_EXCL | O_NOFOLLOW``) in the
  0700 target dir, then ``os.replace``; a failure removes the temp file.
- Logs carry exception class names and the kind only: never names or paths
  inside the store beyond the cache dir.

Python 3.9, stdlib only.
"""

import json
import os
import secrets
import stat
from pathlib import Path
from typing import Optional

from landline.config import MEDIA_CACHE_DIR_MODE
from landline.runtime.logging import log
from landline.transport.base import MediaRef
from landline.transport.webchat import media_layout

# Free space a copy must leave on the cache filesystem (the web app's upload floor).
CACHE_MIN_FREE_BYTES = 5 * 1024 * 1024 * 1024

MAX_SIDECAR_BYTES = 16 * 1024
COPY_CHUNK_BYTES = 64 * 1024
CACHE_FILE_MODE = 0o600


class MediaUnavailable(Exception):
    """A store file that must not be read; ``args[0]`` is a fixed label (never a name)."""


def media_dir_of(chat_dir: Path) -> Path:
    """``<chat_dir>/media`` after checking it is a private real dir we own."""
    media_dir = Path(chat_dir) / media_layout.MEDIA_DIRNAME
    info = os.lstat(str(media_dir))
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise MediaUnavailable("media_dir_not_dir")
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise MediaUnavailable("media_dir_not_private")
    return media_dir


def open_own_regular_file(path: Path) -> int:
    """fd of a regular file we own, opened without following a symlink; caller closes it."""
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        raise MediaUnavailable("missing") from None
    except OSError:
        raise MediaUnavailable("not_regular_file") from None   # ELOOP for a symlink
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise MediaUnavailable("not_regular_file")
        if info.st_uid != os.getuid():
            raise MediaUnavailable("foreign_owner")
    except BaseException:
        os.close(fd)
        raise
    return fd


def read_sidecar(chat_dir: Path, media_id: str) -> dict:
    """The sidecar dict for ``media_id`` (bounded strict JSON object whose id matches)."""
    if not media_layout.is_media_id(media_id):
        raise MediaUnavailable("bad_media_id")
    media_dir = media_dir_of(chat_dir)
    fd = open_own_regular_file(media_dir / (media_id + media_layout.SIDECAR_SUFFIX))
    try:
        if os.fstat(fd).st_size > MAX_SIDECAR_BYTES:
            raise MediaUnavailable("sidecar_oversize")
        raw_bytes = os.read(fd, MAX_SIDECAR_BYTES + 1)
    finally:
        os.close(fd)
    if len(raw_bytes) > MAX_SIDECAR_BYTES:
        raise MediaUnavailable("sidecar_oversize")
    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except ValueError:   # UnicodeDecodeError is a ValueError too
        raise MediaUnavailable("sidecar_bad_json") from None
    if not isinstance(payload, dict) or payload.get("media_id") != media_id:
        raise MediaUnavailable("sidecar_mismatch")
    return payload


def read_document_name(chat_dir: Path, media_id: str, ext: str) -> Optional[str]:
    """The sidecar's sanitized ``name`` for a document, or None (never raises).

    None unless the sidecar is a document with this ``ext``, its name matches
    the store's charset and length, does not start with a dot, and ends in
    the same extension (so the name and the content file always agree).
    """
    try:
        sidecar = read_sidecar(chat_dir, media_id)
    except Exception as read_error:
        if not isinstance(read_error, MediaUnavailable):
            log("webchat: document sidecar read failed: %s" % type(read_error).__name__)
        return None
    name = sidecar.get("name")
    if sidecar.get("kind") != media_layout.KIND_DOCUMENT or sidecar.get("ext") != ext:
        return None
    if not isinstance(name, str) or not media_layout.DOCUMENT_NAME_PATTERN.fullmatch(name):
        return None
    if name.startswith(".") or os.path.splitext(name)[1].lower() != ext:
        return None
    return name


def is_bare_basename(name: str) -> bool:
    """True for a plain file name: no separators, no NUL, not empty / ``.`` / ``..``."""
    if not isinstance(name, str) or name in ("", ".", ".."):
        return False
    return "/" not in name and "\\" not in name and "\x00" not in name and os.path.basename(name) == name


def free_bytes_at(directory: Path) -> int:
    """Bytes an unprivileged writer may still use on ``directory``'s filesystem."""
    info = os.statvfs(str(directory))
    return info.f_bavail * info.f_frsize


def prepare_cache_dir(target_dir: Path) -> None:
    """Create ``target_dir`` 0700 if missing; refuse a symlink or a dir we do not own."""
    target_dir.mkdir(parents=True, exist_ok=True, mode=MEDIA_CACHE_DIR_MODE)
    info = os.lstat(str(target_dir))
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise MediaUnavailable("cache_dir_not_dir")
    if info.st_uid != os.getuid():
        raise MediaUnavailable("cache_dir_foreign_owner")
    if stat.S_IMODE(info.st_mode) != MEDIA_CACHE_DIR_MODE:
        os.chmod(str(target_dir), MEDIA_CACHE_DIR_MODE)


def copy_media_to_cache(
    chat_dir: Path,
    kind: str,
    media_id: str,
    ext: str,
    dest_filename: str,
    target_dir: Path,
    size_cap: Optional[int],
) -> str:
    """Copy ``media/<media_id><ext>`` to ``target_dir/dest_filename``; returns the path.

    Raises:
        MediaUnavailable: for any refusal (fixed label); OSError for an I/O fault.
    """
    if not media_layout.is_media_id(media_id):
        raise MediaUnavailable("bad_media_id")
    if (kind not in media_layout.MEDIA_KINDS
            or ext not in {pair_ext for _, pair_ext in media_layout.ALLOWED_PAIRS[kind]}):
        raise MediaUnavailable("bad_kind")
    if not is_bare_basename(dest_filename):
        raise MediaUnavailable("bad_dest_name")
    byte_cap = media_layout.MEDIA_SIZE_CAPS[kind]
    if size_cap is not None:
        byte_cap = min(byte_cap, int(size_cap))
    media_dir = media_dir_of(chat_dir)
    source_fd = open_own_regular_file(media_dir / (media_id + ext))
    try:
        size_at_open = os.fstat(source_fd).st_size
        if size_at_open > byte_cap:
            raise MediaUnavailable("oversize")
        prepare_cache_dir(Path(target_dir))
        if free_bytes_at(Path(target_dir)) - size_at_open < CACHE_MIN_FREE_BYTES:
            raise MediaUnavailable("low_disk")
        return copy_fd_into(source_fd, Path(target_dir), dest_filename, byte_cap, expected_size=size_at_open)
    finally:
        os.close(source_fd)


def copy_fd_into(
    source_fd: int, target_dir: Path, dest_filename: str, byte_cap: int, expected_size: Optional[int] = None,
) -> str:
    """Stream ``source_fd`` into a private temp file, then rename it to ``dest_filename``.

    - More than ``byte_cap`` bytes: refused (``oversize``) mid-copy.
    - ``expected_size`` (the size measured at open): a copy that ends short of it,
      or past it, is refused (``size_changed``); the partial temp file is removed.
    """
    temp_path = target_dir / (".%s.part" % secrets.token_hex(8))
    final_path = target_dir / dest_filename
    dest_fd = os.open(str(temp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, CACHE_FILE_MODE)
    try:
        try:
            os.fchmod(dest_fd, CACHE_FILE_MODE)
            copied = 0
            while True:
                chunk = os.read(source_fd, COPY_CHUNK_BYTES)
                if not chunk:
                    break
                copied += len(chunk)
                if copied > byte_cap:
                    raise MediaUnavailable("oversize")
                view = memoryview(chunk)
                while view:
                    written = os.write(dest_fd, view)
                    view = view[written:]
            if expected_size is not None and copied != expected_size:
                raise MediaUnavailable("size_changed")
        finally:
            os.close(dest_fd)
        os.replace(str(temp_path), str(final_path))
    except BaseException:
        try:
            os.unlink(str(temp_path))
        except OSError:
            pass
        raise
    return str(final_path)


def media_ext_for(kind: Optional[str], media: MediaRef) -> Optional[str]:
    """The content file's extension for a web ``MediaRef``, or None when it is not a valid pair.

    A document's extension comes from its ``original_filename`` (the sidecar
    name or ``document<ext>``, both ending in the stored extension); every
    other kind's from its fixed mime.
    """
    if kind is None:
        return None
    pairs = media_layout.ALLOWED_PAIRS[kind]
    if kind == media_layout.KIND_DOCUMENT:
        ext = os.path.splitext(media.original_filename or "")[1].lower()
        mime = media_layout.DOCUMENT_MIME_BY_EXT.get(ext)
        return ext if mime is not None and (mime, ext) in pairs else None
    for pair_mime, pair_ext in pairs:
        if pair_mime == media.mime_type:
            return pair_ext
    return None


def fetch_media_copy(
    chat_dir: Path,
    media: MediaRef,
    dest_filename: str,
    target_dir: Path,
    size_cap: Optional[int],
) -> Optional[str]:
    """``WebChatTransport.fetch_media``: the copied path, or None (logged by kind and class only)."""
    kind: Optional[str] = None
    try:
        kind = media_layout.KIND_BY_SOURCE_FIELD.get(media.source_field)
        ext = media_ext_for(kind, media)
        if kind is None or ext is None:
            raise MediaUnavailable("not_fetchable")
        return copy_media_to_cache(chat_dir, kind, media.ref, ext, dest_filename, target_dir, size_cap)
    except MediaUnavailable as refusal:
        log("webchat: media fetch refused (%s, %s)" % (kind or "unknown", refusal.args[0]))
    except Exception as fetch_error:
        log("webchat: media fetch failed (%s, %s)" % (kind or "unknown", type(fetch_error).__name__))
    return None
