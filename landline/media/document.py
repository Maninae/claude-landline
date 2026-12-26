"""Document handling: lazy fetch, zip-archive branch, Claude prompt assembly.

- Documents never form albums; each item dispatches as its own turn.
- The lock gate runs BEFORE any fetch.
- Zip branch: when the sanitized name ends in ``.zip`` AND the deployer wired
  ``ARCHIVE_EXTRACTOR``, the extractor runs and its safe files reach Claude
  in ONE turn (photo-album shape). Failures collapse to a compact notice, no
  dispatch. Subprocess contract: ``landline/media/extract.py``.

Prompt-injection safety (load-bearing):

- Filenames are UNTRUSTED. ``safe_basename`` blocks traversal / NUL / control
  chars but still allows brackets, commas, quotes and angle brackets, enough
  to close a ``[document: ...]`` fragment and inject a fake instruction.
- The on-disk path derives from the sanitized name, so it carries the same
  characters. Both go inside dedicated XML frames (``<document_filename>``,
  ``<document_path>``) with any pre-existing close tag escaped; the outer
  ``[document: ...]`` line is metadata only (size).
- Archive names and every extracted path are neutralized
  (``common.neutralize_for_frame``) before they enter their frames, even
  though the extractor already sanitizes entry names.
- The daemon log is metadata only (chat id, size, mime, counts): never a
  filename, archive name or caption.
"""

import os
import tempfile
from pathlib import Path
from typing import List, Optional, TYPE_CHECKING

from landline.config import (
    ARCHIVE_EXTRACT_TIMEOUT_SECONDS,
    ARCHIVE_EXTRACTOR,
    ARCHIVE_PROMPT_MAX_PATHS,
    DOCUMENT_ALLOWED_EXTENSIONS,
    DOCUMENT_MAX_SIZE_BYTES,
    MEDIA_CACHE_DIR_MODE,
    TELEGRAM_ARCHIVE_DIR,
    TELEGRAM_FILE_DIR,
    USER_NAME,
)
from landline.media.common import clear_acks, file_timestamp, format_size, neutralize_for_frame
from landline.media.extract import extract_archive
from landline.media.filenames import safe_basename
from landline.runtime.logging import log
from landline.runtime.prompt_guard import neutralize_caption_text
from landline.runtime.source_tag import prefix_source_tag
from landline.runtime.owner_mirror import mirror_file_item
from landline.runtime.state import log_conversation
from landline.transport.base import InboundItem

if TYPE_CHECKING:  # pragma: no cover - typing-only
    from landline.orchestrator.daemon import LandlineDaemon

# Every frame tag built around attacker-influenced text, openers AND closers,
# so a bare ``<archive_contents>`` cannot fake a re-open of the frame.
_FRAME_TAGS = (
    "</document_path>", "<document_path>",
    "</archive_contents>", "<archive_contents>",
    "</archive_filename>", "<archive_filename>",
    "</document_filename>", "<document_filename>",
)


def process_document_batch(daemon: "LandlineDaemon", items: List[InboundItem]) -> None:
    """Fetch each document and dispatch it with an XML-delimited prompt.

    One batch-level lock gate (one LOCKED_HELP per batch); a locked batch
    clears 👀 on every item.
    """
    if not items:
        return
    if daemon._check_lock_gate(items):
        clear_acks(daemon, items)
        return
    for item in items:
        dispatch_document(daemon, item)


def _neutralize_for_frame(text: str) -> str:
    """``common.neutralize_for_frame`` over the document/archive frame tags."""
    return neutralize_for_frame(text, _FRAME_TAGS)


def _is_zip(sanitized: str) -> bool:
    """True iff the sanitized basename ends with ``.zip`` (case-insensitive)."""
    return sanitized.lower().endswith(".zip")


def _make_archive_extract_dir(safe_name: str, ts: str) -> Path:
    """Atomically create a fresh 0o700 extraction dir and return it.

    Layout: ``TELEGRAM_ARCHIVE_DIR/<ts>_<stem>_<random>/``.

    - ``mkdtemp`` makes same-second archives from one batch get distinct dirs
      (``exist_ok=True`` would silently reuse a foreign dir).
    - The parent is created at 0o700 first; ``mkdtemp`` refuses a missing one.
      The explicit chmods are defense-in-depth.
    - The dir's mtime bumps on child adds, so ``sweep_media_caches`` treats
      each archive dir as one unit.
    """
    stem = os.path.splitext(safe_name)[0] or "archive"
    TELEGRAM_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True, mode=MEDIA_CACHE_DIR_MODE)
    try:
        os.chmod(str(TELEGRAM_ARCHIVE_DIR), MEDIA_CACHE_DIR_MODE)
    except OSError:
        pass
    dest = tempfile.mkdtemp(prefix="%s_%s_" % (ts, stem), dir=str(TELEGRAM_ARCHIVE_DIR))
    try:
        os.chmod(dest, MEDIA_CACHE_DIR_MODE)
    except OSError:
        pass
    return Path(dest)


def _archive_failure_notice(error_class: str) -> str:
    """Map an extract-error slug to a compact user notice.

    - ``rejected``: the extractor's structural refusal (traversal, size bomb,
      symlink). The specific reason is never surfaced.
    - ``timeout``: wall clock exceeded.
    - ``extractor_missing``: configured but the binary is gone (operator cue).
    - anything else (``tool_error``, ``bad_manifest``, ``unknown``): generic.
    """
    if error_class == "rejected":
        return "(Couldn't open that zip — it looked unsafe.)"
    if error_class == "timeout":
        return "(That zip took too long to open.)"
    if error_class == "extractor_missing":
        return "(Zip support isn't set up right now.)"
    return "(Couldn't open that zip.)"


def _build_archive_prompt(
    safe_name: str, extracted_paths: List[str], caption: Optional[str],
) -> str:
    """Assemble the multi-path Claude prompt for one archive.

    - The archive name is neutralized everywhere it appears (header and the
      ``<archive_filename>`` slot); every path is neutralized before it is
      wrapped in ``<document_path>``.
    - At most ``ARCHIVE_PROMPT_MAX_PATHS`` paths render; the rest collapse to
      one tail line so the model still sees the archive's shape.
    """
    total = len(extracted_paths)
    visible = extracted_paths[:ARCHIVE_PROMPT_MAX_PATHS]
    omitted = total - len(visible)

    neutral_name = _neutralize_for_frame(safe_name)
    escaped_path_lines: List[str] = [
        "  <document_path>%s</document_path>" % _neutralize_for_frame(p)
        for p in visible
    ]
    if omitted > 0:
        escaped_path_lines.append(
            "  (%d more file(s) omitted — prompt cap %d)"
            % (omitted, ARCHIVE_PROMPT_MAX_PATHS)
        )
    contents_block = (
        "<archive_contents>\n%s\n</archive_contents>" % "\n".join(escaped_path_lines)
    )
    header = "[archive: %s, %d file(s)]" % (neutral_name, total)
    frame = (
        "%s\n<archive_filename>%s</archive_filename>\n%s"
        % (header, neutral_name, contents_block)
    )
    if caption:
        return "%s\n\n%s" % (neutralize_caption_text(caption), frame)
    return "%s sent a zip archive:\n\n%s" % (USER_NAME, frame)


def _send_notice_and_commit(
    daemon: "LandlineDaemon", item: InboundItem, notice: str, context_slug: str,
) -> None:
    """Send an archive notice, then clear 👀 and commit.

    - A failed send logs metadata and re-raises WITHOUT committing: item
      isolation retries the item, then dead-letters it (never stranded).
    """
    try:
        daemon._sink_for_item(item).send_text(notice)
    except Exception as send_error:
        log(
            "Archive notice send failed (chat=%s, ctx=%s, exc=%s); retrying the item"
            % (item.conversation_id, context_slug, type(send_error).__name__)
        )
        raise
    clear_acks(daemon, [item])
    daemon._commit_item(item)


def _dispatch_archive(
    daemon: "LandlineDaemon",
    item: InboundItem,
    local_archive_path: str,
    sanitized: str,
    file_size: int,
) -> None:
    """Extract the archive and dispatch its safe files as one Claude turn.

    - Non-empty extraction: one ``_inject_and_dispatch`` with the multi-path prompt.
    - Empty extraction or any failure class: mapped notice, no dispatch,
      then clear 👀 + commit via ``_send_notice_and_commit``.
    """
    chat_id = item.conversation_id
    try:
        extract_dir = _make_archive_extract_dir(sanitized, file_timestamp())
    except Exception as dir_err:
        log(
            "Archive extract-dir prep failed (chat=%s, size=%d, exc=%s)"
            % (chat_id, file_size, type(dir_err).__name__)
        )
        _send_notice_and_commit(daemon, item, _archive_failure_notice("tool_error"), "dir_prep")
        return

    result = extract_archive(
        local_archive_path,
        ARCHIVE_EXTRACTOR,
        extract_dir,
        ARCHIVE_EXTRACT_TIMEOUT_SECONDS,
    )

    if not result.ok:
        # The extractor wrapper already logged its own metadata line.
        log(
            "Archive dispatch: extract failed (chat=%s, error=%s)"
            % (chat_id, result.error)
        )
        _send_notice_and_commit(
            daemon, item,
            _archive_failure_notice(result.error or ""),
            "extract_fail_%s" % (result.error or "unknown"),
        )
        return

    if not result.extracted_paths:
        log(
            "Archive dispatch: empty extraction (chat=%s, skipped=%d)"
            % (chat_id, result.skipped_count)
        )
        _send_notice_and_commit(
            daemon, item,
            "(That zip didn't contain any supported file types.)",
            "empty",
        )
        return

    prompt_text = prefix_source_tag(
        _build_archive_prompt(sanitized, result.extracted_paths, item.text), [item],
    )

    total_paths = len(result.extracted_paths)
    if total_paths > ARCHIVE_PROMPT_MAX_PATHS:
        log(
            "Archive prompt truncated (chat=%s, total=%d, cap=%d)"
            % (chat_id, total_paths, ARCHIVE_PROMPT_MAX_PATHS)
        )
    log(
        "Archive prompt: chat=%s files=%d skipped=%d"
        % (chat_id, total_paths, result.skipped_count)
    )
    log_conversation(
        USER_NAME,
        "[archive] <archive_filename>%s</archive_filename> (%d file(s))" % (
            _neutralize_for_frame(sanitized), total_paths,
        ),
    )
    daemon._inject_and_dispatch(prompt_text, [item])


def dispatch_document(daemon: "LandlineDaemon", item: InboundItem) -> None:
    """Fetch one document and hand it to Claude as a file path.

    Zip branch: sanitized name ends in ``.zip`` AND ``ARCHIVE_EXTRACTOR`` is
    wired, so delegate to ``_dispatch_archive``. Otherwise the single-doc frame.
    """
    # Per-item re-check: the batch-level gate may have raced a lock transition.
    if daemon._check_lock_gate([item]):
        clear_acks(daemon, [item])
        return
    mirror_file_item(daemon, item, "document")

    chat_id = item.conversation_id
    media = item.media[0] if item.media else None
    raw_name = (media.original_filename if media else None) or ""
    file_size = int((media.size_bytes if media else None) or 0)

    sanitized = safe_basename(raw_name, DOCUMENT_ALLOWED_EXTENSIONS)
    if not sanitized or media is None:
        # The core classifier filters first; this is the belt-and-suspenders gate.
        log(
            "Document dispatch rejected — unsafe basename "
            "(chat=%s, size=%d bytes)" % (chat_id, file_size)
        )
        daemon._sink_for_item(item).send_text("(That document type isn't supported.)")
        clear_acks(daemon, [item])
        daemon._commit_item(item)
        return

    local_path = daemon._fetch_media(
        item,
        media,
        f"{file_timestamp()}_{sanitized}",
        target_dir=TELEGRAM_FILE_DIR,
        size_cap=DOCUMENT_MAX_SIZE_BYTES,
    )
    if not local_path:
        mime_type = media.mime_type or "unknown"
        log(
            "Document download failed (chat=%s, size=%d bytes, mime=%s)"
            % (chat_id, file_size, mime_type)
        )
        daemon._sink_for_item(item).send_text(
            "(Failed to download the document — please try again.)",
        )
        clear_acks(daemon, [item])
        daemon._commit_item(item)
        return

    # The core's extension gate already blocks .zip when ARCHIVE_EXTRACTOR is
    # None; the second condition is belt-and-suspenders.
    if _is_zip(sanitized) and ARCHIVE_EXTRACTOR:
        _dispatch_archive(daemon, item, local_path, sanitized, file_size)
        return

    caption = item.text
    size_display = format_size(file_size) if file_size else "unknown size"
    safe_name = _neutralize_for_frame(sanitized)
    safe_path = _neutralize_for_frame(local_path)
    path_section = (
        f"[document: {size_display}]\n"
        f"<document_filename>{safe_name}</document_filename>\n"
        f"<document_path>{safe_path}</document_path>"
    )
    if caption:
        prompt_text = f"{neutralize_caption_text(caption)}\n\n{path_section}"
    else:
        prompt_text = f"{USER_NAME} sent a document:\n\n{path_section}"
    prompt_text = prefix_source_tag(prompt_text, [item])

    # The daemon log stays metadata-only. The sanitized name may go to the
    # 0600 dialogue log, in the same delimited shape as the prompt so a
    # fresh-session replay keeps the injection guard.
    log("Document prompt: chat=%s size=%s" % (chat_id, size_display))
    log_conversation(
        USER_NAME,
        f"[document] <document_filename>{safe_name}</document_filename>",
    )
    daemon._inject_and_dispatch(prompt_text, [item])
