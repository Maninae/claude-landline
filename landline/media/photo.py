"""Photo handling: album grouping, lazy fetch, Claude prompt assembly.

- Photo items sharing ``media_group_id`` are an album (one UI message, many
  inbound items) and dispatch as ONE turn; standalone photos dispatch alone.
- Each item carries only the largest size (the transport picks it).
- The lock gate runs BEFORE any fetch: a locked session must not leave jpegs
  in the cache.
- After the fetches, the album is handed to a mirroring sink once
  (``runtime.owner_mirror``), before any reply.
- Talks to the daemon only through the core host API (``_check_lock_gate``,
  ``_fetch_media``, ``_sink_for_item``, ``_commit_item``, ``_ack``,
  ``_inject_and_dispatch``).
"""

from typing import Dict, List, Optional, TYPE_CHECKING

from landline.config import TELEGRAM_FILE_SIZE_LIMIT, USER_NAME
from landline.media.common import clear_acks, file_timestamp
from landline.runtime.logging import log
from landline.runtime.owner_mirror import mirror_photo_group
from landline.runtime.prompt_guard import neutralize_caption_text
from landline.runtime.source_tag import prefix_source_tag
from landline.runtime.state import log_conversation
from landline.transport.base import InboundItem

if TYPE_CHECKING:  # pragma: no cover - typing-only
    from landline.orchestrator.daemon import LandlineDaemon


def process_photo_batch(daemon: "LandlineDaemon", items: List[InboundItem]) -> None:
    """Group photo items into albums and dispatch each group as one turn."""
    groups: Dict[str, List[InboundItem]] = {}
    standalone: List[InboundItem] = []

    for item in items:
        if item.media_group_id:
            groups.setdefault(item.media_group_id, []).append(item)
        else:
            standalone.append(item)

    for item in standalone:
        dispatch_photo_group(daemon, [item])

    for group_items in groups.values():
        dispatch_photo_group(daemon, group_items)


def dispatch_photo_group(daemon: "LandlineDaemon", items: List[InboundItem]) -> None:
    """Fetch one or more photos and send them to Claude as file paths.

    - Oversized photos are skipped; the first non-empty caption wins.
    - Every fetch failing: CLEAR acks, commit all, then the retry notice.
    """
    if daemon._check_lock_gate(items):
        clear_acks(daemon, items)
        return

    downloaded_paths: List[str] = []
    local_path_per_item: List[Optional[str]] = []
    caption: Optional[str] = None

    for item in items:
        if not item.media:
            local_path_per_item.append(None)
            continue
        largest = item.media[0]
        file_size = largest.size_bytes

        if file_size and file_size > TELEGRAM_FILE_SIZE_LIMIT:
            log(f"Photo too large ({file_size} bytes), skipping")
            local_path_per_item.append(None)
            continue

        filename = f"{file_timestamp()}_{len(downloaded_paths)}.jpg"
        local_path = daemon._fetch_media(item, largest, filename)
        local_path_per_item.append(local_path or None)
        if local_path:
            downloaded_paths.append(local_path)

        if not caption and item.text:
            caption = item.text

    # One mirrored message per album, before any reply (a photo not fetched shows as a placeholder).
    mirror_photo_group(daemon, items, local_path_per_item,
                       next((item.text for item in items if item.text), None))

    if not downloaded_paths:
        log("All photo downloads failed in group")
        clear_acks(daemon, items)
        for item in items:
            daemon._commit_item(item)
        daemon._sink_for_item(items[0]).send_text(
            "(Failed to download the image. Please try sending it again.)",
        )
        return

    if len(downloaded_paths) == 1:
        path_section = f"[Image saved at: {downloaded_paths[0]}]"
        default_caption = f"{USER_NAME} sent this image:"
    else:
        path_lines = "\n".join(f"  - {p}" for p in downloaded_paths)
        path_section = f"[Images saved at:\n{path_lines}]"
        default_caption = f"{USER_NAME} sent {len(downloaded_paths)} images:"

    # The caption is owner text: it must not fake a header line or frame.
    prompt_caption = neutralize_caption_text(caption) if caption else default_caption
    prompt_text = prefix_source_tag(f"{prompt_caption}\n\n{path_section}", items)

    log(f"Photo prompt: {len(downloaded_paths)} image(s), caption_chars={len(prompt_caption)}")
    log_conversation(USER_NAME, f"[photo] {prompt_caption}")

    # Acks only THIS group's items (album: all photos; standalone: one).
    daemon._inject_and_dispatch(prompt_text, items)
