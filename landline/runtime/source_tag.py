"""Source tags: tell the Claude session which transport an owner message came from.

Every owner message the session sees carries ``[via telegram]`` or ``[via web]``
so the assistant can tell Telegram from the web chat (they share one session).

- Only the prompt text changes: transcripts (``log_conversation``), daemon logs
  and every outbound reply stay untouched.
- Text turns put the tag in each message's header (``coalesce_messages``);
  media turns (photo, voice, document, video) put it on its own first line.
- Non-owner inputs (inject-queue reports, restart continuation) carry no tag.
- The label map is display text only, keyed by ``InboundItem.transport_name``;
  an unmapped transport shows its own name, so a new backend is never untagged
  (a test pins the map to ``transport.registry.KNOWN_TRANSPORT_NAMES``). The
  core still never imports a backend.

Python 3.9, stdlib only.
"""

from typing import Dict, List, Sequence

from landline.transport.base import InboundItem

SOURCE_LABEL_BY_TRANSPORT_NAME: Dict[str, str] = {
    "telegram": "telegram",
    "webchat": "web",
}


def source_tag_for_transport(transport_name: str) -> str:
    """``[via <label>]`` for one transport name (``"webchat"`` -> ``[via web]``)."""
    label = SOURCE_LABEL_BY_TRANSPORT_NAME.get(transport_name, transport_name)
    return "[via %s]" % label


def source_tag_for_items(items: Sequence[InboundItem]) -> str:
    """One tag covering ``items``, "" when there are none.

    - Each transport is listed once, in arrival order. A media dispatch holds
      one conversation, so in practice this is a single tag.
    """
    tags: List[str] = []
    for item in items:
        tag = source_tag_for_transport(item.transport_name)
        if tag not in tags:
            tags.append(tag)
    return " ".join(tags)


def prefix_source_tag(prompt_text: str, items: Sequence[InboundItem]) -> str:
    """``prompt_text`` with the items' source tag on its own first line."""
    tag = source_tag_for_items(items)
    return "%s\n%s" % (tag, prompt_text) if tag else prompt_text
