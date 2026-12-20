"""Telegram backend: the first ``landline.transport.base.Transport``.

The package re-exports only the three wire senders ``registry.py`` hands to
``TelegramTransport``. Everything else is imported from its owning module:

- ``adapter``: ``TelegramTransport`` (poller, cursor, skips, /pause fast path).
- ``parse``: pure update -> ``InboundItem`` classification.
- ``sink``: ``TelegramSink`` (status/notice HTML, reactions as acks).
- ``health``: network-outage latch + in-process poller swap.
- ``transport``: HTTP path (``send_response``, retry, 429, spool hand-off).
- ``chunker``: markdown + tag-aware HTML chunkers and ``send_html``.
- ``typing``, ``download``, ``reactions``, ``spool``, ``poller``, ``guard``, ``fmt``.

``landline.telegram_fmt`` (the out-of-tree formatter import path) re-exports
``fmt`` directly, not through this package.
"""

from landline.transport.telegram.chunker import send_html
from landline.transport.telegram.transport import send_response
from landline.transport.telegram.typing import send_typing

__all__ = ["send_html", "send_response", "send_typing"]
