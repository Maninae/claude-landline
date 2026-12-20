"""Telegram transport identity: its name and what its wire can render.

A leaf module so ``adapter`` (the transport) and ``sink`` (per-chat output)
can both import it without importing each other's dependencies.
"""

from landline.transport.base import TransportCapabilities

TRANSPORT_NAME = "telegram"

TELEGRAM_CAPABILITIES = TransportCapabilities(
    max_message_chars=4096,
    markup="telegram_html",
    renders_tables=False,
    streams_deltas=False,
    supports_ack_reactions=True,
    can_send_media=False,
    push_when_away=False,
)
