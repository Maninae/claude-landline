"""Test helpers for code that talks to a ``Sink``.

Most core tests used to assert on Telegram wire callables
(``send_response(token, chat_id, text)``, ``send_html(token, chat_id, html)``,
``send_typing(token, chat_id)``). Wrapping those same mocks in a real
``TelegramSink`` keeps every such assertion valid and proves the sink renders
exactly what the old code sent.
"""

from typing import Any, Optional
from unittest.mock import MagicMock

from landline.transport.base import StatusKind, StatusLine
from landline.transport.telegram.sink import TelegramSink


def make_telegram_sink(
    token: str = "tok",
    chat_id: str = "123",
    send_response: Optional[Any] = None,
    send_html: Optional[Any] = None,
    send_typing: Optional[Any] = None,
) -> TelegramSink:
    """A ``TelegramSink`` over mocks (fresh ``MagicMock`` for any not given).

    The mocks stay reachable as ``sink._send_response`` / ``sink._send_html``
    / ``sink._send_typing``.
    """
    return TelegramSink(
        token, chat_id,
        send_response if send_response is not None else MagicMock(),
        send_html if send_html is not None else MagicMock(),
        send_typing if send_typing is not None else MagicMock(),
    )


def raw_status(html: str) -> StatusLine:
    """A TOOL line the Telegram sink inserts verbatim (renders as ``html``)."""
    return StatusLine(StatusKind.TOOL, label=html)
