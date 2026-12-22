"""Transport registry: the one place that maps a transport name to its backend.

- ``KNOWN_TRANSPORT_NAMES`` is what ``landline.config`` validates the
  ``transports`` / ``primary_transport`` keys against.
- ``build_transports(names, context)`` constructs the configured backends in
  order; ``__main__`` hands it to ``LandlineDaemon`` as the transport factory.
- Each builder imports its backend inside the function: ``landline.config``
  imports this module, and every backend imports ``landline.config``, so a
  top-level backend import would be a hard import cycle. It also keeps the
  core (which never imports a backend) free of Telegram modules.

Python 3.9, stdlib only.
"""

from typing import Callable, Dict, List, Sequence

from landline.transport.base import Transport, TransportContext

TELEGRAM_TRANSPORT_NAME = "telegram"
WEBCHAT_TRANSPORT_NAME = "webchat"


def build_telegram_transport(context: TransportContext) -> Transport:
    """The Telegram bot backend wired to the real wire senders and allowlist."""
    from landline.transport.telegram import send_html, send_response, send_typing
    from landline.transport.telegram.adapter import TelegramTransport
    from landline.transport.telegram.guard import is_allowed, reject_message

    return TelegramTransport(
        context,
        send_response_fn=send_response,
        send_typing_fn=send_typing,
        send_html_fn=send_html,
        guard_fn=is_allowed,
        reject_fn=reject_message,
    )


def build_webchat_transport(context: TransportContext) -> Transport:
    """The web chat backend over the private chat dir shared with the web app."""
    from landline import config
    from landline.transport.webchat.transport import WebChatTransport

    return WebChatTransport(
        context,
        chat_dir=config.WEBCHAT_STATE_DIR,
        poll_ms=config.WEBCHAT_POLL_MS,
    )


TRANSPORT_BUILDERS: Dict[str, Callable[[TransportContext], Transport]] = {
    TELEGRAM_TRANSPORT_NAME: build_telegram_transport,
    WEBCHAT_TRANSPORT_NAME: build_webchat_transport,
}

KNOWN_TRANSPORT_NAMES = tuple(TRANSPORT_BUILDERS)


def build_transports(names: Sequence[str], context: TransportContext) -> List[Transport]:
    """Construct one transport per configured name, in order.

    Raises:
        KeyError: for a name the registry does not know (config validation
            normally rejects it first).
    """
    return [TRANSPORT_BUILDERS[name](context) for name in names]
