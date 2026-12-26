"""Transport registry: the one place that maps a transport name to its backend.

- ``KNOWN_TRANSPORT_NAMES`` is what ``landline.config`` validates the
  ``transports`` / ``primary_transport`` keys against.
- ``build_transports(names, context)`` constructs the configured backends in
  order; ``__main__`` hands it to ``LandlineDaemon`` as the transport factory.
- When both ``telegram`` and ``webchat`` are built and ``mirror_telegram`` is on
  (``webchat.mirror_telegram``, default true), the Telegram transport is wrapped
  in ``MirroringTransport`` so its traffic is copied one way into the web chat.
  The web chat transport and its sinks are never wrapped; no other pair is supported.
- Each builder imports its backend inside the function: ``landline.config``
  imports this module, and every backend imports ``landline.config``, so a
  top-level backend import would be a hard import cycle. It also keeps the
  core (which never imports a backend) free of Telegram modules.

Python 3.9, stdlib only.
"""

from typing import Callable, Dict, List, Optional, Sequence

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


def build_transports(
    names: Sequence[str], context: TransportContext, mirror_telegram: Optional[bool] = None,
) -> List[Transport]:
    """Construct one transport per configured name, in order.

    Args:
        mirror_telegram: wrap Telegram in the web chat mirror when both run;
            None reads ``config.WEBCHAT_MIRROR_TELEGRAM``.
    Raises:
        KeyError: for a name the registry does not know (config validation
            normally rejects it first).
    """
    transports = [TRANSPORT_BUILDERS[name](context) for name in names]
    if mirror_telegram is None:
        from landline import config
        mirror_telegram = config.WEBCHAT_MIRROR_TELEGRAM
    if mirror_telegram:
        transports = wrap_telegram_with_web_mirror(transports)
    return transports


def wrap_telegram_with_web_mirror(transports: List[Transport]) -> List[Transport]:
    """Telegram wrapped in ``MirroringTransport`` (mirror: the web chat), when both are present."""
    from landline.transport.mirroring import MirroringTransport   # imports logging -> config: no top-level import

    by_name = {transport.name: transport for transport in transports}
    webchat = by_name.get(WEBCHAT_TRANSPORT_NAME)
    if TELEGRAM_TRANSPORT_NAME not in by_name or webchat is None:
        return transports

    def mirror_factory():
        return webchat.build_mirror(TELEGRAM_TRANSPORT_NAME)

    return [
        MirroringTransport(transport, mirror_factory) if transport.name == TELEGRAM_TRANSPORT_NAME else transport
        for transport in transports
    ]
