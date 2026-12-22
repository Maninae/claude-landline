"""Web chat transport identity: its name, fixed ids, and what the web client renders.

A leaf module so ``transport`` (inbound spool) and ``sink`` (event log output)
can share it without importing each other.
"""

from landline.transport.base import TransportCapabilities

TRANSPORT_NAME = "webchat"

# One owner, one conversation: the web app's passphrase gate is the owner proof
# and the spool dir is private to the running user.
OWNER_CONVERSATION_ID = "owner"
SENDER_IDENTITY = "webapp"

# ``origin`` stamped on every event this transport appends to the chat log.
EVENT_ORIGIN = TRANSPORT_NAME

WEBCHAT_CAPABILITIES = TransportCapabilities(
    max_message_chars=64000,
    markup="markdown",
    renders_tables=True,
    streams_deltas=False,
    supports_ack_reactions=True,
    can_send_media=False,
    push_when_away=True,
)
