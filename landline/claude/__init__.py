"""Claude streaming engine: facade over the sub-modules.

The implementation is split across focused sibling modules:

  * `landline.claude.tool_status` — tool_use → structured ``StatusLine``
  * `landline.claude.sender`      — `StreamSender` + worker loop + queue constants
  * `landline.claude.registry`    — per-conversation long-lived sender registry + notice routing
  * `landline.claude.persistent`  — `PersistentClaude` subprocess manager + singleton
  * `landline.claude.pump`        — per-process persistent stdout reader (turn demux)
  * `landline.claude.streaming`   — `run_claude_streaming` + `ClaudeStreamShutdownHook`
  * `landline.claude.dispatch`    — `ClaudeDispatcher` (rate limit, backoff, finalize)

Nothing here imports a messaging backend: all output goes through a ``Sink``
(``landline.transport.base``).

This module is the canonical patch surface: the dispatcher, streaming and
the pump resolve ``_get_persistent_claude``, ``_get_or_create_sender`` and
``try_enqueue_or_send`` through it at call time, so
``patch("landline.claude.<name>")`` intercepts them. ``_senders`` /
``_senders_lock`` are the SAME objects as the registry's, so test mutations
land on the real registry. ``log`` is re-exported so
``patch("landline.claude.log")`` intercepts the registry's log calls.
"""

from landline.runtime.logging import log  # noqa: F401

from landline.claude.tool_status import (  # noqa: F401
    _extract_text_blocks,
    _format_tool_status,
    _shorten_path,
)

from landline.claude.sender import (  # noqa: F401
    StreamSender,
    _ENTRY_STATUS,
    _ENTRY_TEXT,
)

from landline.claude.registry import (  # noqa: F401
    _close_all_senders,
    _get_or_create_sender,
    _senders,
    _senders_lock,
    try_enqueue_chat_notice,
    try_enqueue_or_send,
)

from landline.claude.persistent import (  # noqa: F401
    PersistentClaude,
    _get_persistent_claude,
)

from landline.claude.streaming import (  # noqa: F401
    ClaudeStreamShutdownHook,
    run_claude_streaming,
)
