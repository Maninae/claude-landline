# Transports: how messaging plugs into Landline

Messaging is a pluggable backend. The core (lock gate, commands, `/pause`, batching, overflow cap, inject queue, Claude dispatch, ordered output) never imports a backend; it talks to backends only through the types in `landline/transport/base.py`. Telegram (`landline/transport/telegram/`) is the first backend. This page is the onboarding doc for whoever adds the next one (a web chat backend is the planned second).

Read `landline/transport/base.py` alongside this page: it is the pinned contract, and its docstrings are the field-level reference.

## Who owns what

| Layer | Lives in | Owns | Never does |
|---|---|---|---|
| **Core** | `orchestrator/`, `runtime/`, `claude/`, `media/` | Every user-visible rule: unlock gate, lockout, commands, `/pause`, batching and coalescing, overflow cap, inject queue, dispatch, notices and their wording, failure handling, output ordering (`StreamSender`) | Import a backend, read `InboundItem.native`, build backend markup |
| **Transport** (one per backend) | `transport/<name>/` | Receiving inbound traffic, proving it came from the owner identity, turning it into `InboundItem`s, durable commit, lazy media fetch, building `Sink`s, its own health (reconnects, outage alerts) | Decide what a message means beyond its `InboundKind`, send notices of its own (except a reject reply to a non-owner) |
| **Sink** (one per conversation) | `transport/<name>/sink.py` | Rendering core output into the wire format: markdown text, `StatusLine` batches, notices, receipts (`ack`), typing | Reorder or drop output, raise from `ack` / `send_typing` |

Transport-local skips (edits, anonymous senders, non-owner senders, non-message updates) are consumed inside `drain()` and never reach the core.

## The contract types

| Type | What it is | Key fields |
|---|---|---|
| `InboundItem` | One owner-verified inbound unit | `transport_name`, `item_id` (commit key), `conversation_id` (reply target), `sender_identity`, `kind`, `received_at_epoch`, `text` (body, caption, or full command line), `media` (tuple of `MediaRef`), `media_group_id` (album), `ack_ref` (receipt handle or None), `has_unsupported_media`, `native` (backend-private payload; core must not read it) |
| `InboundKind` | Routing kind | `TEXT`, `COMMAND`, `PAUSE`, `PHOTO`, `VOICE`, `DOCUMENT`, `VIDEO`, `UNLOCK_ATTEMPT` (passphrase from a dedicated field, never logged; Telegram never produces it), `UNSUPPORTED` |
| `MediaRef` | A not-yet-fetched attachment; all metadata UNTRUSTED | `ref` (handle for `fetch_media`), `source_field`, `size_bytes`, `mime_type`, `duration_seconds`, `original_filename` (never log it) |
| `StatusLine` | One structured status-bucket entry | `kind` (`TOOL` or `NOTICE`), `label`, `code` (optional monospace detail), `repeat_count` (collapsed duplicates), `level` |
| `AckState` | Receipt state | `RECEIVED`, `DONE`, `CLEARED` |
| `NoticeLevel` | Notice severity | `INFO`, `WARNING` |
| `TransportCapabilities` | What the wire can render | `max_message_chars`, `markup`, `renders_tables`, `streams_deltas`, `supports_ack_reactions`, `can_send_media`, `push_when_away` |
| `TransportHooks` | Callbacks the core hands a transport at `start` | `wake()`, `request_pause(transport_name)` |
| `TransportContext` | Shared core state a transport may persist into | `state` dict, `persist_state(state)` |
| `Transport` | One backend (protocol) | `start`, `signal_stop`, `stop`, `drain`, `has_pending`, `commit_item`, `release_items`, `fetch_media`, `sink_for`, `owner_conversation_id`, `check_health` |
| `Sink` | One conversation's output (protocol) | `conversation_key`, `send_text`, `send_text_delta`, `send_status`, `send_notice`, `send_media`, `send_typing`, `ack`, `turn_boundary` |

## The main loop

`LandlineDaemon.run()` (`orchestrator/daemon.py`) starts every transport with `TransportHooks`, runs the restart continuation, then loops:

```mermaid
flowchart TD
    wake["wait on wake event<br/>(WAKE_WAIT_SECONDS max)"] --> health["transport.check_health()<br/>for each transport"]
    health --> drain["drain() every transport<br/>(skips consumed inside)"]
    drain -->|no items| wake
    drain --> coalesce{"any has_pending()?"}
    coalesce -->|yes| sleep["sleep COALESCENCE_WINDOW_SECONDS<br/>drain again"]
    coalesce -->|no| overflow
    sleep --> overflow["overflow cap<br/>(MAX_QUEUED_UPDATES; notice to owner, then commit dropped)"]
    overflow --> classify["classify_items<br/>(runtime/batch_classifier.py)"]
    classify --> handlers["pause, unlock, commands,<br/>photo / voice / document / video, text<br/>(orchestrator/batch.py, media/)"]
    handlers --> dispatch["ClaudeDispatcher.send_to_claude(text, sink)"]
    dispatch --> sender["StreamSender per conversation_key"]
    sender --> sinkout["Sink.send_text / send_status / send_notice"]
    sinkout --> wake
```

A batch-level exception notifies the owner conversation, then calls `release_items` for every item not yet committed (`_run_one_batch`).

## Invariants

- **Lazy media fetch, after the lock gate.** Handlers call `daemon._fetch_media` only once `_check_lock_gate` passed, so a locked session never leaves downloaded files in a cache.
- **Wake after queue.** A transport calls `hooks.wake()` only after the item is queued where `drain()` will find it.
- **`request_pause` is O(1), any thread, owner-verified.** Call it only for a `/pause` from the owner identity; a stranger's stranded flag would interrupt the operator's next turn. The PAUSE item still arrives through `drain()` too (the core commits or defers it).
- **Commit after notice.** The core sends a notice (unsupported, LOCKED_HELP, overflow, too-long) BEFORE committing the item it answers; a failed send leaves the item uncommitted for redelivery. `commit_item` must be durable before it returns.
- **Release on batch error.** Never bulk-commit on error; uncommitted items are released and must be redelivered.
- **Core never builds markup.** The core hands sinks markdown text, `StatusLine`s, and plain notice text. All HTML (or any other wire markup) is built inside the backend.
- **Unsolicited output goes to the last dispatched sink.** Background-turn output (no dispatched turn) routes through `pump.set_idle_route(sink)`, set on every dispatch, so it lands in the conversation that last spoke.
- **Daemon-initiated output goes to the primary transport's owner conversation** (`primary_transport.sink_for(owner_conversation_id())`): overflow, internal error, restart continuation, a stranded `/pause` with no item.
- **One `StreamSender` per `conversation_key`.** The key must be stable and unique across transports (Telegram: `telegram:<chat_id>`).
- **`ack` and `send_typing` never raise;** other sink methods may raise, and the core's commit decision survives that.

## How Telegram fills the contract

| Contract piece | Telegram implementation |
|---|---|
| `Transport` | `TelegramTransport` (`adapter.py`), built by `registry.build_telegram_transport` |
| Inbound | `BackgroundPoller` long-poll thread (`poller.py`); `parse.parse_update` turns one update into an item or a `ParseSkip` |
| `item_id` / `conversation_id` / `sender_identity` / `ack_ref` | `str(update_id)` / `str(chat.id)` / `str(from.id)` / `str(message_id)` (None if not an int) |
| `received_at_epoch` | `message["date"]`, None when missing or 0 |
| Kind precedence | photo (largest size only), then voice/audio/video_note (in `VOICE_ACCEPT_TYPES`), then bare `video` or `video/*` document, then document, then text (`/pause` → PAUSE, `/...` → COMMAND, empty → UNSUPPORTED) |
| Skips inside `drain()` | No message or an edit: commit silently. Missing chat.id or from.id: log, commit. Guard rejects from.id: log, commit, then `reject_fn` |
| Owner identity | `guard.is_allowed(from.id)` against Keychain `telegram-allowed-chat-ids` (cached, fail-closed); owner conversation is Keychain `telegram-chat-id` |
| `commit_item` | Advance `state["last_update_id"]` (forward only), persist immediately, tell the poller `advance_processed_cursor` |
| `release_items` | Poller `discard_queued_ids` so the next long-poll re-queues them (the dedup set is otherwise never pruned) |
| `fetch_media` | `download.download_file` (`getFile` + byte-capped stream) |
| `/pause` fast path | Poller's `on_update_queued` callback → `_on_update_queued`: text-only parse, guard on from.id, `request_pause("telegram")`, always `wake()` |
| `check_health` | Rate-limited staleness check; `health.swap_poller` replaces a stalled poller in-process, carrying cursor, dedup set, and queued updates. `NetworkOutageLatch` (held by the transport, so it survives swaps) fires one iMessage alert per outage |
| `start` / `stop` | Reclaim orphaned outbound spool files, start `OutboundSpoolReplayer`, then the poller; stop both |
| `Sink` | `TelegramSink` (`sink.py`): `send_text` → `send_response` (markdown → Telegram HTML, chunked, spooled); `send_status` / `send_notice` → `send_html` (pre-built HTML, never the markdown path); `ack` → `reactions` (👀 / 👌 / clear); `send_text_delta` and `turn_boundary` no-op; `send_media` raises |
| Capabilities | 4096 chars, `telegram_html`, no tables, no deltas, ack reactions, no media out, no push |

## Config

| Key in `landline.json` | Default | Meaning |
|---|---|---|
| `transports` | `["telegram"]` | Backends to start, by registry name, in order. Validated against `transport.registry.KNOWN_TRANSPORT_NAMES`; an unknown name fails at startup |
| `primary_transport` | `"telegram"` | Whose owner conversation receives daemon-initiated output. Must be listed in `transports` |

`__main__` passes `build_configured_transports` (which calls `registry.build_transports(config.TRANSPORTS, context)`) to `LandlineDaemon` as its `transport_factory`.

## Adding a backend

1. **Package.** Create `landline/transport/<name>/` with a module docstring and a `CLAUDE.md`. Python 3.9, stdlib only.
2. **Capabilities.** A leaf module with `TRANSPORT_NAME` and a `TransportCapabilities` instance (see `telegram/capabilities.py`), so the transport and sink can share it without import cycles.
3. **Transport class.** Implement every `Transport` method. Run owner verification and content-free skips inside `drain()`; produce `InboundItem`s with typed fields only (put the raw payload in `native`). Make `commit_item` durable (use `TransportContext.persist_state` if you keep a cursor in core state, under a key no other transport uses). Call `hooks.wake()` after queueing; call `hooks.request_pause(name)` only for an owner `/pause`.
4. **Sink class.** Implement every `Sink` method. Pick a `conversation_key` of the form `<name>:<conversation_id>`. Render `StatusLine`s yourself (the "(N times)" suffix for `repeat_count > 1` is the sink's job). `ack` and `send_typing` must swallow their own errors.
5. **Registry entry.** Add a builder to `TRANSPORT_BUILDERS` in `landline/transport/registry.py`. Import the backend inside the builder function: `config` imports the registry, so a top-level backend import is an import cycle.
6. **Config name.** The registry name is what operators put in `transports`; document it in `docs/SETUP.md`.
7. **Tests.** Use `landline/tests/fake_transport.py` as the template for what the core expects (event log of every call, `make_item`). Write unit tests for your parser and sink, plus a test that drives `LandlineDaemon` with your transport the way `test_core_without_telegram.py` drives the fake.
8. **Import boundary.** Extend the static check in `test_core_without_telegram.py` (`TestImportBoundary`) so nothing outside your package (except `registry.py`) imports it, and keep the subprocess check green: importing the core must not pull in any backend.

## Test safety net

| Test | Guards | Rules |
|---|---|---|
| `test_golden_telegram_wire.py` + `golden/telegram_wire_v1.json` | Byte-for-byte Telegram wire output for a scripted session through the whole daemon (main loop, classifier, lock, commands, media, real pump and sender, real senders) | Never edit the JSON, never re-record it to make a change pass. Only `build_daemon_under_test` and `feed_updates` may be re-pointed when internals move |
| `test_core_without_telegram.py` | The core runs against `FakeTransport` alone: lock gate, commands, `/pause`, overflow, batch error, acks, the real `run()` loop; plus two import-boundary checks (subprocess `sys.modules` and a static grep) | Add a case here whenever a core rule changes |
| `fake_transport.py` | In-memory `FakeTransport` / `FakeSink`; every call is recorded as `(event, conversation_or_item_id, payload)` so tests assert order | No backend import allowed |
| `test_telegram_parse.py`, `test_telegram_adapter.py`, `test_telegram_sink.py` | Telegram's side of the contract | |

## Not in Phase 1 (hooks exist, unwired)

- **No web chat backend yet.** `UNLOCK_ATTEMPT` and the `markdown` markup value exist for it; nothing produces them today.
- **`Sink.send_text_delta` and `Sink.turn_boundary` are never called by the core.** `StreamSender` sends whole bubbles. A streaming backend will need the core to call them; Telegram's are no-ops.
- **`Sink.send_media` is unused** (`can_send_media` is False for Telegram).
- **The core does not read `TransportCapabilities` yet.** Chunking and markup are entirely the sink's business today.
- **Out-of-band senders are unchanged.** External delivery scripts still send to Telegram on their own and import the formatter via `landline.telegram_fmt`; iMessage health alerts go through `runtime/notifications.py`. Neither goes through a transport.
- **Telegram-named surfaces in the core stay frozen:** media cache dirs (`cache/telegram_images/`, `cache/telegram_files/`), the "Telegram daemon starting" / "for Telegram re-delivery" log lines, the video handler's 20 MB bot-download notice, and the `last_update_id` state key.
