# Transports: how messaging plugs into Landline

Messaging is a pluggable backend. The core (lock gate, commands, `/pause`, batching, overflow cap, inject queue, Claude dispatch, ordered output) never imports a backend; it talks to backends only through the types in `landline/transport/base.py`. Two backends exist: Telegram (`landline/transport/telegram/`) and the web chat (`landline/transport/webchat/`). This page is the onboarding doc for whoever adds the next one.

Read `landline/transport/base.py` alongside this page: it is the pinned contract, and its docstrings are the field-level reference.

## Who owns what

| Layer | Lives in | Owns | Never does |
|---|---|---|---|
| **Core** | `orchestrator/`, `runtime/`, `claude/`, `media/` | Every user-visible rule: unlock gate, lockout, commands, `/pause`, batching and coalescing, overflow cap, inject queue, dispatch, notices and their wording, failure handling, output ordering (`StreamSender`) | Import a backend, read `InboundItem.native`, build backend markup |
| **Transport** (one per backend) | `transport/<name>/` | Receiving inbound traffic, proving it came from the owner identity, turning it into `InboundItem`s, durable commit, lazy media fetch, building `Sink`s, its own health (reconnects, outage alerts) | Decide what a message means beyond its `InboundKind`, send notices of its own (except a reject reply to a non-owner) |
| **Sink** (one per conversation) | `transport/<name>/sink.py` | Rendering core output into the wire format: markdown text, `StatusLine` batches, notices, receipts (`ack`), typing, turn start/end markers (`turn_boundary`) | Reorder or drop output, raise from `ack` / `send_typing` / `turn_boundary` |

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
| `TransportHooks` | Callbacks the core hands a transport at `start` | `wake()`, `request_pause(transport_name)`, optional `notify_owner(transport_name, text)` (any thread, never raises: a transport's own health notice to the primary owner conversation, or an out-of-band alert when the reporter is the primary) |
| `TransportContext` | Shared core state a transport may persist into, plus an optional lock read | `state` dict, `persist_state(state)`, `lock_state` (optional `() -> "locked" \| "unlocked"`, expiry applied, read-only and safe from any thread; None in tests; Telegram ignores it; the only lock source a transport may publish) |
| `Transport` | One backend (protocol) | `start`, `signal_stop`, `stop`, `drain`, `has_pending`, `commit_item`, `release_items`, `fetch_media`, `sink_for`, `owner_conversation_id`, `check_health` |
| `Sink` | One conversation's output (protocol) | `conversation_key`, `send_text`, `send_text_delta`, `send_status`, `send_notice`, `send_media`, `send_typing`, `ack`, `turn_boundary`, `send_transcript` |
| `MirroredOwnerMessage` / `MirroredAttachment` | An owner message handed to a mirroring sink's optional `mirror_owner_message` hook (core finds it with `getattr`) | `mirror_id` (`"tg-" + item_id`, album: first item), `text` (raw owner text, never the prompt), `attachments` (`kind`, photo `local_path`, `size_bytes`, `duration_seconds`, document `name`), `is_command`, voice `transcript` / `transcript_failed` |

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

A batch-level exception never bulk-commits or bulk-releases: `_run_one_batch` (`orchestrator/item_isolation.py`) settles each uncommitted item in arrival order, retried alone up to 3 times and then dead-lettered (one notice to its own conversation, then commit), before any later item runs. An item whose side effect already happened is finished (`orchestrator/finished_items.py`): it never runs again in the process, and a failed commit is retried by the main loop between batches with backoff (a dead-lettered one is quarantined with one health alert), never by sleeping on the loop.

## Invariants

- **Lazy media fetch, after the lock gate.** Handlers call `daemon._fetch_media` only once `_check_lock_gate` passed, so a locked session never leaves downloaded files in a cache.
- **Wake after queue.** A transport calls `hooks.wake()` only after the item is queued where `drain()` will find it.
- **`request_pause` is O(1), any thread, owner-verified.** Call it only for a `/pause` from the owner identity; a stranger's stranded flag would interrupt the operator's next turn. The PAUSE item still arrives through `drain()` too (the core commits or defers it).
- **Commit after notice.** The core sends a notice (unsupported, LOCKED_HELP, overflow, too-long) BEFORE committing the item it answers; a failed send raises into item isolation (the overflow notice releases its dropped items instead), so an item always ends committed, released, or isolated. `commit_item` must be durable before it returns, and raise when it is not.
- **Settle in order, dead-letter poison.** Never bulk-commit on error; failed items are settled in arrival order (3 solo attempts, then commit with one notice to their own conversation) before later items run. A transport must never make a later item's commit skip an earlier unsettled one (Telegram: `ContiguousCursor`). Launching commands (`/doctor`, custom) commit before they run.
- **Lock state comes from the core only.** A transport publishes lock state only from `TransportContext.lock_state`; no sink infers it from text.
- **Core never builds markup.** The core hands sinks markdown text, `StatusLine`s, and plain notice text. All HTML (or any other wire markup) is built inside the backend.
- **Background reports go to the turn that launched the work (best effort, never a privacy boundary).** A `system/task_started` (`task_id`) inside a block records that block's sender (at most 256 tasks). A terminal `system/task_notification` (completed / failed / stopped) for a recorded task queues that sender for the NEXT block when it arrives between blocks or inside another conversation's block (Claude Code then reports in a separate block); inside its own sender's block (a foreground subagent) it routes nothing. The next block always claims or drops the queue. A single report on tasks from several conversations goes to the one conversation not on Telegram if there is exactly one, else the idle route. Report-first race: a task that finishes just before a dispatch is reported first in a block without our echo, so a queued report for another conversation opens the next block as the report (only once this process has echoed a message), and the echo hands the block back to the dispatched turn if it turns out to be the message's own. Any other unsolicited output routes through `pump.set_idle_route(sink)` (last dispatched). Inherent limits: a task finishing while another conversation's turn runs tools is FOLDED into that turn by Claude Code (a `<task-notification>` replay, no separate report), so its result can only appear in that turn's reply; and since one Claude session serves both transports, a Telegram reply can carry anything Claude knows from web turns. The only full fix is one Claude session per transport.
- **Daemon-initiated output goes to the primary transport's owner conversation** (`primary_transport.sink_for(owner_conversation_id())`): overflow, internal error, a stranded `/pause` with no item.
- **The restart continuation replies where the restart was asked for.** Every dispatch saves its conversation (`state["last_turn_route"]` = `{transport, conversation_id}`) before the turn starts; the continuation uses that transport's owner conversation when it runs, else the primary owner conversation (`orchestrator/restart.continuation_sink`). Known limit: a restart run by BACKGROUND work (or from an operator's terminal) continues in the conversation of the last DISPATCHED turn, which may be a different one (e.g. a web turn starts the deploy in the background, then a Telegram message arrives before it fires: the continuation replies on Telegram). Fixing it needs the pump thread to persist state, which the daemon does only from the main loop. A continuation kept across a locked start pins its route (`state["restart_continuation_route"]`). A route whose save failed is saved again at the next dispatch; a restart before that (the state file unwritable during the requesting turn) still uses the route last on disk.
- **One `StreamSender` per `conversation_key`.** The key must be stable and unique across transports (Telegram: `telegram:<chat_id>`).
- **`ack`, `send_typing` and `turn_boundary` never raise;** other sink methods may raise, and the core's commit decision survives that (web chat's never do: its writes are queued).
- **Turn boundaries are ordered by the sender.** The pump queues `turn_boundary(turn_id, True)` when a turn block opens (dispatched or unsolicited) and `turn_boundary(turn_id, False)` right after that block's final flush; `StreamSender` flushes both buckets before calling `Sink.turn_boundary`, so a turn's end always lands after its last bubble and status. Every start gets exactly one end (result, zero-turn pseudo-result, EOF, read error). `turn_id` is 12 hex chars. Direct-send paths (LOCKED_HELP, command replies, out-of-band notices) carry no turn.

## How Telegram fills the contract

| Contract piece | Telegram implementation |
|---|---|
| `Transport` | `TelegramTransport` (`adapter.py`), built by `registry.build_telegram_transport` |
| Inbound | `BackgroundPoller` long-poll thread (`poller.py`); `parse.parse_update` turns one update into an item or a `ParseSkip` |
| `item_id` / `conversation_id` / `sender_identity` / `ack_ref` | `str(update_id)` / `str(chat.id)` / `str(from.id)` / `str(message_id)` (None if not an int) |
| `received_at_epoch` | `message["date"]`, None when missing or 0 |
| Kind precedence | photo (largest size only), then voice/audio/video_note (in `VOICE_ACCEPT_TYPES`), then bare `video` or `video/*` document, then document, then text (`/pause` → PAUSE, `/...` → COMMAND, empty → UNSUPPORTED) |
| Skips inside `drain()` | No message or an edit: commit silently. Missing chat.id or from.id (from.id must be a real int): log, commit. Guard rejects from.id: log, commit, then `reject_fn`. Owner `from.id` in a chat other than the owner chat: log by chat id, commit silently |
| Owner identity | `guard.is_allowed(from.id)` against Keychain `telegram-allowed-chat-ids` (cached, fail-closed); owner conversation is Keychain `telegram-chat-id`, compared with `chat.id` as integers; the first owner message from another chat raises one health alert per process |
| `commit_item` | Settle the update in `ContiguousCursor`; advance `state["last_update_id"]` (forward only) only as far as no handed-out update is still uncommitted; a commit that cannot move the cursor is persisted under `state["telegram_settled_ahead"]`; transactional: the settle is planned, persisted, and only then applied, so a failed persist changes nothing in memory and the poller is told `advance_processed_cursor` only after a persist succeeded (`commit_item` then raises `OSError`). At start the settled-ahead ids are seeded back (only a list of int ids above the cursor, at most 200, spread over at most 10000; anything else is ignored with one log line), and a redelivered one is committed as a skip, never re-run; a seeded id moves the cursor only once it is redelivered. Triage that raises 3 times for one update commits it as a skip. A transport-local skip whose commit was not persisted is kept and retried at the top of each drain (every 2 s, in order, never raising; one health alert per streak, at most one per 10 minutes) and never re-triaged. The poll loop waits 1 s after a page that held only already-queued updates, but ONLY in the fault case (skip commits pending, or a full 100-update page): a normal mid-turn page (the running turn's own uncommitted update) is never paced, so messages and `/pause` during a turn arrive at once. A drain that raises puts back only the updates it had not settled yet, each id once, and an update already in the core's hands is never handed out a second time; a failing reject reply never aborts a drain. A failing item commit also sets the pacing hint. **Known gap (pre-existing):** 99 or more messages from anyone during a running turn fill every 100-update page, so the owner's Telegram `/pause` is only seen when the turn ends; the owner gets one health alert per incident (10-minute cool-down) pointing to the web chat Stop. A holdover file that lets the cursor advance is the deferred real fix |
| `release_items` | Poller `discard_queued_ids` so the next long-poll re-queues them (the dedup set is otherwise never pruned) |
| `fetch_media` | `download.download_file` (`getFile` + byte-capped stream) |
| `/pause` fast path | Poller's `on_update_queued` callback → `_on_update_queued`: text-only parse, guard on from.id, `request_pause("telegram")`, always `wake()` |
| `check_health` | Rate-limited staleness check; `health.swap_poller` replaces a stalled poller in-process, carrying cursor, dedup set, and queued updates. `NetworkOutageLatch` (held by the transport, so it survives swaps) fires one iMessage alert per outage |
| `start` / `stop` | Reclaim orphaned outbound spool files, start `OutboundSpoolReplayer`, then the poller; stop both |
| `Sink` | `TelegramSink` (`sink.py`): `send_text` → `send_response` (markdown → Telegram HTML, chunked, spooled); `send_status` / `send_notice` → `send_html` (pre-built HTML, never the markdown path); `ack` → `reactions` (👀 / 👌 / clear); `send_text_delta`, `turn_boundary` and `send_transcript` no-op; `send_media` raises |
| Capabilities | 4096 chars, `telegram_html`, no tables, no deltas, ack reactions, no media out, no push |

## How web chat fills the contract

| Contract piece | Web chat implementation |
|---|---|
| `Transport` | `WebChatTransport` (`webchat/transport.py`), built by `registry.build_webchat_transport` from `config.WEBCHAT_STATE_DIR` / `WEBCHAT_POLL_MS` |
| Inbound | A file spool the web app writes: `<chat_dir>/inbound/<epoch_ms>-<client_msg_id>.json` (atomic via `inbound/.tmp/`, 0600, max 32 KiB). `spool.py` lists, bounds, and validates; malformed, oversize, wrong version, bad id, non-regular or non-private files move to `inbound/rejected/` (count logged only) |
| `item_id` / `conversation_id` / `sender_identity` / `ack_ref` | filename stem / `"owner"` / `"webapp"` / `client_msg_id` |
| `received_at_epoch` | the file's `received_at` (web app receive time) |
| Kind mapping | `text`: `/pause` rule (same as Telegram) → PAUSE, `/...` → COMMAND, blank → UNSUPPORTED, else TEXT; `unlock` → UNLOCK_ATTEMPT (passphrase, never logged); `pause` → PAUSE with text `/pause`; `media` → one item per attachment (below) |
| Media inbound | A `media` spool file (`attachments`: 1..10 uploads already stored by the web app in `<chat_dir>/media/`) becomes: photos → one PHOTO item each, in order, sharing `media_group_id` = client_msg_id (one album turn), caption on the first only; one voice → VOICE; one video → VIDEO; one document → DOCUMENT. `item_id` = `<stem>#<index>`, `ack_ref` = client_msg_id on every item (the sink dedupes ids within one `ack`). `MediaRef`: `ref` = media_id, `source_field` `photo` / `audio` (voice) / `video` / `document`, the spool's size and mime, duration floored to whole seconds (voice / video), `original_filename` synthesized (`voice.m4a`, `video.mp4` / `.mov`) or, for a document, the sanitized name from its sidecar `media/<id>.meta.json` (re-checked; else `document<ext>`). The sidecar is only ever read for that name, never as content: a JSON document's content is `media/<id>.json`, and `.meta.json` is not an allowed content extension. Rejected like Phase 2 (`spool_media.py`): bad shape or counts, mixed kinds, more than one non-photo, bad or repeated media_id, a `(mime, ext)` that is not the fixed pair for its kind, size over the kind's cap (photo 20 MiB, voice 10 MiB, video 100 MiB, document 20 MiB), a voice duration missing, 0, or with `int(duration_s)` over the core's `VOICE_MAX_DURATION_SECONDS` (180; the same rule the core voice handler applies). The declared duration is only a hint: the core voice handler clips the real audio before whisper (`media/voice_decode.py`). The file is unlinked only once EVERY item from it is committed (`media_commits.py`): the record is keyed on the file version (inode, mtime_ns, size) and its full item count, so a release redelivers only the uncommitted items of an unchanged file and a rewrite of the same name starts over; each partial commit is also saved to `inbound/.commits/<spool name>` (0600, `media_commit_store.py`), so a restart redelivers exactly the uncommitted items (a failed save falls back to redelivering the whole file). `.commits` is checked like `.tmp` and `rejected` (0700, ours, not a symlink); a malformed or wrongly typed record counts as absent (logged by class name) and never stops a drain; a record from another file version or item count starts over; a record listing every item makes the next drain unlink the spool file and the record. Prompts carry `[via web]` on their first line like every web owner message (`runtime/source_tag.py`, keyed by `transport_name`), for each media kind |
| Owner identity | The web app's passphrase gate; the chat dir is private to the running user (0700, owner-checked, symlinks refused) |
| `commit_item` | Unlink the file, fsync `inbound/`. Raises only if the unlink fails; an fsync failure after it is logged (class name) and swallowed |
| Rejections | Any file `drain` cannot judge (malformed, oversize, non-finite or implausible `received_at`, an `unlock` more than 5 minutes from now (one warning notice asks to type it again), unencodable text, or any unexpected error) is deleted; `inbound/rejected/` keeps only a `{reason, rejected_at}` record (newest 50), never content. A file that cannot be deleted is retried once a minute (logged once), not every loop |
| Lock state | From `TransportContext.lock_state`: at `start`, then from the poll thread at most once a second (so a change shows within ~1 s even mid-turn), a change is appended as a `notice` with `meta.lock` (`"locked"` or `"unlocked"`) and a null body; the core's own reply texts (the LOCKED help, the unlock reply) stay ordinary bubbles. This is the only `meta.lock` writer; the newest `meta.lock` already in the log seeds the dedup after a restart |
| Outbox | At `stop`, events the writer could not land are saved, in order, to `<chat_dir>/pending-writes.jsonl` (0600, temp file + rename) and replayed first at the next start, before the open-turn repair (typing events are not saved). If the save fails: one health alert with the count. When the writer's head event has failed for 30 s the owner is told once per failure streak (10-minute cool-down; an outage inside the cool-down is told once it passes) |
| Restart repair | At `start`, every turn the log tail still shows open gets a `turn_end` with `meta.reason = "restart"`; on every later recovery from inert, `"recovered"` (the live turn is left alone). At `stop` the turn in progress gets `"restart"` and receipts left at `received` are cleared |
| Privacy | `drain` checks the dirs before reading; the poll thread re-checks every 10 s. A real refusal (mode, owner, symlink), confirmed once 0.3 s later, makes the transport inert; other errors retry next tick (serving nothing) and 20 in a row make it inert too. While inert it re-checks every 2 s, deletes any `unlock` spool file on each check, and recovers on its own. Going inert publishes "locked" (best effort) and sends an owner notice via `notify_owner`, at most once per episode and once per 10 minutes (from `start` on a short-lived thread, so a slow send never delays startup). Dirs are created with mode 0700 in one step |
| `release_items` | Forget the in-flight filenames; the next `drain` hands out their uncommitted items again |
| `fetch_media` | `media_files.fetch_media_copy`: regex-checked media_id, `media/` must be our private real dir, the content file `media/<id><ext>` opened `O_NOFOLLOW`, regular and ours, within the caller's `size_cap` and the kind's cap, refused when the copy ends at any size other than the one measured at open or would leave under 5 GiB free on the cache filesystem; COPIED (the web app still serves it) to `target_dir` (default `cache/telegram_images/`) as a bare basename, 0600 via temp file + rename, dir 0700. None on any refusal (logged by kind and a fixed reason, never a name). Inert → None |
| Voice transcript | `send_transcript(ack_ref, text)` → a `notice` with null body and `meta.transcript = {client_msg_id, text}` (<= 8000 chars) or `{client_msg_id, text: null, failed: true}` on every exit without a transcript, a pause included; the client shows it under the owner's voice bubble |
| Video fetch cap | `WebChatTransport.max_video_fetch_bytes` (100 MiB) tells the core video handler to fetch up to that size and to use a generic failure notice; Telegram declares nothing, so its 20 MB fetch and notice are unchanged |
| `/pause` fast path | Poll thread (every `poll_ms`, default 150) calls `request_pause("webchat")` once per new pause file, then `wake()`; `drain` signals a pause file the poller has not seen yet (same once-per-file set) |
| `check_health` | Restarts a dead poll thread; never raises |
| `start` / `stop` | `ensure_chat_dir` + spool dirs; any failure logs once and leaves the transport inert (`drain` returns []), never fatal. Stop joins the poll thread, then waits up to 3 s for queued writes |
| `Sink` | `WebChatSink` (`webchat/sink.py`): each call QUEUES one event on an ordered background writer (`background_writer.py`) and returns; the writer appends to `events.jsonl` (`event_log.py`) in order, retrying a busy lock or OS error with backoff until it lands (at-least-once, never reordered, never raised to the caller). `send_text` → `bubble_final` (current `turn_id`, `bubble_id`; a body over 200k chars becomes several bubbles; lone surrogates replaced; an event the log refuses becomes a warning notice, never a silent drop); `send_status` → `status` for TOOL lines (`meta.lines`) and one `notice` per NOTICE line, order kept; events outside a turn carry no `turn_id` (`turn_end` clears it); `send_notice` → `notice` (`meta.level`); `send_typing` → `typing` (one per 15 s); `ack` → `ack` (`meta.client_msg_ids` deduped, `meta.state`; a RECEIVED already open is not repeated); `turn_boundary` → `turn_start` / `turn_end`; `send_transcript` → transcript `notice`; `send_media` raises |
| Capabilities | 64000 chars, `markdown`, tables, no deltas, acks, no media out, push when away |

## Telegram mirror (Telegram -> web chat, one way)

With both transports configured and `webchat.mirror_telegram` true (default), `registry.build_transports` wraps the Telegram transport in `MirroringTransport` (`transport/mirroring.py`, core-neutral). Web content never goes to Telegram.

| Piece | Rule |
|---|---|
| Failure containment | A mirror factory that raises leaves the Telegram sinks working with mirroring off, retried at most once a minute. Once 2000 web writes are queued (the log refuses writes), mirrored events are dropped with one log line per streak; web events are never dropped. A malformed outbox line (non-string `type` / `origin`, deep nesting) is skipped and counted, never raised |
| Rollback | A daemon from before the mirror drops outbox lines that carry `origin` (it counts them as malformed): mirrored events queued at a stop are lost on a downgrade, web events are not |
| `MirroringTransport` | Proxies every attribute and method of the Telegram transport unchanged, except `sink_for`: one cached `MirroredSink` per conversation id (stable identity for `StreamSender`). The web chat transport and its sinks are never wrapped |
| `MirroredSink` | Calls the inner Telegram sink FIRST and unchanged; only after it returns hands the same content to the mirror (an inner raise propagates, nothing mirrored). Every mirror call is wrapped: an exception is logged by class name and never reaches the Telegram path. Mirrors `send_text`, `send_status`, `send_notice`; `turn_boundary` only sets the mirror's turn id; never typing, acks, deltas, media, transcripts |
| `TelegramMirror` (`webchat/telegram_mirror.py`, from `WebChatTransport.build_mirror("telegram")`) | Queues on the web owner sink's writer (same ordered queue and outbox; outbox records carry `origin`). Events: `user_msg` / `bubble_final` / `status` / `notice` with `origin: "telegram"`; never `turn_start` / `turn_end` / `typing` / `ack`, `meta.lock`, `meta.client_msg_id(s)`, `meta.(un)delivered`. Gated at queue time: only when `lock_state()` is exactly `"unlocked"` and the web chat is not inert. Owner messages deduped by `mirror_id` (last 2000) |
| Inbound hooks (core, `runtime/owner_mirror.py`) | After the lock gate, before the reply: texts (`process_text_batch`), commands and `/pause` (`is_command`; the argument only for a router built-in or a configured custom command whose word contains neither `unlock` nor `pass`, else the command word alone, so a typed `/unlock <passphrase>` never lands in the log), photo albums (one message, after the fetches), voice (at the `send_transcript` point: transcript inline, failed on every other exit), documents (accepted or refused) and videos. Never unlock attempts, passphrases, UNSUPPORTED items, or a too-long text (its notice is mirrored) |
| Photos | Copied synchronously into `<chat_dir>/media/<id>.jpg` + `<id>.meta.json` (`webchat/mirror_media.py`): source regular, ours, no symlink, 1 B..20 MiB, `FF D8 FF`, a bounded SOF walk (`webchat/jpeg_dimensions.py`: 4 MiB, 1024 markers) with long edge <= 16384 and <= 64 MP, 5 GiB free floor, private `media/` and `media/.tmp/`, temp + fsync + rename, sidecar last (`origin "mirror"`, `state "sent"`). Any refusal: `media_id: null`. Voice / video / document are never copied |

## Web output durability: the remaining window

Web output is at-least-once across everything except a hard kill. A queued event is "sent" for the core (its item may already be committed), so:

| Stop | What happens to events still queued |
|---|---|
| Clean stop (SIGTERM, `stop()`) | Up to 3 s to land, then saved to `pending-writes.jsonl` and replayed at the next start |
| Save fails (chat dir not private or not writable) | Lost; one health alert with the count |
| Hard kill (SIGKILL, power loss, OOM, a crash that skips `stop`) | Lost. The window is only as long as the log refuses writes; normally events land within milliseconds. The owner was already told if the log refused writes for 30 s |
| Hard kill DURING a replay | The outbox is removed only after every replayed event landed, so the next start replays it again: events that had already landed appear twice (at-least-once). An outbox that cannot be deleted (an immutable flag) is replayed again at every start for the same reason; the failure is logged and never blocks other output |

- The outbox never holds lock notices (`meta.lock`): lock state is always the core's current state, and after any replay one lock notice is published unconditionally, so it lands after everything replayed.
- A saved outbox is replayed only when it is our own regular 0600 file within the size cap (opened non-blocking, never through a symlink), and only lines of event types the sink writes, in strict JSON. A REFUSED file (wrong owner, mode, type or size, a symlink, or an open failing with EACCES / EPERM) is never deleted: it is renamed to `pending-writes.unreadable-<ms>.jsonl` with one health alert, and the stop save then lands in a fresh file. A read ERROR leaves it in place: replay is retried from the poll tick with backoff (one health alert after 5 failed reads), and a stop appends new records after its lines, within the same size cap. A save is capped at the same size; events past the cap count as lost (health alert). The save's temp file falls back to a unique name when the fixed one is occupied.

## Config

| Key in `landline.json` | Default | Meaning |
|---|---|---|
| `transports` | `["telegram"]` | Backends to start, by registry name, in order. Validated against `transport.registry.KNOWN_TRANSPORT_NAMES`; an unknown name fails at startup |
| `primary_transport` | `"telegram"` | Whose owner conversation receives daemon-initiated output. Must be listed in `transports` |
| `webchat` | `{}` | `{"state_dir", "poll_ms", "mirror_telegram"}` for the web chat; `state_dir` defaults to `<workspace>/state/chat`; `mirror_telegram` (bool, default true) copies Telegram traffic into the web chat when both transports run |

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
| `test_webchat_spool.py`, `test_webchat_transport.py`, `test_webchat_sink.py`, `test_webchat_daemon_e2e.py` | Web chat's side of the contract, plus the real daemon loop over a tmp chat dir (turn markers through the real pump and sender) | |
| `test_turn_boundaries.py` | Pump start/end pairing on every path and sender ordering of `turn_boundary` | |
| `test_webchat_media_spool.py`, `test_webchat_media_fetch.py`, `test_webchat_media_e2e.py`, `test_webchat_media_source_tag.py` | Web chat media: `media` spool mapping and rejects, multi-item commit / release / restart, `fetch_media` safety and the sidecar-vs-content split, transcript events and the voice call sites, the source tag per media kind, and albums / documents / voice through the real daemon loop | |
| `test_r2_prompt_guard.py`, `test_r2_media_voice.py` | Audit r2 fixes: honest typed text reaches Claude byte-identical, forged header and frame shapes are neutralized, the guard is linear, album commits survive release, rewrite and restart, ffmpeg's input whitelist (real ffmpeg), the decoded voice length in the prompt | |
| `test_phase3_r3_prompt_guard.py`, `test_phase3_r3_media.py` | Audit r3 fixes: only a bare source tag is exempt on line 1, ignorable code points and long `[message N]` numbers do not hide a header or frame tag, honest Telegram audio in other containers decodes (real ffmpeg) while an MP4 external reference is not followed, malformed commit records never stop a drain, `.commits` is a private dir, a complete record finishes its spool file | |
| `test_conversation_routing.py` | Background reports follow the launching turn (pump), the restart continuation follows the recorded turn conversation, and their fallbacks | |
| `test_mirror_core_hooks.py`, `test_telegram_mirror.py`, `test_mirror_media.py`, `test_mirror_never_web_to_telegram.py`, `test_golden_telegram_wire_mirror.py` | The Telegram mirror: core hook sites, inner-first `MirroredSink`, event shapes and gates, outbox origin, photo copy and the cross-repo sidecar fixture (`fixtures/mirror_sidecar_v1.json`), no web content on the Telegram wire with both transports live, and the golden wire byte-identical with the mirror on | |
| `test_r1_voice_bounds.py`, `test_r1_prompt_guard.py`, `test_r1_media_fetch.py` | Audit r1 fixes: one voice duration cap, the real-ffmpeg bounded decode before whisper (too long, pause, timeout, missing ffmpeg, shared budget), the transcript marker on pause, frame and header neutralizing of owner text, short-copy and low-disk refusals, the copied video's own size, rewritten-spool commit records | |

## Not wired yet (hooks exist)

- **`Sink.send_text_delta` is never called by the core.** `StreamSender` sends whole bubbles; both backends declare `streams_deltas=False`. (`turn_boundary` IS called now, see Invariants; Telegram's is a no-op.)
- **`Sink.send_media` is unused** (`can_send_media` is False for both backends). Outbound web media (delivery-script photos and videos) is stored and appended to the chat log as a `media` event by the web app's own store code, called from delivery scripts, never by the daemon.
- **The core does not read `TransportCapabilities` yet.** Chunking and markup are entirely the sink's business today.
- **Out-of-band senders are unchanged.** External delivery scripts still send to Telegram on their own and import the formatter via `landline.telegram_fmt`; iMessage health alerts go through `runtime/notifications.py`. Neither goes through a transport.
- **Telegram-named surfaces in the core stay frozen:** media cache dirs (`cache/telegram_images/`, `cache/telegram_files/`), the "Telegram daemon starting" / "for Telegram re-delivery" log lines, the video handler's 20 MB bot-download notice (still used for any transport without `max_video_fetch_bytes`), and the `last_update_id` state key. Web chat media is cached in the same `cache/telegram_*` dirs and follows their sweep. Web chat text (and the core's replies to it) also lands in the same `memory/daily/<date>_telegram.md` transcript via `log_conversation`; passphrases from `unlock` files never do.
