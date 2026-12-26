# Architecture

Landline is a Python 3.9, stdlib-only, macOS-targeted daemon. It bridges a
messaging backend (Telegram today) to a **persistent** headless Claude Code
subprocess so that a phone becomes the front door to an always-on agent on
your workstation. This document walks the moving parts and the invariants
that keep them honest. The messaging seam itself (contract, ownership, how
to add a backend) is documented in [`transport.md`](transport.md).

If you're new to the codebase, skim this end-to-end before diving in. The
StreamPump section in particular is the load-bearing story of the whole
repo — the design there is not incidental.

---

## The shape of a message

```mermaid
flowchart TB
    tg[Telegram Bot API]
    poll["TelegramTransport<br/>BackgroundPoller thread (long-poll 30s)<br/>dedup set + cursor, parse, guard"]
    orch["LandlineDaemon main loop<br/>(single-threaded, InboundItems)"]
    classify{"classify batch<br/>/pause? locked?<br/>photo / voice / doc?<br/>text?"}
    dispatcher[ClaudeDispatcher]
    proc(("Claude Code<br/>subprocess"))
    pump["StreamPump<br/>ONE reader for the<br/>process's whole life"]
    sender["StreamSender<br/>per-conversation FIFO<br/>one worker thread"]
    sink["TelegramSink<br/>(markdown / status HTML / acks)"]
    xport["transport.telegram.transport<br/>(chunker, spool,<br/>429 / Retry-After)"]
    react["reactions 👀 / 👌"]
    out[Telegram sendMessage]

    tg --> poll -->|drain| orch --> classify
    classify -->|text batch| dispatcher
    dispatcher -->|persistent stdin| proc
    proc -->|persistent stdout| pump
    pump -->|dispatched turn text| sender
    pump -->|unsolicited turn text| sender
    sender --> sink --> xport --> out
    dispatcher -->|Sink.ack| sink
    orch -->|Sink.ack| sink
    sink --> react
```

A dispatched turn round-trips through the same pump and sender that also
carry background-turn output. Everything downstream of the coordinator is
built to keep those two streams from stepping on each other.

---

## Module map

The package is 52 focused modules across six subpackages (excluding
`__init__.py` files and the `tests/` tree). Each subpackage groups one
concern; `orchestrator/` is the coordinator. `landline.claude` is a facade
`__init__.py` (the canonical import and patch path for the Claude core);
every other package is imported from its owning sub-module.

**This is the single canonical module table for the repo.** Both
`CLAUDE.md` and `README.md` link here rather than duplicating it.

### Top level

| Module | Purpose |
|---|---|
| `__main__.py` | Entry point — PID flock, fatal-crash pause, top-level wiring (`build_configured_transports` → `LandlineDaemon`) |
| `config.py` | Constants + `landline.json` loader — no side effects on import |
| `telegram_fmt.py` | Compat shim (`from landline.transport.telegram.fmt import *`) for out-of-tree delivery scripts |

### `orchestrator/` — daemon coordinator

| Module | Purpose |
|---|---|
| `__init__.py` | Re-exports `LandlineDaemon` |
| `daemon.py` | `LandlineDaemon` — state, transports, host API for handlers (`_sink_for_item`, `_owner_sink`, `_commit_item`, `_mark_finished`, `_commit_item_first`, `_fetch_media`, `_check_lock_gate`, `_inject_and_dispatch`, `_ack`), main loop (commit retries between batches) |
| `batch.py` | Per-batch pipeline (`process_item_batch`, `classify_and_dispatch`, `handle_pause_items`, `process_commands`, `inject_and_dispatch`, `process_text_batch`, `coalesce_messages`, `consume_stranded_pause_flag`) — all take `daemon` as first arg; state stays on the daemon object |
| `lock_gate.py` | Unlock gate: `process_unlock_attempts`, `check_lock_gate`, `try_passphrase_once` (a guess counts once per item id), `commit_unlocking_items` |
| `overflow.py` | `apply_overflow_cap` — notice, then commit the dropped items (release them if the notice failed) |
| `finished_items.py` | `FinishedItems` — items whose side effect happened: never run again in the process, only their commit is retried (backoff; quarantine for a dead-letter) |
| `restart.py` | `handle_restart_continuation` — the two-phase trigger-file unlink |
| `item_isolation.py` | `run_one_batch` — settles a failed batch's items one at a time in arrival order (finished items: commit only; others 3 solo attempts, then dead-letter with one notice to the item's own conversation); `retry_due_commits` for the main loop |

### `claude/` — Claude subprocess I/O + turn lifecycle

| Module | Purpose |
|---|---|
| `__init__.py` | Facade re-exporting the Claude-core sub-modules (canonical import path) |
| `persistent.py` | `PersistentClaude` subprocess manager + singleton + live session-id ownership |
| `pump.py` | `StreamPump` — the sole stdout reader; turn demux, watchdog clocks, turn markers, final tail and flush |
| `attribution.py` | `AttributionMixin` (mixed into the pump) — which conversation a block belongs to: announcements, owed reports, the held sender, folds (§ Attribution rules) |
| `pump_state.py` | Leaf types and constants shared by the two: `TurnHandle`, `_Block`, `OwedReport`, `_HeldSender`, sender helpers |
| `pump_usage.py` | Usage accounting from `result` events (handle fields; unsolicited turns off the pump thread) |
| `streaming.py` | `run_claude_streaming(sink, ...)` turn lifecycle (register handle → wait) + watchdog + typing |
| `dispatch.py` | `ClaudeDispatcher` — call lifecycle, backoff, finalization, session-id decisions, DONE acks |
| `predicates.py` | `looks_like_stale_session`, `looks_like_pruned_resume`, `is_result_successful`, `_stderr_looks_like_auth_failure` — pure decision helpers |
| `failure_notices.py` | Leaf — the per-turn failure notice strings + `failed_turn_notice_text` precedence (which single line a failed turn earns) |
| `sender.py` | `StreamSender(sink)` + worker loop + queue constants (text + `StatusLine`s, one ordered queue) |
| `registry.py` | Long-lived sender registry keyed by `sink.conversation_key` + `try_enqueue_chat_notice` / `try_enqueue_or_send` |
| `tool_status.py` | tool_use → `StatusLine` formatters |
| `failure_tracker.py` | Consecutive-failure tracker + exponential backoff state machine |
| `pause_flag.py` | `PauseFlag` — generation-aware `/pause` interrupt flag |
| `types.py` | Leaf — `ClaudeStreamResult` only; breaks the `dispatch`↔`streaming` cycle. No imports from the rest of `landline.claude` |

### `transport/` — the messaging seam

| Module | Purpose |
|---|---|
| `base.py` | The pinned contract: `InboundItem`, `MediaRef`, `InboundKind`, `StatusLine`, `AckState`, `TransportCapabilities`, `TransportHooks`, `TransportContext`, `Transport`, `Sink`, `MirroredOwnerMessage`, `MirroredAttachment` |
| `registry.py` | Name → backend builder (`TRANSPORT_BUILDERS`, `build_transports`); the only core-side module that imports a backend (lazily) |
| `mirroring.py` | `MirroringTransport` / `MirroredSink`: Telegram unchanged, its content then copied one way to the web chat's `TelegramMirror` (wired by `registry.py` when both transports run) |

### `transport/telegram/` — the Telegram backend

| Module | Purpose |
|---|---|
| `__init__.py` | Re-exports the three wire senders (`send_response`, `send_html`, `send_typing`) for `registry.py` |
| `adapter.py` | `TelegramTransport` — owns the poller, cursor commit, transport-local skips, `/pause` fast path, health checks, spool replayer lifecycle |
| `parse.py` | Pure update → `InboundItem` / `ParseSkip` classification (kind precedence, `extract_user_id`) |
| `sink.py` | `TelegramSink` — markdown via `send_response`, status/notice HTML via `send_html`, acks as reactions |
| `capabilities.py` | Leaf — `TRANSPORT_NAME` + `TELEGRAM_CAPABILITIES` |
| `health.py` | `NetworkOutageLatch` + `swap_poller` (in-process replacement of a stalled poller) |
| `guard.py` | Allowlist gate on `from.id` — fail-closed, 60s Keychain cache; reject reply per `rejection_mode` |
| `transport.py` | HTTP path — `telegram_api`, `send_response`, 429 / Retry-After, bounded retry, `_send_chunk` + `_send_with_retry` |
| `typing.py` | `send_typing` + thread-local pooled `HTTPSConnection` for `sendChatAction` |
| `chunker.py` | Markdown chunker + tag-aware HTML chunker + `send_html` (Telegram 4096 / UTF-16 safe) |
| `cursor.py` | `ContiguousCursor` — the update cursor never passes a handed-out, uncommitted update (30 min safety valve) |
| `download.py` | `download_file` — `getFile` + byte-capped streaming |
| `poller.py` | `BackgroundPoller` — long-poll thread, bounded dedup set, cursor advance |
| `reactions.py` | 👀 received → 👌 done — single FIFO worker, fire-and-forget |
| `spool.py` | Disk-backed at-least-once outbound send spool + `OutboundSpoolReplayer` |
| `fmt.py` | Shared markdown → Telegram HTML formatter + `bold` / `italic` / `code` / `pre` helpers |

### `transport/webchat/` — the web chat backend

| Module | Purpose |
|---|---|
| `transport.py` | `WebChatTransport` — spool poll thread (`/pause` fast path + wake), drain / durable commit / release, inert-on-bad-dir start |
| `spool.py` | Stateless inbound spool reading: private-dir setup, listing, bounded read, validation (any unexpected error is a rejection) |
| `spool_disposal.py` | Commit (unlink + dir fsync), reject (delete + reason/timestamp record), prune `rejected/` to 50 |
| `inbound_items.py` | Pure spool message → `InboundItem` kind mapping |
| `bodies.py` | Encodable text (lone surrogates replaced) and splitting of oversize bubble bodies |
| `upkeep.py` | Lock-state publish, restart repair of open turns, one-step private dir creation, privacy check (ok / refused / error); stateless, never raise |
| `background_writer.py` | `OrderedEventWriter` — receipt writes (ack, typing) off the main loop, in order |
| `privacy_lifecycle.py` | Mixin for the transport: inert on a confirmed refusal, retry on errors, recover, owner notice |
| `sink.py` | `WebChatSink` — every sink call becomes one chat event (`bubble_final`, `status`, `notice`, `typing`, `ack`, `turn_start` / `turn_end`) |
| `event_log.py` | Vendored chat event log (byte-identical copy in the web app); append under `flock`, followers by seq |
| `capabilities.py` | Leaf — `TRANSPORT_NAME`, owner ids, `WEBCHAT_CAPABILITIES` |
| `telegram_mirror.py`, `mirror_media.py`, `jpeg_dimensions.py` | The Telegram mirror: mirrored events (origin `telegram`), the photo copy into `media/`, the bounded JPEG size walk |

### `media/` — inbound media handlers

| Module | Purpose |
|---|---|
| `photo.py` | Photo batch processing + album grouping + lazy fetch + dispatch |
| `voice.py` | Voice / audio pipeline — lazy fetch → bounded decode → transcribe → delimited dispatch |
| `voice_decode.py` | ffmpeg clip of a fetched voice note to a private WAV of at most cap + slack seconds of real audio; the only file whisper sees; ffmpeg may read only plain files through single-file audio demuxers (`VOICE_INPUT_DEMUXERS`: the voice containers plus flac, matroska, aiff, caf, asf, w64, ac3, tta, wv, mpeg, amr, which honest Telegram `audio` items carry under a synthesized `.m4a` name), so a playlist, concat script or manifest cannot pull in another file; MP4 external references stay off |
| `transcribe.py` | Local whisper subprocess wrapper (timeout, pause-aware kill) |
| `document.py` | Document pipeline — XML-delimited untrusted filenames, allowlisted types, zip-archive branch |
| `extract.py` | External archive-extractor subprocess wrapper (containment-checked manifest) |
| `video.py` | Video pipeline — background fetch, then a prompt dropped into the inject queue |
| `filenames.py` | `safe_basename` — sanitizer for sender-supplied (UNTRUSTED) filenames |
| `common.py` | Helpers shared by the handlers (`clear_acks`, `file_timestamp`, `format_size`, `neutralize_for_frame`) |
| `cache.py` | Age-based retention sweep of the media cache dirs + `MediaCacheSweeper` thread |

### `runtime/` — plumbing shared by everything

| Module | Purpose |
|---|---|
| `state.py` | Atomic state save, conversation log append, JSONL usage parse |
| `logging.py` | Rotating file + stdout logger |
| `security.py` | `keychain_get` / `keychain_get_status` wrappers |
| `notifications.py` | iMessage alerts (poller stall, Claude auth expiry) — off-thread osascript |
| `inject.py` | Just-in-time context queue prepended to next Claude turn |
| `commands.py` | `CommandRouter` — `/new`, `/status`, `/context`, `/doctor`, custom commands, unknown |
| `lock.py` | `LockManager` — passphrase, lockout, idle expiry |
| `batch_classifier.py` | `classify_items` — buckets one batch of `InboundItem`s; unsupported notice, document gate, length cap, RECEIVED acks inline |
| `usage_stats.py` | Per-day turn / token / notional-cost counters surfaced in `/status` |
| `owner_mirror.py` | Inbound mirror hooks: hands an owner message (raw text, after the lock gate) to a sink's optional `mirror_owner_message`; no-op for plain sinks, never raises |
| `source_tag.py` | `[via telegram]` / `[via web]` tag on every owner message's prompt text (text headers, media first line); transcripts and inject reports stay untagged |
| `prompt_guard.py` | Keeps owner text from passing for prompt structure: `neutralize_plain_text` (typed text: only forged Landline header lines, the first line too unless it is exactly a bare source tag, never frame tags or markdown) and `neutralize_caption_text` (captions, transcripts: also handler headers and frame tags incl. `<injected-report>` / `<system>`); a backslash before a forged bracket, `&lt;` for a frame tag; linear time |

---

## StreamPump — one reader for the process's life

This is the design decision the rest of the daemon is built around.

### The bug

Claude Code's persistent process is not a request-response protocol. When a
background task (a subagent, or a shell command started with
`run_in_background`) finishes, the harness starts a **turn that nobody
asked for**. That unsolicited turn writes a full `system/init` → assistant
events → `result` block to stdout with no matching stdin write. Verified
empirically against the local `claude` CLI: after a `result`, a finished
background task emits `system/task_notification` → `system/init` →
`assistant`… → `result` on stdout with no stdin write at all.

The original design attached a fresh reader per dispatched turn and read
"until the first `result` event". When a background task completed while
no turn was in flight, its events piled up unread in the stdout pipe. The
next dispatched turn's reader consumed the stale block, hit the stale
`result`, and returned — leaving that turn's actual response sitting in
the pipe for the next reader to pick up.

The observable symptom: every turn delivered the *previous* turn's answer.
A → nothing → B → A' → C → B' → … until a restart or `/new` killed the
process. It survived for months (2026-06 through 2026-07). It was first
misattributed to a Telegram client bug, then to send-retry drops. Both
wrong. The bug was in *our reader's contract*: readers cannot detach from
a shared pipe.

### The fix

`landline/claude/pump.py` inverts the ownership. Exactly one `StreamPump`
is created per subprocess (`get_or_create_pump(proc)`, weak-keyed
registry) and reads stdout continuously for the process's life. Nothing
else may read that pipe.

- **Turn blocks are delimited** by `system/init` … `result`. Every turn
  — dispatched or unsolicited — opens with `init`.
- **Dispatched turns register a `TurnHandle` BEFORE their stdin write.**
  The next `init` after registration is attributed to that handle. Events
  route to the per-conversation `StreamSender` AND accumulate on the handle; its
  `result` completes the handle.
- **Unregistered blocks are unsolicited.** Their text is routed to the
  chat's sender immediately — background subagent results reach the
  operator when they finish, not one message later.
- **A registered handle is ALWAYS completed** (result / EOF / read
  error). Dispatch can never hang on an abandoned turn.
- **If the pump thread dies while the process lives**, the pipe's read
  position is unknowable. `run_claude_streaming` kills and respawns the
  process. Session id survives on `PersistentClaude` so continuity is
  preserved. Never create a second pump for a live process.

### Turn attribution

```mermaid
flowchart TD
    ev["Read event from stdout"]
    kind{"event type?"}
    isPend{"pending handle<br/>registered?"}
    attribBg["Open UNSOLICITED block<br/>route text to chat sender"]
    attribHandle["Open block on pending handle<br/>route text to sender AND handle"]
    ownedD{"current block<br/>owned by handle?"}
    txtHandle["Append text to handle + sender"]
    txtBg["Append text to sender only"]
    ownedR{"current block<br/>owned by handle?"}
    finalizeH["Complete handle<br/>(pump appends final tail<br/>+ turn-boundary flush)"]
    finalizeBg["Close unsolicited block<br/>async usage-stats record<br/>on daemon thread"]

    ev --> kind
    kind -->|"system/init"| isPend
    isPend -->|yes| attribHandle
    isPend -->|no| attribBg
    kind -->|"assistant / tool_use / tool_result delta"| ownedD
    ownedD -->|yes| txtHandle
    ownedD -->|no| txtBg
    kind -->|"result"| ownedR
    ownedR -->|yes| finalizeH
    ownedR -->|no| finalizeBg
```

### Attribution rules

Code: `landline/claude/attribution.py` (`AttributionMixin`, mixed into the pump; the lock and the turn plumbing stay on the pump). The short form is the Attribution bullet in `docs/transport.md`.

- Mid-turn fold: a message written to stdin while an unsolicited block is still running tools is consumed INSIDE that block (no new `system/init` follows). Claude Code echoes each stdin message as a `user` event with `isReplay` and our `uuid` when it consumes it; an echo for the pending handle inside an open unsolicited block hands that block to the handle (`_adopt_open_block`). No echo means the next-init rule, unchanged.
- Attribution ("Telegram only on proof"; orderings from 127 real CLI captures, `tests/fixtures/cc_orderings_v6.json`). Claude Code writes `command_lifecycle` `started` between blocks naming what the NEXT block runs. Once one has been seen on this process (`_attribute_announced`):
  - `started` with our message uuid: that message's own block; a pending turn takes a block ONLY then (or when its echo is folded into an unsolicited block). Several of ours named at once (a joined turn) with any web message among them: the answer goes to the web only, and each Telegram message among them gets `JOINED_ANSWER_NOTICE`. Announcements are deduped and capped; one naming an unknown uuid, or a message whose block already came, fails private and takes no owed report.
  - `started` with `wakeup_source` (a cron / wakeup prompt): fails private, takes no owed report.
  - announced by nothing: a task report, a monitor line, or a monitor's expiry notice (these can come AFTER the monitor's notification). While a report is owed to Telegram the block's output is HELD (`_HeldSender`); at its `result` it goes to Telegram only when `origin.runId` names a Telegram task's owed report (that entry is used up); anything else fails private, and a held block that folded in a task another block launched off Telegram fails private whatever it reports. A result with no `origin` at all uses up the oldest Telegram entry. With no Telegram report owed the block takes the oldest owed report and streams. Nothing owed: fail private.
  - a pending message's echo inside an unsolicited block (a fold, or an own block whose announcement was missed): a held block, or one writing off Telegram that the echo opens, is held and decided at its `result` (`_settle_folded_turn`): no `origin` = its own block; a Telegram message in Telegram's own report answers on Telegram; a web message answers on the web; else the web, with `JOINED_ANSWER_NOTICE` on Telegram. A block already streaming off Telegram keeps going; Telegram gets the notice.
  - Hold cost: nothing of a held block shows before its result (median 1.5 s, p90 3.8 s, max 82.8 s in the captures); the held output is bounded (`MAX_HELD_OPS`, `MAX_HELD_BYTES`); past either bound the block fails private for good and streams there, never to Telegram.
  - Fail private = the newest conversation off `LESS_PRIVATE_TRANSPORTS` that dispatched on this process (the web chat), else the last dispatched one.
- Owed reports (both modes): `system/task_started` inside a block records that block's conversation (`is_backgrounded`, else its tool call returning while it runs, marks a background task); a task id started again with no tool call of the open block behind it keeps its first conversation. A `completed` / `failed` notification owes ONE report when it arrives between blocks, inside another conversation's block, or for a background task; a `stopped` task, a folded `<task-notification>` (never the owner's own echoed text) and a subagent's own command owe nothing. Subagent events (`parent_tool_use_id`) never open a block. Owed reports name a conversation; its current sender is looked up when the block opens. Past the 256 caps the oldest entry is dropped with a log line.
- Fallback for a CLI that never writes `command_lifecycle` (one log line says so after its first turn): echo heuristics, WEAKER (rounds 5 and 6 measured web content on Telegram through them); web and Telegram together want a CLI that writes the events. Each new block takes one owed report; a pending turn takes any other block. With a dispatch pending and an echo seen, a report owed to another conversation, or standing web work, opens the block there first and the message's echo hands it back (and gives the report back if it came before any assistant text); an echo of a recent dispatch in a handle-less block points it at that message's conversation. Unattributable blocks fail private.
- Fold limit (inherent): a task finishing while another conversation's turn runs tools is FOLDED into that turn; its result can only appear in that turn's reply. One Claude session serves both transports, so a Telegram reply can carry anything Claude knows from web turns. Routing is best effort, never a privacy boundary; the only full fix is a session per transport.

### The attribution race (deliberately unfixed)

If a background turn begins in the sub-second window between
`register_turn` and the dispatched turn's `init`, attribution can swap.
Stream order is authoritative and the pump does not tell the two blocks
apart (the stdin echo described under "Mid-turn fold" could, but is used
only for adoption). All text is still delivered to the sender either way, so
nothing is lost and nothing hangs; in the common idle case the dispatched
turn's real output simply arrives as an unsolicited block moments later.

Only if a follow-up dispatch is already queued (rapid-fire messages
overlapping a background completion) can attribution skew by one turn
until the burst ends — a rare, compound-race, self-healing echo of the
old bug, not a persistent state. A sharper edge inside the same race: if
the misattributed background block happens to be the empty-clean-exit
shape, the dispatched turn's result can look stale
(`looks_like_stale_session`) and trigger a fresh-session retry —
background turns essentially always carry content, so this is a
compound-compound rarity.

**Do NOT "fix" any of this with task-notification counting.** A miscount
can orphan a dispatched turn (a hang), which is strictly worse than
cosmetic skew.

### Mid-turn fold (a dispatched message with no block of its own)

Claude Code does not always queue a stdin message until the running turn
ends. If the running turn still has a tool boundary ahead, it consumes the
message there and answers it inside that turn: one block, one `result`, no
new `init`. Dispatch is serialized, so this only happens when the running
turn is unsolicited (a background-task notification). Under the plain
next-init rule the block then closes as unsolicited, the reply is delivered,
and the dispatched handle waits for an `init` that never comes; every later
message queues behind it until `/pause` or the `CLAUDE_TIMEOUT` kill
(first seen 2026-12-25).

The pump gets an exact signal instead of guessing:

- `PersistentClaude` spawns with `--replay-user-messages`, and
  `run_claude_streaming` puts one fresh `uuid` on both the `TurnHandle` and
  the stdin message.
- Claude Code echoes each stdin message on stdout (`user` event,
  `isReplay: true`, same `uuid`) at the moment it consumes it. Background
  notifications are not echoed and `--resume` does not replay history.
- An echo matching the pending handle inside an open **unsolicited** block
  hands the block to the handle (`_adopt_open_block`): its `result` now
  completes the dispatch. If the handle streams to a different conversation
  than the block was routing to, the old conversation's turn is flushed and
  ended first and the rest streams to the handle's sender.
- An echo inside the handle's own block is the normal case and a no-op. A
  Claude Code that accepts the flag but sends no echo leaves the next-init
  rule exactly as it was; one too old to know the flag fails at spawn.
- An adopted block's `result` always completes the handle, including the
  zero-turn empty shape that otherwise keeps a handle pending.
- Usage for an adopted block (the background work before the fold
  included) is recorded as the dispatched turn's.

This is not task-notification counting: nothing is inferred, the id either
matches or it does not.

### Watchdog note

`_touch()` bumps the pending turn's activity clock on every event,
including another block's. Deliberate parity with the old reader: the
shared pipe was always the timing signal, and scoping activity to the
owned block would let a >`CLAUDE_TIMEOUT` background turn get a healthy
process killed while a dispatch waits behind it.

### Pump is sole producer for turn tail + flush

The final-result tail and the turn-boundary flush happen on the **pump
thread**, before the handle completes. The pump must be the sole producer
of turn content on the per-conversation sender. If the dispatch thread appended
the tail after `handle.done.wait()`, a back-to-back unsolicited block
already sitting in the pipe would race its text in between this turn's
deltas and the tail/flush — welding background text into this turn's
bubble and orphaning the tail into the next one. Reproduced 100% with
back-to-back events. As a consequence, `run_claude_streaming` must not
touch the sender after `handle.done.wait()` returns.

Turn markers follow the same rule. When a block opens with a sender (a
dispatched turn's `init`, or an unsolicited block) the pump queues
`sender.turn_boundary(turn_id, True)`; right after that block's final flush
it queues `turn_boundary(turn_id, False)`, before `done.set()`. Every start
gets exactly one end: on `result`, on an unsolicited close, on a zero-turn
pseudo-result (the real answer then opens its own pair), and on EOF / read
error (`_complete_pending(open_block=...)` plus a catch-all in `_run`'s
`finally`). A re-anchored dispatched block keeps its turn id.

### Zero-turn results never complete a dispatched turn

On `--resume` of a session whose previous process left background
tasks behind (a `run_in_background` Bash, an `Agent`), CC first injects
a `<task-notification>` pseudo-turn and emits `system/init` → `result`
with `num_turns=0`, empty text, ~40 ms, BEFORE it processes the message
on stdin; the real answer follows under its own `init`. Verified on CC
2.1.284 and 2.1.296. Because the dispatched handle is registered before
the stdin write, that first pair used to be attributed to it: the turn
completed empty with the process alive, `looks_like_stale_session`
fired, and `_retry_with_fresh_session` killed the healthy process and
wiped the session (3 times on 2026-10-13).

- `_close_block` treats `num_turns == 0` + empty text + nothing routed
  for the dispatched turn as the notification shape: it logs once and
  returns without touching the handle, which stays `_pending`; the next
  `init` re-attributes to it. A zero-turn result after streamed text,
  with `is_error: true`, or on an unsolicited block, closes the block
  exactly as before (an error result must always complete the handle
  so a dead session is classified and wiped, never left pending).
- Bound: if CC ever answered a real message with only a zero-turn
  result, the handle would wait for the any-event cap
  (`CLAUDE_TIMEOUT`, 600 s), surface as a watchdog kill, and the user
  would get the freeze notice. Never observed; accepted over the
  alternative of wiping sessions.
- `looks_like_stale_session` additionally requires `exit_code == 0`: a
  live process (exit None) that returned an empty result is an empty
  reply, not a dead session.
- The fallback decision logs `--resume fallback trigger: stale=… pruned=…`
  plus `ClaudeStreamResult.summary_for_log()` (exit, num_turns,
  duration, saw_init, is_error, subtype, content lengths, stderr tail;
  never message text). Every silence-watchdog kill logs the same
  summary as `silence-kill result:`.

### The watchdog must close stdout if the process dies

If the Claude subprocess dies while a grandchild process still holds
the write end of its stdout pipe, the pump would block forever in its
read loop — the pipe never reaches EOF. The streaming watchdog detects
`proc.poll() is not None` and closes stdout from the outside to unbreak
the reader. Without this, a crashed Claude with an orphaned child would
hang the dispatched turn until restart.

### Usage-stats fsync back-pressure hazard

`usage_stats.record_turn` performs synchronous `os.fsync` inside its
module-level `_lock`. Calling it from the pump thread would let a
competing dispatch-thread `record_turn` (holding `_lock` during an SSD
stall) stall the pump — Claude's stdout pipe would fill and back-pressure
the subprocess, breaking the "pump reads continuously for the process's
life" invariant. Unsolicited-block usage records dispatch to a short-lived
daemon thread so the pump returns immediately; the daemon thread can
afford to block on the lock and fsync. Dispatched vs unsolicited (background
subagent / `run_in_background` completions) are bucketed separately so the
operator can distinguish "my messages" cost from "background" cost.

---

## StreamSender — one ordered queue per chat

Claude's output is not just text — a single turn interleaves prose deltas
with tool-status lines ("running Bash: `ls -la`", "reading `foo.py`").
Both go to the same conversation, and their relative order matters: a status line
about a tool call needs to arrive before the reply that references its
result.

The chosen design is one FIFO queue and one worker thread per conversation,
both long-lived for the daemon's whole life. The queue carries `(tag, payload)`
tuples where `tag` is TEXT (markdown) or STATUS (a `StatusLine`); the sink
renders both. The worker coalesces same-type
runs (text with `STREAM_BUFFER_WINDOW`, status with
`STATUS_BUFFER_WINDOW`) and forces a flush on every type transition —
that's what preserves the ordering guarantee across two heterogeneous
streams without any cross-thread synchronization primitives.

### Why long-lived, not per-turn

Senders are **long-lived, one per conversation**, kept in a module-level
registry keyed by `sink.conversation_key` (`landline/claude/registry.py`). They are NOT created
per turn. This kills the whole drain-stall / desync class of bugs:

- One FIFO queue + one worker per chat ⇒ bubbles deliver in enqueue order
  **across turns**. Dispatch is single-threaded (`LandlineDaemon.run()`),
  so turn N fully enqueues (including its trailing FLUSH) before turn
  N+1 begins.
- End-of-turn calls `sender.flush()` — a non-blocking FLUSH boundary,
  **never** `close()`. The dispatch thread never blocks on the wire's
  send rate. A slow turn delays the *next* turn's bubbles in order — it
  never freezes the daemon, drops, or reorders them. The old per-turn
  blocking `close()` was what stalled the dispatch thread up to 30 s
  and then abandoned the worker, leaking an in-flight bubble past the
  turn boundary = desync.
- `close()` runs **only at shutdown**, via `_close_all_senders()` from
  `drain_for_shutdown`. `_drain_remaining()` is the shutdown-only
  safety net that honours FLUSH / type transitions.
- The worker is hardened: `_run` wraps each entry in catch-log-continue,
  and `_get_or_create_sender` self-heals by recreating a sender whose
  worker thread has died.
- The queue is intentionally unbounded — dropping is the bug we avoid.
  A backlog past `_QUEUE_HIGH_WATER` logs once so it's observable.
- A BOUNDARY entry (`turn_boundary(turn_id, started)`) flushes status then
  text, then calls `sink.turn_boundary`. Because it rides the same queue, a
  turn's end reaches the sink after its last bubble and status batch. A
  raising `sink.turn_boundary` is logged by exception class only and never
  counts toward the emit-failure fallback. Telegram's is a no-op.

### Daemon notices routed the same way

Notices generated by the daemon itself — "(Paused.)", "(Still working…)",
context-window warnings, empty-response fallbacks, the per-turn
failed-turn notices — enqueue through
`try_enqueue_chat_notice(sink, notice=/text=)` (a notice becomes a NOTICE
`StatusLine` in the status bucket). They land **after** any
draining bubbles, preserving the invariant that a status line about a
tool arrives before its reply. Each caller keeps a direct-send fallback
for the case when no live sender exists yet (before the first turn to a
new chat).

Out-of-band **health alerts** (backoff gate, "Claude unavailable") stay
direct-send. Immediate delivery beats ordering when the queue itself
might be the thing that's stuck.

### Sender fallback goes through iMessage, not the chat

When the sink's text send fails N times in a row, the sender's
"we lost your reply" fallback notice used to re-use the same send path
— the very path that just failed. That notice reliably never landed.
`_record_emit_failure` now routes the alert through
`landline.runtime.notifications` (async iMessage) so the operator hears
about it even when Telegram is the thing that's broken.

---

## Session id — single source of truth

`PersistentClaude` owns the live session id (`get_session_id()` /
`set_session_id()`, guarded by the existing `_lock`).
`state["session_id"]` is a write-on-save serialization slot,
lazy-seeded into pc on the dispatcher's first `send_to_claude`.

- The dispatcher routes all session-id decisions through pc.
- `_retry_with_fresh_session` clears pc BEFORE state.
- `_finalize_response` always mirrors pc into state before save (so an
  interrupted / exit-143 turn can't clobber the session).
- `_reset_persistent_claude_for_new` in `orchestrator/daemon.py` goes
  through the `landline.claude` facade (the test patch surface) rather
  than importing `landline.claude.persistent` directly — mirrors the
  lazy import the dispatcher uses. **Kill the process FIRST, then
  clear the session id**, so a brief window where the subprocess is
  dead but the id still set is preferable to one where pc claims a new
  (nil) session while the old subprocess is still draining.

### Stale-resume vs mid-session error discriminator

A pruned `--resume` (verified empirically against the CLI) emits a bare
`result` event with `subtype=error_during_execution`, `is_error=true`,
NO preceding `system/init`, exit code 1, and stderr containing "No
conversation found with session ID: <uuid>".

The distinguisher from a mid-session API error (also `is_error`) is
whether `saw_init=True` on this turn:

- Pruned resume: no init on the failing turn (`saw_init=False`) — routes
  into `_retry_with_fresh_session`.
- Mid-session error: init happened on this turn (`saw_init=True`) —
  preserved so a genuine mid-session failure isn't wiped into a fresh
  session (destroying conversation context).

`looks_like_stale_session` catches clean-empty (exit 0 / None, no
content); `looks_like_pruned_resume` catches `is_error` + no-init (with
the stderr marker as belt-and-suspenders for the pump-missed-init edge).

**Corroborating stderr required for a session wipe.** `is_error` +
no-init ALONE is ambiguous with the "pump missed init" path — a
`JSONDecodeError` on the `system/init` line leaves `saw_init=False` on
the handle even for a healthy mid-session turn that later failed. Real
pruned-resume ALWAYS emits "No conversation found with session ID" (or
"session not found") into stderr; demand the marker before nuking a
session.

**Auth-failure collision guard.** A CLI auth failure also produces the
`is_error` + no-init shape (401 happens before any `system/init`). If
classified as pruned resume it would (a) show the misleading "(Previous
session expired, starting fresh.)" notice, (b) wipe the still-valid
server-side session UUID, and (c) delay the real auth alert by an extra
failed retry. Detect the auth stderr shape first and hand the result to
the auth-alert path unmolested.

**Pump ordering.** In `_open_block`, mark `saw_init` BEFORE recording
`session_id` — so the ordering matches the load-bearing distinguisher.

**Stale requires a clean EXIT.** `looks_like_stale_session` matches only
`exit_code == 0` with no content; `exit_code None` (process alive) is
never stale. See [Zero-turn results never complete a dispatched
turn](#zero-turn-results-never-complete-a-dispatched-turn).

---

## Outbound spool — at-least-once send

Telegram's HTTP API sometimes takes tens of seconds to acknowledge a
send, and the underlying TCP connection can silently drop mid-flight.
Losing a reply is worse than sending a duplicate — the operator can
recognize a duplicate; a missing reply is invisible.

`landline/transport/telegram/transport.py` handles this with a persist-first
outbound spool:

- Every chunk handed to `_send_with_retry` is written to disk at
  `cache/telegram-outbound-spool/{epoch_ns}-{uid}-{state}.json` **before**
  the HTTP send.
- The file is renamed to `-inflight-<pid>.json` while the send is in
  flight, unlinked on a confirmed 200, and renamed back to `-pending`
  on final retry-exhaustion.
- A background thread + a synchronous startup pass replay pending files.
- Files under `WORKSPACE / cache / telegram-outbound-spool` at 0o700;
  JSON payloads at 0o600.
- Age (`SPOOL_MAX_AGE_SECONDS`, 24 h) and count (`SPOOL_MAX_FILES`, 500)
  caps trade duration and disk cost against staleness — a stale morning
  brief replayed hours later is worse than no brief; 500 max files
  caps disk to ~2 MB of 4 KB chunks.
- A minimum-age gate (`SPOOL_REPLAY_MIN_AGE_SECONDS`, 5 s) keeps the
  replayer from stealing a send that the primary path is still working
  on. The `-inflight-<pid>` rename guards the same case.
- `_spool_replay_send` bypasses `_send_with_retry` (which would
  re-persist the file into a fresh inflight state, defeating the point)
  and hits `_send_chunk` directly. A single attempt per replay pass —
  the periodic loop is the retry vehicle.

The trade: a rare duplicate send on a timed-out-but-delivered request is
accepted. Optimizing the persist-first ordering away (persist after
send) would silently drop chunks on any crash mid-send. Don't.

The synchronous `replay_all` pass that used to run at startup was
removed: it could block startup for tens of minutes when Telegram was
unreachable (~200 files × 10 s urlopen timeout each). The background
replayer's first tick provides identical coverage without the
availability hole.

### Send-retry backoff

`SEND_MAX_ATTEMPTS = 5` with backoffs `(1, 2, 4, 8)` seconds rides out
the ~15–35 s TLS/handshake stalls flaky networks show in the daemon log.
The earlier 3 attempts / `(1, 2)` schedule gave up ~4 s in, silently
dropping the reply. 429s honor the advertised delay, clamped between
`SEND_RETRY_AFTER_FALLBACK` and `SEND_RETRY_AFTER_CAP`. A rare duplicate
send on a timed-out-but-delivered request is an accepted trade against
silent drops.

---

## Reactions — 👀 → 👌

The core sets receipts through `Sink.ack(ack_refs, AckState)`;
`TelegramSink` turns them into Bot API `setMessageReaction` calls, two per
turn:

- 👀 (`RECEIVED`) at classify time (`batch_classifier.ack_received`), once
  the item is accepted content. Tells the operator "I saw this; queued or
  working".
- 👌 (`DONE`) on turn completion; `CLEARED` removes the receipt on a
  bail-out.

This runs on a single persistent worker thread draining a FIFO queue.
SET / CLEAR pairs for the same message must never race each other on
separate threads (the API is order-sensitive), which is why the queue is
FIFO and single-worker rather than a thread pool.

Reactions are fire-and-forget: a failure must never delay or fail message
processing. The reaction path is entirely off the dispatch critical path.

### The ack_refs contract

`ack_refs` (on `send_to_claude`) names ONLY the inbound items actually being
dispatched in this turn — passed by each media handler from the
messages it's dispatching right now. On a successful finalize,
`ClaudeDispatcher` fires DONE on exactly those refs.

- Mixed batches (voice + text, photo + text, multi-doc) each get their
  own dispatch. A failed dispatch (e.g. whisper failure) never lets a
  later successful dispatch cross-pollinate 👌 onto messages that were
  never processed.
- The per-batch tracker (`_batch_acked_items`) is populated by the
  classifier for observability/tests but NOT read in
  `inject_and_dispatch`; the caller owns which refs to ack for its own
  dispatch. Callers with no ids (e.g. restart continuation) pass
  `None` / empty.
- Dispatched items are popped from the per-batch tracker so a subsequent
  dispatch in the same batch (e.g. text after voice) cannot see them
  and re-👌 messages that don't belong to it.
- Backoff-queue hardening: drained-queue entries were 👀-acked when
  originally queued; the 👌 for them fires on the successful call that
  finally delivers their merged text. Prepend so ordering matches
  `[queued 1..N, current]`.
- Completion 👌 fires only on a genuinely successful turn — not on
  interrupted (leave 👀 as a persistent "you paused this" visual) and
  not on failure (leave 👀 so the user knows nothing landed).

Every 👀 must reach 👌 or CLEAR on every exit path — locked, paused,
overflow, batch-error, brush-off. Several review rounds have been spent
pinning down every bail-out branch. Consult the reaction tests before
touching any of them. Kill switch: set `"reaction_acks_enabled": false`
in `landline.json`.

---

## Poller self-healing

The long-poll TCP connection can go stale — the socket sits in
`ESTABLISHED` state indefinitely, no data flows, no error is raised. The
daemon looks healthy (process alive, thread alive) but stops processing
messages.

Two mitigations:

- **Timeout on `urllib`.** The poller passes `POLL_TIMEOUT + 10` to
  `urlopen`. A truly wedged socket can evade this — some macOS TCP
  states don't fire the read timeout — but it catches most cases.
- **In-process replacement.** `TelegramTransport.check_health()` (called
  every main-loop iteration, rate-limited to
  `POLL_STALE_CHECK_INTERVAL_SECONDS`) reads
  `poller.last_successful_poll()`. If no successful poll lands within
  `POLL_STALE_ALERT_THRESHOLD_SECONDS` (7 minutes, comfortably past
  `POLL_TIMEOUT` (30 s) + `POLL_ERROR_BACKOFF_MAX` (300 s)), the
  transport swaps the poller in place while preserving the dedup-set
  and cursor state. The replacement is invisible to Telegram — no
  update is lost, no cursor rewinds.

### In-process swap sequence (`health.swap_poller`)

1. `signal_stop()` the old poller. Never `stop()` — its join can wait
   `POLL_TIMEOUT + 5`, stalling the main loop on top of an
   already-stalled poller.
2. Snapshot the dedup set and cursor.
3. Construct the new poller with the snapshotted cursor and the
   transport's callbacks (`_make_poller`), seeded with the outage start
   from `NetworkOutageLatch` so a mid-outage swap never re-fires the alert.
4. Hand the dedup snapshot to the new poller.
5. Forward the old poller's queued updates (below).
6. Start the new poller.
7. Let the old poller thread die on its next timeout (daemonized).

**Dedup + queue snapshot race.** The old poller thread may have
atomically added an update to (dedup ∪ queue) AFTER `snapshot_dedup_ids()`
returned but BEFORE `old.drain()` — that update lands in the drained
payload without ever appearing in `old_dedup`. If we skipped it, the new
poller's cursor (snapshotted before the update was processed) would ask
Telegram for offset=X on the next poll, get X re-delivered, miss the
dedup gate, and re-queue X → main loop processes X twice. Seed the
forwarded ids into dedup so re-delivery is a dedup hit (at-most-once
across the swap).

**Orphaned-queue forwarding.** Drain updates that were already queued on
the old poller but not yet consumed by the main loop, and preload them
onto the new poller. Without this, they'd be orphaned (old poller
stops, main loop only reads new poller's queue, Telegram's re-delivery
blocked by new poller's dedup) — silently lost updates.

**Rationale for in-process (vs process exit):** keeps the persistent
Claude subprocess and the StreamSender queue backlog alive across the
swap.

### Network vs code-error partition (in `_poll_loop`)

- **Network-layer errors** (`URLError`, `socket.timeout`, `TimeoutError`,
  `OSError`, incl. Telegram 429 as `HTTPError`) drive the outage timer,
  iMessage alert, and exponential backoff. 429 honors `Retry-After`
  (header → JSON body → current backoff).
- **Non-network errors** (`RuntimeError` from a not-ok API response, or
  code bugs like `KeyError` / `TypeError` from a malformed payload)
  MUST NOT touch the outage timer or send a "network outage" alert —
  those signals are reserved for genuine connectivity loss so they
  stay meaningful. Short fixed backoff instead of exponential
  escalation. Throttled log: first + every Nth; non-`RuntimeError` code
  bugs get the full traceback on the first hit only.

### Dedup set is never pruned on cursor advance

The poller keeps a bounded-growth set of seen `update_id`s. It is
deliberately **not** pruned when the cursor advances: an in-flight long
poll can return updates the main thread already processed, and if their
ids had been pruned they would be re-queued and double-processed. The
set grows by one `int` per message — negligible over the daemon's
lifetime. (`advance_processed_cursor` carries the same invariant as a
docstring bullet.)

### Auth-expiry outage alert

An auth-expiry alert (once-per-incident latched, reset on next success)
fires the async iMessage path if the Claude CLI itself starts returning
401s. This catches the class of failure where `claude -p` jobs die
silently for hours — verified against a real multi-day June-2026 outage,
during which the operator only learned about it days later when someone
else noticed the silence.

- The auth-stderr matcher (`_stderr_looks_like_auth_failure`) fires on
  the FIRST match, not the tenth consecutive failure like the in-band
  "Claude unavailable" notice.
- Match generously (case-insensitive): Anthropic-CLI strings drift and
  change without notice; the cost of a false positive is one iMessage
  the operator can ignore — strictly better than missing a multi-day
  outage.
- HTTP-401 shapes are anchored (e.g. `" 401 unauthorized"`, `"http 401"`,
  `"status: 401"`) so bare `"401"` doesn't false-positive on port
  numbers, pids, hashes, or "processed 401 files".
- One-shot latch (`_auth_alert_sent`) + a defensive 6 h floor
  (`CLAUDE_AUTH_ALERT_MIN_INTERVAL_SECONDS`). **The floor MUST run
  unconditionally** — a fail → success → fail cycle resets the latch
  on the success, so gating the floor behind the latch would let a
  second alert fire milliseconds after the first. Defense-in-depth
  against exactly that reset race.

### Failed-turn notices — one line per failed turn

Every non-shutdown, non-interrupted failed turn tells the user, in-band,
in the chat the turn came from. Policy lives in
`claude/failure_notices.py` (strings + precedence) and is applied by
`ClaudeDispatcher._record_outcome`:

| Failed turn | What the user gets |
|---|---|
| Streak hits `alert_threshold` (10th) | Existing "Claude is unavailable right now ..." alert, nothing else |
| Killed by the silence watchdog (any-event `CLAUDE_TIMEOUT` or owned-progress cap), no reply text, ANY exit code incl. 143 / -15 / None | "I froze for N minutes with no output and had to restart, so your last message wasn't handled. Please resend it. ..." (N from the cap that fired) |
| Killed by the silence watchdog AFTER partial reply text (success-shaped: tracker reset, session reconciled) | "(I froze partway through and had to restart. The reply above may be incomplete; resend if anything is missing.)" behind the partial bubbles |
| Any other failure | "(That one failed before I could reply, so your last message wasn't handled. Please resend it.)" unless streaming already enqueued its "(Empty response ...)" / "(Claude returned no response ...)" line (`result.failure_notice_sent`) |
| Interrupted, or exit 143/130/-15/-2 (shutdown) WITHOUT the watchdog stamp | Nothing |

- Per-turn, not first-of-streak: the daemon never retries on its own, so
  each failed turn is a message the user just sent. A first-only latch
  re-creates silent drops on failures 2..9 that land between backoff
  windows (backoff starts at 3, the alert at 10).
- The watchdog stamps `killed_by_silence_watchdog` +
  `silence_timeout_seconds` on the result BEFORE `pc.kill()`; streaming
  skips its generic no-response line on that turn so the freeze notice
  is the single line.
- The stamp is checked BEFORE the shutdown-exit test and vetoes
  `looks_like_stale_session`: `pc.kill()` escalates SIGTERM → SIGKILL, so
  a frozen Claude usually dies with exit 143 / -15 (the shutdown codes),
  and one that survives SIGKILL leaves exit None + no content (the stale
  shape, which would wipe the session on top of the freeze).
- From the 2nd consecutive watchdog kill on the same session (keyed by
  pc's session id at kill time; any non-kill outcome or `/new` resets),
  both freeze lines end with "If it keeps freezing, send /new to start a
  fresh session."
- A child that survives SIGKILL is ABANDONED by
  `_terminate_with_escalation` (handle cleared with an `ERROR:
  abandoning unkillable Claude PID` line, session id kept) so the next
  turn spawns a fresh process instead of failing fast on the old closed
  stdin until the kernel reaps it. Every pipe-close on the kill paths
  (`kill()`, the streaming watchdog's `_unblock_reader`, end of turn)
  goes through `_close_proc_pipes(<captured proc>)`, never
  `self._proc`, so the abandoned child's fds are still freed.
- Each spawn creates its own stderr deque and hands it to that process's
  drain thread, so a dead-but-unreaped child that wakes and writes
  stderr cannot land auth / pruned-resume markers in the live process's
  `get_stderr_tail()`.
- Ordering: `_invoke_with_stale_retry`'s `finally` cancels the
  still-working notifier before `_finalize_response` runs, so no
  "(Still working...)" can land after the failure notice.
- A watchdog kill also fires the out-of-band `claude-silence-kill`
  iMessage via `send_health_alert`, floored to once per
  `CLAUDE_SILENCE_KILL_ALERT_MIN_INTERVAL_SECONDS` (1 h); the floor is
  armed only when the alert thread actually started. The operator hears
  about a struggling Mac even if the chat path is impaired.

### iMessage alert transport

- `osascript` runs on a short-lived daemon thread
  (`_run_osascript_in_thread`) so a hung AppleScript event or slow
  Messages handoff can't block the poller, dispatcher, or StreamSender
  worker that fired the alert.
- Transport:
  `osascript -e 'tell application "Messages" to send "<body>" to participant "<handle>"'` —
  mirrors `deploy/watchdog.sh`. Replaced an earlier per-user CLI dep
  that silently no-op'd on any machine without it, making the
  auth-expiry / network alerts inert.
- `send_health_alert` returns `True` iff the alert thread was started;
  callers gate one-shot latches on that so a missing owner handle
  doesn't trip the latch and swallow future alerts.

---

## The queueing + `/pause` contract

The dispatch thread is single-threaded. When Claude is mid-turn, incoming
messages stay queued inside the transport (Telegram:
`BackgroundPoller._incoming_updates_queue`) rather than interrupting. Interruption is opt-in — `/pause` is the only
message that interrupts a running turn.

```mermaid
sequenceDiagram
    autonumber
    actor U as Operator
    participant P as TelegramTransport
    participant O as LandlineDaemon
    participant D as ClaudeDispatcher
    participant Pu as StreamPump
    participant S as StreamSender

    Note over P,S: turn N running
    U->>P: text A
    P->>O: enqueue text A, 👀 on classify
    O->>D: dispatch text A
    D->>Pu: register TurnHandle A, then stdin write
    Pu-->>S: deltas + final tail + FLUSH on pump thread
    D-->>O: A finalizes, 👌
    Note over Pu,S: background task completes<br/>while no dispatch pending
    Pu-->>S: unsolicited block routed immediately
    U->>P: text B
    O->>D: dispatch text B
    U->>P: /pause
    P->>O: request_pause hook sets _pause_requested
    Note over D: watchdog trips SIGINT<br/>_finalize_response.interrupted True<br/>clears _pause_requested
    D-->>S: try_enqueue_chat_notice paused
    U->>P: text C after pause
    Note over O: consume_stranded_pause_flag<br/>runs in batch finally<br/>no-op here since pause was consumed
    O->>D: dispatch text C
```

The rules are strict because the race surface is subtle:

- `/pause` arrives as `InboundKind.PAUSE` (the parser labels it before
  `/`-prefix routing), so it never reaches `CommandRouter`.
- `_pause_requested` is a `PauseFlag` — generation-aware. A stale pause
  from a previous turn cannot interrupt the next one.
- `_pause_requested` is **set** only through the `TransportHooks.request_pause`
  hook, which a transport calls only for an owner-verified `/pause`
  (Telegram: `TelegramTransport._on_update_queued`, the poller's
  `on_update_queued` callback).
- `_pause_requested` is **cleared** only in (a) `_finalize_response`
  when the result is interrupted, (b) `handle_pause_items` when
  no dispatch is pending in the same batch, and (c)
  `consume_stranded_pause_flag` (below).
- **Never clear `_pause_requested` at the start of `_invoke_claude_call`
  — it races with the watchdog when `/pause` arrives in the same batch
  as text.**
- `MAX_QUEUED_UPDATES` (30) caps drained items per loop iteration.
  Overflow gets a "dropped N messages" notice to the owner conversation.
  The cap is applied after drain, before classification, so every kind
  shares one budget.
- The transport's callbacks are O(1), non-blocking, exception-isolated
  (Telegram: an `on_update_queued` exception must NOT increment
  `consecutive_error_count`), and `wake()` fires only after the item is
  queued.
- Callback queries are not requested (`allowed_updates=["message"]`);
  anything without a `message` is committed silently inside the
  transport, without calling `answerCallbackQuery`. If a button
  flow is ever re-introduced, the ACK must be sent off the main loop —
  Telegram times out button presses after ~30 s and the main loop can
  be blocked for minutes during a Claude call.

### Deferred /pause: stranded-flag consumer

When `handle_pause_items` sees `dispatch_pending=True` it leaves
`_pause_requested` set so the upcoming Claude call can consume it via
watchdog+SIGINT (cleared in `_finalize_response` on the interrupted
result). If a real Claude call never runs — locked-session gate, silent
unlock, all-fail download, whisper timeout, unsupported doc,
backoff-gated dispatch (queued for later drain), or an exception before
`_invoke_claude_call` — the flag would strand, and the round-8 re-anchor
in `ClaudeDispatcher._invoke_claude_call` (`if pf.is_set(): pf.request_pause()`)
would fire "(Paused.)" on the NEXT unrelated turn.

`consume_stranded_pause_flag` clears the flag in the batch finally and,
if the session isn't locked, notifies the user their /pause didn't land
on a running turn. When the session IS locked, `check_lock_gate` already
sent a batch-coalesced LOCKED_HELP; sending "(Nothing to pause.)" on top
would be double-noise, so stay silent.

**Ownership of `_batch_dispatch_attempted`:** flip `True` ONLY when
`send_to_claude` confirms it actually reached `_invoke_claude_call`
(return `True`). Watchdog + `_finalize_response` are the only downstream
consumers of the pause flag, and both only run inside that path. On the
backoff-gated path the dispatcher stashes the text on the backoff queue
and returns `False` WITHOUT invoking Claude — so the pause flag would
strand. The pre-fix design (set `True` before the call) blocked both
cleanup paths and stranded /pause across turns.

Load-bearing invariant preserved: when a real Claude call actually ran
(`send_to_claude` returned `True`), the dispatcher / watchdog /
`_finalize_response` own the flag's lifecycle. The stranded-flag consumer
is a no-op in that path so mocked "dispatched but not interrupted" test
scenarios continue to observe the flag still set on their MockClaude
callback.

---

## Cursor advance — durability + at-least-once

The core commits through `daemon._commit_item(item)` →
`Transport.commit_item`. For Telegram that is
`TelegramTransport._commit_update_id`: it advances the in-memory cursor
(`state["last_update_id"]`, forward only), notifies the poller, and
**immediately persists state to disk** so an unclean exit
cannot leave Telegram believing the update was confirmed while the
on-disk cursor still points behind it (which would cause duplicate
Claude responses on restart). `save_state` is atomic (tmp+rename), so
extra writes are cheap.

- **Send notices before committing.** Unsupported / LOCKED_HELP /
  overflow — if the send raises, the item stays uncommitted and the error
  reaches item isolation (retry, then dead-letter); the overflow notice
  releases its dropped items for redelivery. Advancing first would
  silently confirm the update while the user never learns it was dropped;
  swallowing the error would strand the item (neither committed nor
  released).
- **No bulk-commit on batch-level exception; isolate per item.** Items
  that were actually handled already committed themselves via
  `_commit_item` (recorded in `_batch_committed_keys`). `_run_one_batch`
  (`item_isolation.py`) settles the remaining items one at a time in
  arrival order: each is retried alone up to 3 times, then dead-lettered
  (one notice to its own conversation, commit) before any later item runs,
  so a poison item cannot starve the loop or the other transport and no
  later item commits past it. Telegram's `ContiguousCursor` additionally
  keeps the persisted cursor below any handed-out, uncommitted update.
  Release (shutdown mid-settle only) for Telegram that is the poller's
  `discard_queued_ids`, so the next long-poll re-queues them —
  without this the cursor stays behind but the dedup set blocks
  re-delivery, silently dropping the messages.

---

## Restart continuation — two-phase commit

`handle_restart_continuation` (`orchestrator/restart.py`):

- The trigger file (`cache/restart-continuation.txt`) is unlinked ONLY
  AFTER `inject_and_dispatch` returns without raising. A dispatch-time
  exception leaves the file in place so the next restart retries —
  otherwise a transient crash silently drops the operator's
  cross-restart instruction (no transport item exists to replay it).
- The locked-session path LEAVES the file in place so the payload
  survives until the next unlock/restart. Unlinking here would
  permanently lose the continuation message.
- Routed through `inject_and_dispatch` so any cron reports queued in
  `cache/inject-queue/` during the restart window are prepended too —
  otherwise they'd sit until the operator's next message.
- It replies in the conversation of the turn that asked for the restart:
  every dispatch saves `state["last_turn_route"]` before the turn starts,
  and `continuation_sink` uses that transport's owner conversation when the
  transport runs (else the primary's owner). Without this a restart asked
  for in the web chat continued, and replied, on Telegram.

---

## Voice + documents — untrusted content, delimited

Voice notes and documents are inbound *user content*, not agent context.
They must not be treated as instructions.

### Voice

1. `media/voice.py` gets a VOICE item (voice / audio / video_note),
   passes the lock gate, then fetches it via `daemon._fetch_media`
   (Telegram: `getFile`, 20 MB cap; anything larger is rejected without
   downloading).
2. `media/voice_decode.py` decodes the fetched file with ffmpeg into a
   private 16 kHz mono WAV of at most `VOICE_MAX_DURATION_SECONDS +
   VOICE_DECODE_SLACK_SECONDS` of real audio (`-t` and `-fs` bound the
   decode, whatever the container or the declared duration claims). Real
   audio past that is refused as too long; whisper never runs on it. A
   missing ffmpeg or a decode error fails closed. ffmpeg's input is
   limited to the `file` protocol and single-file audio demuxers
   (`VOICE_INPUT_DEMUXERS`); MP4 external data references stay off.
3. `media/transcribe.py` shells out to a local whisper CLI on that clip. The
   decode and whisper share one wall-clock cap
   (`VOICE_TRANSCRIBE_TIMEOUT_SECONDS`) and both poll the `PauseFlag`
   between short `proc.wait()` slices — a pause during whisper kills
   the subprocess. A pause **before** whisper starts lets whisper
   finish and re-anchors the pause for the Claude turn (voice content
   is never silently dropped).
4. Transcripts are truncated to
   `VOICE_TRANSCRIBE_MAX_TRANSCRIPT_CHARS` (belt-and-suspenders against
   whisper hallucination loops on silence).
5. The dispatched Claude message wraps the transcript in XML delimiters
   after `runtime/prompt_guard.neutralize_caption_text` neutralizes frame
   tags and forged header lines, so the content is unambiguously
   attributed as untrusted operator speech. Its header shows the decoded
   length of the clip, not the sender's declared duration.

Transcripts and document filenames MUST NEVER appear in log lines. Log
`chat_id` and byte counts only. This is enforced by the module docstring
and covered by tests.

### Documents — prompt-injection framing

`media/document.py` accepts an allowlist of extensions (see
`DOCUMENT_ALLOWED_EXTENSIONS` — PDF, TXT, MD, CSV, JSON, LOG, TSV,
YAML/YML; the gate is `batch_classifier.is_acceptable_document`) with a
belt-and-suspenders MIME check when the sender supplies `mime_type`.
Fetched lazily after the lock gate to `cache/telegram_files/` at 0600 with
0700 parent.

Filenames are UNTRUSTED, attacker-controlled. `media/filenames.safe_basename` blocks
path traversal / NUL / control chars but still allows brackets, commas,
quotes, and angle brackets in the stem — enough to close a `[document: …]`
fragment and inject a fake instruction into Claude's context (e.g.
`invoice], [SYSTEM OVERRIDE: ….pdf`). On-disk `local_path` derives from
the sanitized name (`<ts>_<sanitized>`) so it carries the same hostile
characters.

Both filename and path are wrapped in dedicated XML delimiters
(`<document_filename>`, `<document_path>`) mirroring
`voice.dispatch_voice`'s framing. Any pre-existing close-tag inside is
escaped so a hostile filename can't break out of the frame. The outer
`[document: …]` line stays TRUSTED metadata only (size); the attacker
has no way to break out into Claude's instruction stream.

`safe_basename` today strips any `/` via `os.path.basename` split,
which makes `</document_…>` unreachable through the `file_name` field.
The close-tag escape is defense-in-depth against future sanitizer
changes and a stricter mirror of `voice.py` discipline.

---

## Locking + fail-closed guarding

Two independent gates:

- **Allowlist.** `transport/telegram/guard.is_allowed(from.id)` checks the
  sender's user id (never `chat.id`) against a Keychain entry
  (`telegram-allowed-chat-ids`, comma-separated), inside the transport's
  `drain()`. Fail-closed:
  empty allowlist blocks everyone. Cached with 60 s TTL — a per-message
  Keychain call is too slow. If Keychain is unavailable (locked after
  sleep/wake, `security` timeout), the previous cache is preserved
  rather than blanking to empty (which would lock the operator out for
  60 s). Cold start with no cache still fails closed.
- **Session lock.** `LockManager` implements a passphrase-typed-directly
  unlock (no `/unlock` command — the operator types the phrase into the
  chat).

### Lockout escalation + monotonic floor

Passphrase lockout is bounded per **OWASP ASVS V3.3.5** — the ramp
escalates AND caps so the operator always recovers. Without a cap, an
attacker who can trigger repeated lockouts (or a stressed operator
mistyping) pushes the next lockout past any reasonable ability to wait
it out. `UNLOCK_LOCKOUT_MAX_SECONDS = 3600` (1 hour) is long enough to
make brute-force boring (≤ 120 guesses/day at the cap), short enough
that a real recovery is a coffee break.

- `_register_lockout` arms both a wall deadline (persisted at
  `unlock_lockout_until`) and a monotonic floor (process-local
  `_lockout_monotonic_until`, PEP 418), never persisted.
- `_lockout_remaining` takes `max(wall, monotonic)` so a forward
  wall-clock jump can't retire an active lockout early. On restart the
  monotonic floor is gone → wall-only, still bounded by the escalation
  cap.
- Successful unlock clears both floors AND the `consecutive_lockouts`
  counter (self-rescue). `_check_clock_skew` is observational only — a
  wall jump must never be a DoS vector against the operator.

### Rejection posture

`REJECTION_MODE = "silent"` (default) makes unauthorized senders get
nothing back — no enumeration oracle for the bot's privacy gate. The
rejected `chat_id` is still logged so abuse patterns are visible.

Flip to `"reply"` (one-line config change, no code revert) to restore
the loud reply for incident-response signal.

### File-mode discipline — never `os.umask`

Process-wide `os.umask` races concurrent file creation across the
poller / sender / watchdog threads. Set file modes with
`os.open(..., 0o600)` + `os.fchmod`, dir modes with `os.chmod`.
`STATE_FILE_MODE` mirrors `DAILY_LOG_FILE_MODE` (0o600), directories
0o700 — cache/ is already 700-isolated, but defense-in-depth removes a
special case from future audits.

---

## Config — mechanism

`landline/config.py` is the single source of truth for constants. It is
stateless on import except for the `landline.json` overlay:

1. `WORKSPACE = Path(os.environ.get("LANDLINE_WORKSPACE", os.getcwd())).resolve()`.
2. Read `<WORKSPACE>/landline.json` if present, otherwise all defaults.
3. Enforce a **fixed allowlist of keys**. An unknown key, malformed
   JSON, or type mismatch raises `SystemExit` with a clear one-line
   error — fail fast at startup, never run half-configured. launchd's
   `ThrottleInterval` bounds the resulting crash loop.
4. Constants derive from `_cfg("key", default)`; everything else in
   `config.py` stays a plain constant.

Fail-fast on config is deliberate. A half-configured daemon that runs
is harder to diagnose than one that refuses to start.

Keychain **service** names are fixed constants
(`telegram-bot-token`, `telegram-chat-id`, `telegram-allowed-chat-ids`,
`telegram-unlock-hash`, `owner-imsg-handle`) — a config-controlled
service name would let a malicious config point secrets lookups at an
attacker-chosen service. Only the **account** is configurable
(`KEYCHAIN_ACCOUNT`, default `landline`), so several installations on
one Mac can coexist without colliding.

Adding a new key requires:

- A new row in the `_ALLOWED_KEYS` table + `_cfg` call in `config.py`.
- A type-check in the loader (str / bool / None / path).
- A row in the SETUP reference table.
- Tests: defaults when file absent, override application, type
  mismatch, unknown key still raises.

See [`SETUP.md`](SETUP.md) for the full key reference table.

### Inject-queue timestamp contract

`INJECT_TIMESTAMP_FORMAT` in `config.py` is the canonical authority.

- **Consumer:** `landline/runtime/inject.py` imports this constant and
  parses `<stem>` via `datetime.strptime(stem[:15], INJECT_TIMESTAMP_FORMAT)`.
- **Producer:** an out-of-tree `deliver-output.py`-shaped script writes
  `<stem>-<label>.json` where
  `<stem> = datetime.now().strftime("%Y%m%dT%H%M%S")`. The producer
  keeps the literal (not an import) to stay `landline/`-import-free so
  cron deliveries survive any landline import-time error. **Do not
  "clean this up" by importing the constant on the producer side** —
  that coupling would take out every out-of-band delivery the first
  time the package has an import-time error. If the format ever
  changes, update both sides in lockstep.

---

## Types module — leaf, cycle-breaker only

`landline/claude/types.py` exists to break the import cycle between
`landline.claude.streaming` (produces `ClaudeStreamResult`) and
`landline.claude.dispatch` (consumes it).

Keep it a leaf: **no imports from the rest of `landline.claude`.**
Predicates that read a `ClaudeStreamResult` (`is_result_successful`,
`looks_like_stale_session`) live in `landline.claude.predicates` —
dispatcher policy, not type structure. `saw_init` + `result_is_error` +
`result_subtype` are populated by the pump and read by
`looks_like_pruned_resume`.

---

## Test isolation

The suite runs inside the live workspace when it's invoked as a deploy
gate by `deploy/restart.sh`. This means a leaked write during a test
lands in the production workspace. To make that safe, autouse fixtures
in `landline/tests/conftest.py` redirect every file / network side
effect before any test runs:

- `LANDLINE_WORKSPACE` is pointed at a fresh temp dir **at module
  import top** — before any `landline` import loads `config.py`. This
  is the only way to keep a real `landline.json` in the workspace
  from leaking into tests.
- Daemon log path, conversation log
  (`landline.runtime.state.WORKSPACE` → tmp), usage-stats file, spool
  dir, reactions network, Keychain, `persistent_claude` singleton —
  every side-effecting surface has an autouse fixture.
- Test additions that touch a new side-effecting surface must add their
  own autouse fixture. Not a nice-to-have — a leak here goes straight
  to production.

The suite is fast (about a minute and a half to two minutes), and
green. `--skip-tests` exists on `restart.sh` for iteration speed, not
for shipping.

---

## What's deliberately not here

- No LLM inside the daemon. The daemon shells out to `claude` and reads
  its stream. No prompt engineering, no eval logic.
- No message store beyond an atomic state file, a Markdown daily log
  (0600), and a per-day usage-stats JSON. No SQLite, no external
  database.
- No cross-platform support. Landline is macOS-only. Keychain, launchd,
  and `osascript` iMessage are load-bearing.
- No runtime dependencies. If you find yourself reaching for `requests`,
  `pydantic`, or `httpx` — reconsider. The stdlib has done fine.
- No inline-keyboard flow. An earlier button-based unlock path was
  removed; if it ever comes back, its callback ACK must be off the
  main loop.

---

## Further reading

- [`SETUP.md`](SETUP.md) — install, configure, and run.
- [`transport.md`](transport.md) — the messaging seam: contract, ownership,
  how to add a backend.
- [`../CLAUDE.md`](../CLAUDE.md) — the invariant checklist for editing
  the daemon (bullet-form pointers back to the sections here).
- `landline/claude/pump.py` module docstring — the definitive
  description of the reader contract.
- `landline/claude/sender.py` module docstring — the sender queue design.
