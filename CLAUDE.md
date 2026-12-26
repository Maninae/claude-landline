# Landline — Developer Guide

This file is the invariant rulebook for AI agents (and humans) editing the
`landline` package. Every bullet exists because breaking it caused a real
production incident — the narratives and diagrams live in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md); this file is what you
re-read before you touch code.

If you're here to install and run Landline, read
[`README.md`](README.md) and [`docs/SETUP.md`](docs/SETUP.md) first.

## Runtime environment

- **Python 3.9** (the macOS system Python at `/usr/bin/python3`).
- **Zero runtime dependencies.** Standard library only. Do not add a
  requirement without a very good reason.
- Entry point: `python3 -m landline` with the agent workspace as the
  working directory (launchd sets `WorkingDirectory`; interactive runs
  should `cd` into it or set `LANDLINE_WORKSPACE`).
- Managed by launchd via the templates in `deploy/`. `KeepAlive: true` +
  `ThrottleInterval: 30` bounds the crash loop; the watchdog
  re-bootstraps the label if it falls off launchd entirely.

### Python 3.9 syntax cheat sheet

Never use 3.10+ syntax. The daemon starts fine if a file imported before
the edit, then crashes on next restart — sometimes hours later when
nobody's watching. **Always compile-check every `landline/**/*.py` after
editing.**

| Forbidden (3.10+) | Use instead |
|-------------------|-------------|
| `str \| None`     | `Optional[str]` from `typing` |
| `int \| float`    | `Union[int, float]` from `typing` |
| `match x:`        | `if / elif` chains |
| `type Alias = …`  | `Alias = …` (plain assignment) |

Compile-check (recursive over the subpackage tree):

```bash
cd claude-landline && /usr/bin/python3 -c \
  "import py_compile, glob; [py_compile.compile(f, doraise=True) for f in glob.glob('landline/**/*.py', recursive=True)]; print('OK')"
```

## Architecture at a glance

The daemon is a single-threaded main loop (`LandlineDaemon`,
`orchestrator/daemon.py`) with daemon helper threads. The main loop drains
`InboundItem`s from one or more **transports** (Telegram and the web
chat), classifies them, and dispatches to a **persistent** Claude Code
subprocess whose stdout is drained by a single long-lived pump thread.
Replies stream back through a per-conversation FIFO sender into the
transport's `Sink`.

For the module tree, the message-shape diagram, and the design
narratives, see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — that's
the canonical home. This file is the checklist you re-read while
editing.

Secrets — bot token, allowlist, passphrase hash, iMessage alert
handle — live in the macOS Keychain, addressed by fixed service names
and the configurable `KEYCHAIN_ACCOUNT` (default `landline`).

## Hard-won invariants

Each bullet below is a rule with a real incident behind it. When two
rules seem to conflict, read the referenced ARCHITECTURE section — the
whole reason it's canonical there is that the trade-offs are subtle.

### StreamPump — one reader, for the process's life

See [ARCHITECTURE → StreamPump](docs/ARCHITECTURE.md#streampump--one-reader-for-the-processs-life)
for the full story (off-by-one desync bug, attribution race,
sole-producer contract, usage-stats fsync hazard). The rules:

- The Claude process's stdout has **exactly ONE reader for the process's
  life** — `StreamPump`. Never add a second reader.
- `StreamPump` is created once per subprocess via
  `get_or_create_pump(proc)` (weak-keyed registry). Never construct one
  directly.
- Turn blocks are delimited `system/init` … `result`. Dispatched turns
  register a `TurnHandle` BEFORE their stdin write; blocks with no
  registered handle are unsolicited and route to the chat sender
  immediately.
- A registered handle is ALWAYS completed (result / EOF / read error) so
  dispatch can never hang.
- Claude Code consumes a stdin message INSIDE a running turn when that turn
  still has a tool boundary ahead, so a message dispatched during a
  background turn may never get its own `init`. The spawn passes
  `--replay-user-messages` and every dispatched message carries a `uuid`;
  the echo for the pending handle inside an open unsolicited block hands
  that block to the handle (`StreamPump._adopt_open_block`). Never drop
  the flag or the uuid: without them that dispatch hangs until `/pause`
  or the `CLAUDE_TIMEOUT` kill. An adopted block's `result` always
  completes the handle, zero-turn shape included.
- If the pump thread dies while the process lives, respawn the process —
  never spin up a second pump.
- The final-result tail + turn-boundary flush happen on the pump thread,
  before the handle completes. `run_claude_streaming` must NOT touch the
  sender after `handle.done.wait()` returns.
- Unsolicited-block `usage_stats.record_turn` MUST be dispatched to a
  short-lived daemon thread; calling it from the pump thread would let
  an SSD stall back-pressure the whole pipe.
- Do NOT "fix" the sub-second attribution race with task-notification
  counting — a miscount can orphan a dispatched turn (a hang), strictly
  worse than cosmetic skew.
- A `result` with `num_turns == 0`, empty text, and nothing routed for
  the dispatched turn is CC's background-task notification pseudo-turn
  (emitted on `--resume` with orphaned tasks); it must NEVER complete
  the dispatched handle. See
  [ARCHITECTURE → Zero-turn results](docs/ARCHITECTURE.md#zero-turn-results-never-complete-a-dispatched-turn).

### StreamSender — long-lived, per-chat, unified queue

See [ARCHITECTURE → StreamSender](docs/ARCHITECTURE.md#streamsender--one-ordered-queue-per-chat).
Rules:

- Senders are **long-lived, one per conversation** — kept in the
  module-level `_senders` registry in `landline/claude/registry.py`,
  keyed by `sink.conversation_key`. NEVER create per-turn.
- End-of-turn calls `sender.flush()` (non-blocking FLUSH boundary),
  **never** `close()`. `close()` runs only at shutdown via
  `_close_all_senders()`.
- The queue is intentionally unbounded — dropping is the bug we avoid.
  `_note_queue_depth` logs once past `_QUEUE_HIGH_WATER` for
  observability.
- Turn markers ride the same queue: the pump calls
  `sender.turn_boundary(turn_id, True)` when a block opens and
  `(turn_id, False)` right after that block's final flush (before
  `done.set()`). Every start gets exactly one end on every path (result,
  zero-turn pseudo-result, EOF, read error). The worker flushes both
  buckets before `sink.turn_boundary`; its errors log the class name only
  and never count as emit failures.
- Daemon notices ("(Paused.)", context warning, empty/error) enqueue
  through `try_enqueue_chat_notice(sink, notice=...)` as NOTICE
  `StatusLine`s so they land after any draining bubbles. Out-of-band
  health alerts (backoff-gate, "Claude unavailable") intentionally stay
  direct-send (`sink.send_notice` / `sink.send_text`).
- The sender's own delivery-failure fallback routes through
  `landline.runtime.notifications` (async iMessage) — do NOT re-use the
  failing sink for its own outage notice.

### Session id — single source of truth

See [ARCHITECTURE → Session id](docs/ARCHITECTURE.md#session-id--single-source-of-truth).
Rules:

- `PersistentClaude` owns the live session id
  (`get_session_id()` / `set_session_id()`, guarded by `_lock`).
  `state["session_id"]` is a write-on-save serialization slot,
  lazy-seeded into pc on the dispatcher's first `send_to_claude`.
- `_retry_with_fresh_session` clears pc **before** state.
- `_finalize_response` always mirrors pc into state before save (so an
  interrupted / exit-143 turn can't clobber the session).
- Tests reset the pc singleton via the autouse
  `reset_persistent_claude_singleton` fixture and patch the seam at
  `landline.claude._get_persistent_claude` (the lazy import inside the
  dispatcher), never `landline.claude.dispatch._get_persistent_claude`.

### Stale-resume vs mid-session-error discriminator

A pruned `--resume` (`error_during_execution` result, no init, exit 1,
stderr "No conversation found") routes into `_retry_with_fresh_session`.
Mid-session API errors must NOT match this shape — mark `saw_init`
BEFORE `session_id` in `_open_block`, and demand the stderr marker
before nuking a session. Auth-failure stderr is detected FIRST so it
routes to the auth-alert path unmolested. `looks_like_stale_session`
requires `exit_code == 0`: a live process (exit None) with an empty
result is an empty reply, never a dead session. The fallback decision
logs `--resume fallback trigger` + `result.summary_for_log()` (metadata
and stderr tail only, never message text). See
[ARCHITECTURE → Stale-resume discriminator](docs/ARCHITECTURE.md#stale-resume-vs-mid-session-error-discriminator).

### Outbound spool is at-least-once, never at-most-once

`transport/telegram/transport.py` persists the payload before sending and unlinks
only on a confirmed 200. Replay (startup + a 60 s background pass)
honors age and count caps. A rare duplicate send is the accepted trade;
do NOT "optimize" the persist-first ordering away. See
[ARCHITECTURE → Outbound spool](docs/ARCHITECTURE.md#outbound-spool--at-least-once-send).

### Reactions are fire-and-forget and ordered

The core sets receipts with `daemon._ack(items, AckState)` →
`Sink.ack`; Telegram's sink maps them to reactions. One persistent worker
thread drains a FIFO queue (SET / CLEAR pairs for the same message must
never race). A reaction failure must never delay or fail message
processing (`TelegramSink.ack` never raises). Every RECEIVED (👀) must
reach DONE (👌) or CLEARED on EVERY exit path (locked, paused, overflow,
batch-error, brush-off). Consult the reaction tests before touching any
bail-out path. Kill switch: `reaction_acks_enabled` in `landline.json`. See
[ARCHITECTURE → Reactions](docs/ARCHITECTURE.md#reactions----).

### Voice + `/pause`

A pause set BEFORE the decode starts lets the decode and whisper finish and
re-anchors the pause for the Claude turn (voice content is never silently
dropped); a pause DURING the decode or whisper kills the subprocess.
Whisper only ever sees the private WAV clip `media/voice_decode.py` makes
(at most cap + slack seconds of REAL audio; the declared duration is only a
hint; longer real audio gets the too-long notice). ffmpeg reads only plain
files through single-file audio demuxers (`-protocol_whitelist file`,
`-format_whitelist` = `VOICE_INPUT_DEMUXERS`: mov, ogg, mp3, wav, aac, flac,
matroska, aiff, caf, asf, w64, ac3, tta, wv, mpeg, amr; never concat, playlist,
manifest or network demuxers; MP4 external references stay at ffmpeg's default,
off), and the prompt shows the decoded length. Decode and
whisper share the one `VOICE_TRANSCRIBE_TIMEOUT_SECONDS` budget. Transcripts and document
filenames are UNTRUSTED: they go to Claude inside XML delimiters (frame tags
neutralized in any case, `runtime/prompt_guard.py`) and MUST NEVER appear
in daemon log lines (PII rule — log `chat_id` / sizes only).

Prompt guard (`runtime/prompt_guard.py`), two strengths:
- Typed text (`neutralize_plain_text`): only a line that reads as a header Landline writes (`[via telegram]` / `[via web]`, optionally after `[message N]`; `[queued message N]`; `[Reports delivered to`; `[Image(s) saved at`), on every line; the first line is exempt only when it is exactly a bare `[via web]` / `[via telegram]` (it sits under the real tag); honest text, markdown, code and frame tags are never changed.
- Captions and transcripts (`neutralize_caption_text`): those headers on every line, plus handler headers and every frame tag, `<injected-report>` and `<system>` included; file names go through `media/common.neutralize_for_frame` (line breaks to spaces, the same frame tags).
- A neutralized header gets one backslash before its bracket (`\[via telegram]`); a frame tag's `<` becomes `&lt;`. Matching ignores leading Unicode blanks, every format / mark / default-ignorable code point (zero-width, variation selectors, bidi, tag characters) inside a header or a frame tag name, case, fullwidth forms, common Cyrillic/Greek look-alikes and the length of a `[message N]` number; it is linear in the text length.

The voice handler calls `sink.send_transcript(ack_ref, text)` right
before dispatch, and with `None` on every other exit (lock gate, too long,
failed fetch, decode or whisper failure, timeout, pause). Telegram no-ops
it; the web chat shows it under the owner's voice bubble.

### Poller self-heal + auth-expiry alert

`TelegramTransport.check_health()` (called every main-loop iteration,
rate-limited inside) replaces a stale poller in-process via
`health.swap_poller`, preserving the dedup-set/cursor contract. The
network-outage latch (`health.NetworkOutageLatch`) lives on the
transport so it survives swaps. The Claude auth-expiry alert is
once-per-incident latched, reset on success, delivered via the async
iMessage path (never blocks dispatch). The 6h floor
(`CLAUDE_AUTH_ALERT_MIN_INTERVAL_SECONDS`) MUST run unconditionally to
defeat the fail → success → fail latch-reset race. See
[ARCHITECTURE → Poller self-healing](docs/ARCHITECTURE.md#poller-self-healing).

### PID-file flock prevents dual instances

Without this, launchd restart races can spawn two daemons polling the
same bot. The lock is in `cache/telegram-daemon.pid` via
`fcntl.flock(LOCK_EX | LOCK_NB)`.

### SIGTERM during Claude call ≠ stale session

If the shutdown handler kills Claude (exit 143 = 128 + 15), the empty
result looks like a pruned session. `looks_like_stale_session` excludes
exit code 143 and interrupted results. `_record_outcome` skips
interrupted results so they don't trip the failure counter. The
exception is a result stamped `killed_by_silence_watchdog`: `pc.kill()`
escalates from SIGTERM, so a frozen Claude usually dies with the SAME
143 / -15, and that IS a failure (notice + alert), never stale, never
shutdown.

### Dedup set must NOT be pruned on cursor advance

In-flight long polls can return updates the main thread already
processed. Pruning them from the dedup set re-queues and double-
processes them. The set grows by one int per message — negligible over
the daemon lifetime.

### Keychain allowlist must be cached

`landline/transport/telegram/guard.py` `is_allowed(from.id)` is called per-message. Without caching, every
message spawns a `security` subprocess. Cache with 60 s TTL via
module-level globals; if you reset globals in tests, use the autouse
`reset_guard_cache` fixture. If Keychain is unavailable (locked after
sleep/wake), the previous cache is preserved rather than blanking out
(which would lock the operator out for 60 s). Cold start with no cache
still fails closed.

### Tests must not write to the real log

Tests that call `log()` write to the real log file unless the logger is
mocked. Rely on the autouse `isolate_daemon_log` conftest fixture — it
points the log at a tmp path. If a test needs to verify logging, mock
`landline.runtime.logging.log`.

### The watchdog must close stdout if the process dies

If Claude's process dies but a grandchild holds the stdout pipe, the
main thread blocks forever in `for raw in proc.stdout:`. The watchdog
detects `proc.poll() is not None` and closes stdout to unbreak the
reader.

### Interrupts must not trigger failure backoff

When a new message arrives and interrupts Claude (SIGINT), the empty
result is NOT a Claude failure. Without this check, fast typing
triggers exponential backoff lockout.

### Every failed turn tells the user, once

A non-shutdown, non-interrupted failed turn always earns exactly one
in-band line: the threshold "Claude is unavailable" alert on the turn
it fires, else the silence-watchdog freeze notice, else the resend
notice (skipped when streaming already sent its own empty/no-response
line via `result.failure_notice_sent`). Strings + precedence live in
`claude/failure_notices.py`; the watchdog must stamp
`killed_by_silence_watchdog` BEFORE `pc.kill()`. A watchdog kill after
partial reply text stays success-shaped but gets the "reply above may be
incomplete" line. Every watchdog kill also fires the
`claude-silence-kill` iMessage (1 h floor); the 2nd+ consecutive kill
on one session appends the "send /new" hint. A child that survives
SIGKILL is abandoned (`pc._proc` cleared, session id kept) so the next
turn spawns fresh; close pipes via `_close_proc_pipes(<captured proc>)`,
never `self._proc`, and each spawn's stderr drainer owns its own deque.
See
[ARCHITECTURE → Failed-turn notices](docs/ARCHITECTURE.md#failed-turn-notices--one-line-per-failed-turn).

### Custom commands are `/doctor`-shaped

`custom_commands` in `landline.json` maps extra slash commands to scripts. They are dispatched by `CommandRouter` after every built-in, refused while locked (unlock expiry re-checked first), spawned detached with no shell and the argument as one argv element (max 500 chars), and logged by name and argument length only. Any new built-in command name must also be added to `RESERVED_COMMAND_NAMES` in `config.py` so the loader refuses a custom command that would shadow it.

### Never `os.umask`

Process-wide, races concurrent file creation across the poller /
sender / watchdog threads. Set file modes with
`os.open(..., 0o600)` + `os.fchmod`, dir modes with `os.chmod`. Daily
logs `0600`, `memory/daily/` `0700`, state file `0600` (see
`DAILY_LOG_FILE_MODE` / `DAILY_LOG_DIR_MODE` / `STATE_FILE_MODE` in
`config.py`).

### Never log PII or secrets

`chat_id` is semi-public and OK. Message text, passphrases, hashes,
tokens, Keychain values, voice transcripts, document filenames —
never.

### Restart-continuation is two-phase

The trigger file is unlinked ONLY AFTER a successful dispatch handoff
(a dispatch error no longer drops the operator's cross-restart
instruction); a locked session still preserves the trigger. See
[ARCHITECTURE → Restart continuation](docs/ARCHITECTURE.md#restart-continuation--two-phase-commit).

### Commit is durable and comes after the notice

`daemon._commit_item(item)` → `Transport.commit_item` must be durable
before it returns (Telegram: advance `last_update_id`, persist
immediately, tell the poller). The core sends notices (unsupported /
LOCKED_HELP / overflow / too-long) BEFORE committing; a failed send RAISES
into item isolation (the overflow notice releases its dropped items), so
no item is ever left neither committed nor released. No bulk-commit on a
batch-level exception:
`_run_one_batch` (`orchestrator/item_isolation.py`) settles every
uncommitted item of a failed batch one at a time in arrival order: retried
alone up to `MAX_ITEM_ATTEMPTS` (3), then dead-lettered (one
`DEAD_LETTER_NOTICE` to its own conversation, then commit) BEFORE any later
item runs. Nothing is released on that path except at shutdown, and
Telegram's cursor (`telegram/cursor.py`) never advances past a handed-out
update that is not committed, so no later item commits past an earlier
one; commits held above the cursor are persisted
(`state["telegram_settled_ahead"]`) and a redelivered one is skipped after
a restart, never re-run (seeded ids are validated and never move the
cursor on their own). Once an item's side effect happened (turn ran,
notice sent, session unlocked, dead-lettered) it is FINISHED
(`orchestrator/finished_items.py`): it never runs again in this process,
only its commit is retried, by the main loop between batches with
backoff; a dead-lettered item whose commit fails is quarantined (one
health alert). Solo retries back off 0.25 s then 1 s, at most 1.25 s of
sleep per batch; a dead-lettered item's receipt is cleared. A passphrase
guess counts once per item id. A successful unlock commits BEFORE its
reply. A poison item can never block other items or the other
transport. `Transport.commit_item` raises when it is not durable
(Telegram: `save_state` returned False); Telegram commits are
transactional (a failed persist changes nothing in memory, the poller is
told only after a persist). An idle `/pause` replies and clears its flag
even if its commit fails; `/new` says so when its relock could not be
saved. A finished item whose commit fails 5 times raises one health alert
per streak. Launching
commands (`/doctor`, custom commands) commit BEFORE they run; every
command decision re-applies unlock expiry first, and `/status` /
`/context` are refused while locked. See
[ARCHITECTURE → Cursor advance](docs/ARCHITECTURE.md#cursor-advance--durability--at-least-once).

## Queueing + `/pause` — strict rules

These are the strict rules; the sequence diagram + stranded-flag
consumer live in
[ARCHITECTURE → The queueing + /pause contract](docs/ARCHITECTURE.md#the-queueing---pause-contract).

- Messages received during a Claude call stay queued inside the
  transport (Telegram: `BackgroundPoller._incoming_updates_queue`), NOT
  auto-interrupted.
- `/pause` is the ONLY way to interrupt a running Claude call.
- `/pause` arrives as its own `InboundKind.PAUSE` (the parser labels it
  before `/`-prefix routing), so it never reaches `CommandRouter`.
- `_pause_requested` is a `PauseFlag` — generation-aware so stale pauses
  can't interrupt the next call.
- `_pause_requested` is SET only through the `TransportHooks.request_pause`
  hook, which a transport calls only for an owner-verified `/pause`
  (Telegram: from the poller's `on_update_queued` callback,
  `TelegramTransport._on_update_queued`).
- `_pause_requested` is CLEARED only in (a) `_finalize_response` when
  `result.interrupted`, (b) `batch.handle_pause_items` when no dispatch
  is pending in the same batch, and (c) `batch.consume_stranded_pause_flag`
  when a deferred pause found no Claude call to interrupt.
- NEVER clear `_pause_requested` at the start of `_invoke_claude_call` —
  it races with the watchdog when `/pause` arrives in the same batch as
  text.
- `_batch_dispatch_attempted` flips `True` ONLY when `send_to_claude`
  confirms it reached `_invoke_claude_call` (return `True`). The
  stranded-flag consumer relies on this to know whether to clear the
  pause flag itself.
- Max `MAX_QUEUED_UPDATES` (30) drained items per loop iteration;
  overflow gets a "dropped N messages" notice to the owner conversation.
  `_apply_overflow_cap` runs in `run()` AFTER drain, BEFORE
  classification — every kind shares one budget. The budget counts
  items only: transport-local skips (edits, strangers) are consumed
  during drain and never use it. Telegram caps reject replies at the
  same 30 per drain. A transport's `drain()` / `check_health()` raising
  is logged and contained (`_drain_all`, `_check_transport_health`);
  Telegram releases a single update whose triage raised for redelivery.
- A transport's wake/pause callbacks are O(1), non-blocking, and
  exception-isolated (Telegram: an `on_update_queued` exception must NOT
  increment `consecutive_error_count`). `wake()` only AFTER the item is
  queued.
- Callback queries are not requested (`allowed_updates=["message"]`);
  anything without a `message` is committed silently inside the
  transport. If a button flow is ever re-introduced, its ACK must be
  sent off the main loop.

## Transport seam

Messaging is pluggable behind `landline/transport/base.py`. The full
onboarding (ownership table, contract fields, main-loop flow, how to add
a backend, test safety net) is [`docs/transport.md`](docs/transport.md).
Rules:

- The core (`orchestrator/`, `runtime/`, `claude/`, `media/`) NEVER
  imports `landline.transport.telegram` or `landline.transport.webchat`.
  Only `transport/registry.py` (and, for Telegram, the
  `landline/telegram_fmt.py` shim) may; `TestImportBoundary` in
  `test_core_without_telegram.py` enforces both.
- The web chat never logs spool text or `unlock` passphrases, stays inert
  (never fatal) while its chat dir is not private, recovers on its own,
  and never writes the log from the caller: every sink write is queued
  on one ordered background writer that retries until it lands
  (at-least-once, never reordered; saved to an outbox at stop and
  replayed at start; a hard kill is the one remaining loss). Rules:
  `landline/transport/webchat/CLAUDE.md`.
- Lock state reaches a transport only through `TransportContext.lock_state`
  (read-only, any thread). No sink infers lock state from text: model
  output can equal LOCKED_HELP or the unlock reply word for word.
- Telegram processes only messages whose `chat.id` is the owner chat (and
  whose `from.id` is a real int on the allowlist); the owner speaking in
  another chat is committed silently and logged by chat id.
- The core never reads `InboundItem.native` and never builds backend
  markup: it hands sinks markdown, `StatusLine`s, and plain notice text.
- Media is fetched lazily (`daemon._fetch_media`) and only AFTER
  `_check_lock_gate` passed. Web chat media comes through the same
  handlers: photos (albums share `media_group_id`), voice, video and
  documents; `fetch_media` copies from the web app's store. A transport
  may declare `max_video_fetch_bytes` to lift the video handler's 20 MB
  fetch cap (and get its generic failure notice); Telegram does not.
- Web chat media store layout: content `media/<id><ext>`, sidecar `media/<id>.meta.json` (read only for a document's name, never as content). Every media prompt carries its source tag (`[via web]` / `[via telegram]`) on its first line, same as text.
- Telegram mirror (`webchat.mirror_telegram`, default on when both transports run): Telegram traffic is copied ONE WAY into the web log as `origin: "telegram"`; web content never goes to Telegram. `MirroringTransport` / `MirroredSink` (`transport/mirroring.py`) call the Telegram sink first and unchanged and mirror only after it returned; a mirror error is logged by class name and never touches the Telegram path. The mirror writes only while `lock_state()` is `"unlocked"` and the web chat is active, never turn / typing / ack events or web receipt meta. Inbound hooks live in `runtime/owner_mirror.py` (after the lock gate, raw owner text, never the prompt; a word with `unlock` / `pass` anywhere mirrors as `/command`; arguments only for a known command). The only Landline writer of `<chat_dir>/media/` is the mirror's photo copy (`webchat/mirror_media.py`). Rules: [`docs/transport.md`](docs/transport.md#telegram-mirror-telegram---web-chat-one-way). `test_mirror_never_web_to_telegram.py` and `test_golden_telegram_wire_mirror.py` must stay green.
- Daemon-initiated output (overflow, internal error, stranded `/pause`)
  goes to `daemon._owner_sink()`, the primary transport's owner
  conversation. The restart continuation replies in the conversation of the
  last dispatched turn (`state["last_turn_route"]`, saved before every
  dispatch by `batch.record_turn_route`), falling back to the owner sink only
  when that transport is not running. A background task's report goes to the
  turn that launched it (`system/task_started` task id -> that block's
  sender; one owed report per finished task (between blocks, inside another
  conversation's block, or a background task's own), each block taking one,
  oldest first; with a dispatch pending the block opens as the report once
  this process has echoed, and the message's echo gives the report back;
  `stopped` tasks, folded notifications and subagents' own commands owe
  nothing; subagent messages never open a block; an echo after a block's own
  assistant text is a fold into the report, not a give-back; a task id started
  again keeps its first conversation unless the open block's own tool call
  resumed it). A block nobody can attribute (Monitor lines, ScheduleWakeup /
  CronCreate prompts, a report lost past a cap) FAILS PRIVATE: to the web chat
  whenever it dispatched a turn on the current Claude process, so
  Telegram-launched monitors, crons and wakeups report on the web (accepted
  trade-off); otherwise it goes to the last dispatched sink
  (`pump.set_idle_route`). Best effort, never a privacy boundary: a task
  folded into another conversation's running turn is reported in that turn,
  and one Claude session serves both transports (docs/transport.md). A
  restart run by background work continues in the last dispatched
  conversation (documented limit); a continuation kept across a locked start
  pins its route (dropped with that continuation).
- Do not change `transport/base.py` without updating `docs/transport.md`
  and both transports' tests.
- NEVER edit `tests/golden/telegram_wire_v1.json` or re-record it to make
  a change pass; only `build_daemon_under_test` / `feed_updates` in
  `test_golden_telegram_wire.py` may be re-pointed.

## Telegram formatting pipeline

All Telegram markup lives inside `landline/transport/telegram/`. The core
sends structured output (`Sink.send_text(markdown)`,
`Sink.send_status([StatusLine])`, `Sink.send_notice(text)`) and
`TelegramSink` (`sink.py`) picks the wire path. There are two, and they
must never be mixed:

- **`send_response()`** (`transport.py`) — markdown. Runs through
  `md_to_telegram_html()` (`fmt.py`), which converts `**bold**`,
  `_italic_`, `` `code` `` etc. to HTML tags, then chunks and spools.
  `TelegramSink.send_text` uses it.
- **`send_html()`** (`chunker.py`) — pre-built HTML; bypasses the
  converter. `TelegramSink.send_status` / `send_notice` use it, after
  rendering with the `fmt` helpers (`italic()`, `pre()`, `bold()`,
  `code()`).

**The bug to avoid:** building with `fmt` helpers (raw `<i>`, `<pre>`
tags) and sending through `send_response()` — the converter
HTML-escapes the tags and Telegram shows literal `<i>text</i>`. This has
caused bugs twice.

| Building with…                                  | Send via…         |
|-------------------------------------------------|-------------------|
| Markdown (`_italic_`, `**bold**`)               | `send_response()` |
| `fmt` helpers (`italic()`, `pre()`, `bold()`)   | `send_html()`     |
| Plain text                                      | Either works      |

Out-of-band delivery scripts import the same formatter through the
`landline.telegram_fmt` shim; it must keep exporting
`md_to_telegram_html` and the `fmt` helpers.

## Config

`landline/config.py` is the single source of truth for constants.
Fail-fast tolerant loader for `<WORKSPACE>/landline.json` with a fixed
allowlist of keys — unknown/malformed/type-mismatch raises `SystemExit`.

- **Mechanism** (loader, WORKSPACE seam, fail-fast rationale):
  [ARCHITECTURE → Config](docs/ARCHITECTURE.md#config--mechanism).
- **Reference table** (defaults, meanings, examples):
  [`docs/SETUP.md`](docs/SETUP.md#config-reference).
- Additions require a new `_ALLOWED_KEYS` row, a type-check, a SETUP
  reference row, and the four loader tests.

Keychain **service** names stay fixed constants; only the **account** is
configurable (`KEYCHAIN_ACCOUNT`, default `landline`).

## Tests

Before ANY change, run the full suite and verify it passes:

```bash
cd claude-landline && /usr/bin/python3 -m pytest landline/tests/ -q
```

The suite (run it for the current count) covers unit / integration / regression paths
for every subsystem, including the desync-regression tests that make
`StreamPump` load-bearing. Test isolation (autouse fixtures that
redirect the workspace, log path, Keychain, and network) is itself
load-bearing — the restart script runs the suite inside the live
workspace as a deploy gate, so a leaked write goes straight to
production. Any new subsystem that writes files or hits the network
needs its own autouse fixture. See
[ARCHITECTURE → Test isolation](docs/ARCHITECTURE.md#test-isolation).

## Modules

For the canonical module table and subpackage layout, see
[ARCHITECTURE → Module map](docs/ARCHITECTURE.md#module-map). Don't
duplicate the table here — the ARCHITECTURE version is the one that
gets kept in sync.

## Restart procedure

**Always use `deploy/restart.sh`.** Skipping the compile / import /
test gates causes production outages where the daemon crashes on
restart and is unresponsive for hours. The full walkthrough (env vars,
what the script does step-by-step, continuation semantics, day-two
operations) lives in
[`docs/SETUP.md`](docs/SETUP.md#7-day-two-operations) — the reference
below is the invariant + command list.

**Invariant: never raw `launchctl` for a code deploy.** The pipeline is
compile-check → import-check → tests → `bootout` → `bootstrap` → log
tail. Every step catches a class of production outage that raw
`launchctl bootout && bootstrap` hides.

```bash
# Standard restart (compile + import + tests + restart + auto-continuation)
./deploy/restart.sh

# Skip tests for faster iteration
./deploy/restart.sh --skip-tests

# Custom continuation message (Claude sees this after restart)
./deploy/restart.sh "Deploy complete — verify the new prompt."
```

Config via env: `LANDLINE_WORKSPACE`, `LANDLINE_REPO`, `LANDLINE_PLIST`,
`LANDLINE_LABEL` — all default to values that match the SETUP
walkthrough (workspace `~/.landline`, plist
`~/Library/LaunchAgents/com.landline.telegram-daemon.plist`, label
`com.landline.telegram-daemon`), so a stock install runs
`./deploy/restart.sh` with no env vars.

**Restarting from within the daemon's own Claude session: detach or die.**
`bootout` tears down the whole launchd job tree, and the daemon's SIGTERM
handler `terminate()`s its active Claude subprocess (`streaming.py`). A plain
foreground `restart.sh` launched *by that subprocess* is itself in the doomed
tree, so it can be SIGKILLed mid-run (before `bootstrap`), leaving the daemon
down until the watchdog recovers it. When the caller IS the daemon's own Claude
session (e.g. an agent asked to deploy a change), spawn the restart **detached**
so it outlives the bootout: `subprocess.Popen([...], start_new_session=True,
stdin=DEVNULL, stdout=<log>, stderr=STDOUT)`, the exact pattern
`runtime/commands.py` uses for `/doctor`. The continuation file
(`cache/restart-continuation.txt`) then resumes the session after the bounce. An
external caller (the operator's own terminal) is already outside the job tree
and needs no special handling.

## Do NOT

- Use `rm` — use `trash` for safe deletion.
- Commit PII, phone numbers, addresses, or secrets. Secrets go in
  Keychain.
- Add co-author trailers to commits.
- Restart the daemon without compile-checking first.
- Mix `fmt` helpers with `send_response` — those helpers return raw HTML
  tags and `send_response` runs markdown → HTML which would escape them.
  Use `send_html` for pre-built HTML (inside `transport/telegram/` only).
- Import a messaging backend from the core, or build backend markup in
  `landline.claude`.
- Add a second reader for the Claude subprocess stdout. `StreamPump`
  owns it.
- Touch the per-chat sender from `run_claude_streaming` after
  `handle.done.wait()` returns — the pump is the sole producer of turn
  content on the sender.
- Call `usage_stats.record_turn` synchronously from the pump thread.
- Clear `_pause_requested` at the start of `_invoke_claude_call`.
- Use `os.umask` — race-prone across threads.
- Add a runtime dependency without a hard, argued reason.
