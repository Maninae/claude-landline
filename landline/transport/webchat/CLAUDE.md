# `landline/transport/webchat/` — web chat backend

The browser chat as a Landline transport. Inbound: the web app drops one JSON file per owner action into `<chat_dir>/inbound/`. Outbound: every sink call appends one event to `<chat_dir>/events.jsonl`, which the web app streams to the client. Full contract table: [`docs/transport.md`](../../../docs/transport.md#how-web-chat-fills-the-contract).

## Modules

| Module | Responsibility |
|---|---|
| `transport.py` | `WebChatTransport`: poll thread (`/pause` fast path + wake), `drain` / `commit_item` / `release_items`, inert start, flush at stop |
| `drain_scan.py` | One drain pass over the spool: read, map, reject, throttle undeletable files |
| `spool.py` | Stateless spool reading: private-dir setup, listing, bounded read, payload validation |
| `spool_disposal.py` | Commit (unlink + fsync), reject (delete + reason record), prune `rejected/` |
| `inbound_items.py` | Spool message → `InboundItem`s (a `media` file: one per attachment, `<stem>#<index>`); the document-name lookup is injected |
| `spool_media.py` | Validation of a `media` file's `attachments` (counts, kinds, fixed mime/ext pairs, caps, voice duration) |
| `spool_errors.py` | Leaf: `SpoolRejected` |
| `media_layout.py` | Leaf: the web app's media store layout, id regex, per-kind pairs and caps |
| `media_files.py` | Read-only access to `<chat_dir>/media/`: document name from a sidecar, the safe copy behind `fetch_media` |
| `media_commits.py` | Which items of a multi-item spool file are committed, keyed on the file version (inode, mtime_ns, size) and full item count; unlink only after the last |
| `media_commit_store.py` | Partial commits saved to `inbound/.commits/<spool name>` (0600, atomic) so a restart redelivers only the uncommitted items; `.commits` is a checked private dir (a symlink makes the transport inert) and every record operation goes through one no-follow dir fd; a malformed record counts as absent; a complete record makes drain unlink the spool file |
| `bodies.py` | Encodable text, oversize body splitting, status line meta |
| `upkeep.py` | Lock publish, restart repair of open turns, private dir creation, privacy check (ok / refused / error) |
| `pending_writes.py` | The outbox policy: `QueuedEvent` (a saveable writer job), save at stop, replay at start |
| `outbox_store.py` | The outbox file: what is trusted (own regular 0600 file, sink event types, no NaN; symlink / EACCES / EPERM = refused), capped save and append, move aside |
| `output_lifecycle.py` | Mixin for the transport: outbox replay at first activation, stop flush + save, stuck-writer owner notice |
| `background_writer.py` | Ordered background thread for EVERY event-log write; retries a failed write in place until it lands |
| `privacy_lifecycle.py` | Mixin for the transport: inert on a confirmed refusal or an error streak, recover (repairing open turns), cooled-down owner notice |
| `sink.py` | `WebChatSink`: sink call → chat event (table in its module docstring) |
| `event_log.py` | Vendored chat event log, byte-identical to the web app's copy. FROZEN: do not edit here; change both copies together through the owner |
| `capabilities.py` | Leaf: name, owner ids, `WEBCHAT_CAPABILITIES` |
| `telegram_mirror.py` | `TelegramMirror`: Telegram traffic copied one way into this log (`origin "telegram"`), gated on unlocked + active, deduped by `mirror_id`, queued on the owner sink's writer |
| `mirror_media.py` | The mirror's photo copy into `media/` with an engine-shaped sidecar (`origin "mirror"`); the only Landline write to `media/` |
| `jpeg_dimensions.py` | Bounded JPEG SOF walk (4 MiB, 1024 markers) for the mirror's photo check |

## Rules

- Never log spool text, `unlock` passphrases, or event bodies. Log counts, kinds, item ids, exception class names.
- Fail closed, never fatal: a chat dir or spool dir that is a symlink, owned by someone else, or has group/other bits makes `start` log once and stay inert. Never raise out of `start`, never `sys.exit`.
- Never `os.umask`. Dirs are created then `os.chmod(0o700)`; spool files must already be 0600 (anything else is rejected).
- `commit_item` is durable (unlink + fsync of `inbound/`) and raises only if the unlink fails; an fsync error after it is logged by class name. `release_items` only forgets in-flight names so the next `drain` redelivers.
- `rejected/` keeps the newest `MAX_REJECTED_FILES` (50) records. `reject_spool_file` raises when the delete fails (no record written); `drain_scan.RejectRetryThrottle` then skips that file for 60 s.
- An `unlock` file whose `received_at` is more than `MAX_UNLOCK_AGE_SECONDS` (5 min) from now is rejected (`stale_unlock`) with one warning notice per drain asking to type it again. While inert, every refused check deletes `unlock` files (`spool_disposal.purge_unlock_files`, never follows a symlink). The inert owner notice from `start` goes out on a short-lived thread.
- Lock state comes only from `TransportContext.lock_state` (optional, read-only, any thread; absent means publish nothing). Published at `start` and from the poll thread at most once per second, through `WebChatSink.publish_lock_state` (the ONLY `meta.lock` writer; its notice body is always null), which dedups against the log's newest `meta.lock`.
- On every activation, turns the log shows open (not the live one) get a `turn_end`: `meta.reason="restart"` at start, `"recovered"` after an inert spell. At stop the live turn gets `"restart"` and receipts left at RECEIVED get a CLEARED ack.
- Privacy: inert on a real refusal (mode, owner, symlink; helper `PermissionError` without errno), confirmed once after 0.3 s, or after `PRIVACY_ERROR_LIMIT` (20) other errors in a row; a single error retries next tick and that tick serves nothing. While inert keep re-checking (every 2 s) and recover. Going inert publishes "locked" best effort and calls `hooks.notify_owner` at most once per episode and once per 10 minutes. `drain` reads nothing unless the check passes. Create dirs with `mkdir(mode=0o700)`.
- Every sink write (bubbles, status, notices, typing, acks, turn markers, lock publishes, open-turn repair) only queues on the sink's `background_writer.OrderedEventWriter`; nothing on any caller waits on `events.lock`. The writer retries a failed append in place (head of line, so order holds) with backoff: `OSError` and `ChatEventLogLockTimeout` forever, other errors 3 times then dropped with a log line; the class is logged once per streak. A lock timeout is never turned into a "could not be stored" notice. The queue is the "sent" point (at-least-once). `transport.stop` flushes it (bounded, 3 s), stops the writers (an un-landed head stays queued; later submits are refused, logged once) and saves the rest to `pending-writes.jsonl` (0600), replayed at the next first activation BEFORE the open-turn repair; a failed save raises one health alert. A head failing for 30 s tells the owner once per streak. A hard kill still loses queued events (documented in `docs/transport.md`). Lock notices are never saved; after a replay the lock state is published unconditionally. A refused outbox is renamed `pending-writes.unreadable-<ms>.jsonl` (kept, one alert), never deleted or replayed; a read error leaves it in place, retried from the poll tick with backoff (one alert after 5 failed reads; stop appends to it, capped). The post-replay removal job never raises (it must not hold the queue).
- Telegram mirror: `build_mirror("telegram")` only. Mirrored events go through `WebChatSink.queue_event(..., origin="telegram")`, so they share the one ordered writer and the outbox (records keep `origin`; the outbox accepts an `origin` line only as `"telegram"` with `user_msg` / `bubble_final` / `status` / `notice` and no `lock` / `client_msg_id(s)` / `(un)delivered` meta). Never a turn, typing or ack event with that origin. Nothing in this package ever sends to Telegram.
- Media: Landline only READS `<chat_dir>/media/` (the web app writes it), except the Telegram mirror's photo copy (`mirror_media.py`: content then sidecar, temp + fsync + rename, private dirs, 5 GiB floor). Content is `<id><ext>`, the sidecar `<id>.meta.json` (`media_layout.SIDECAR_SUFFIX`); the sidecar is read only for a document's `name` and can never be fetched as content (a JSON document's content is `<id>.json`). `fetch_media` copies, never moves; refuses a bad id, a symlink or foreign file, a non-private `media/`, a destination that is not a bare basename, and anything over the caller's or the kind's cap. A `media` spool file is unlinked only when every item from it is committed; `drain` registers each file's identity and FULL item count before it filters committed items out, so a redrain after a release never redelivers a committed item and a rewritten file starts over. Never log captions, document names or transcripts.
- `send_transcript` is called by the core voice handler (text before dispatch, None whenever the note is not dispatched, a pause included); it queues one `notice` with `meta.transcript` and a null body.
- `read_spool_file` turns ANY unexpected error into `SpoolRejected`; `drain` also contains per-file errors. Rejected files are deleted; `rejected/` holds `{reason, rejected_at}` records only.
- Bubble bodies are made encodable and split under the log's line cap (`bodies.py`); an event the log still refuses becomes a warning notice.
- `send_status` splits: TOOL runs → `status`, each NOTICE line → its own `notice`, order kept. `turn_end` always clears the current turn id.
- `request_pause` at most once per spool file, from whichever of the poll thread or `drain` sees it first; `wake()` only after the file is in place.
- No sink method raises a write error (only `send_media`, unsupported, and `publish_lock_state` for an unknown state or a failed first log read).
- Never infer lock state from text (LOCKED_HELP / the unlock reply are plain bubbles here): model output can match them exactly.
- No import of `landline.transport.telegram` (the `/pause` rule is duplicated in `spool.is_pause_text`; `test_webchat_spool.py` checks both agree). Nothing outside this package except `transport/registry.py` may import it.
- Python 3.9, stdlib only. Keep modules under ~300 lines.
