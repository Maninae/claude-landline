# `landline/transport/webchat/` — web chat backend

The browser chat as a Landline transport. Inbound: the web app drops one JSON file per owner action into `<chat_dir>/inbound/`. Outbound: every sink call appends one event to `<chat_dir>/events.jsonl`, which the web app streams to the client. Full contract table: [`docs/transport.md`](../../../docs/transport.md#how-web-chat-fills-the-contract).

## Modules

| Module | Responsibility |
|---|---|
| `transport.py` | `WebChatTransport`: poll thread (`/pause` fast path + wake), `drain` / `commit_item` / `release_items`, inert start |
| `spool.py` | Stateless spool reading: private-dir setup, listing, bounded read, payload validation |
| `spool_disposal.py` | Commit (unlink + fsync), reject (delete + reason record), prune `rejected/` |
| `inbound_items.py` | Pure spool message → `InboundItem` mapping |
| `bodies.py` | Encodable text, oversize body splitting |
| `upkeep.py` | Lock publish, restart repair of open turns, private dir creation, privacy check (ok / refused / error) |
| `background_writer.py` | Ordered background thread for receipt writes (ack, typing) |
| `privacy_lifecycle.py` | Mixin for the transport: inert on a confirmed refusal, retry on errors, recover, owner notice |
| `sink.py` | `WebChatSink`: sink call → chat event (table in its module docstring) |
| `event_log.py` | Vendored chat event log, byte-identical to the web app's copy. FROZEN: do not edit here; change both copies together through the owner |
| `capabilities.py` | Leaf: name, owner ids, `WEBCHAT_CAPABILITIES` |

## Rules

- Never log spool text, `unlock` passphrases, or event bodies. Log counts, kinds, item ids, exception class names.
- Fail closed, never fatal: a chat dir or spool dir that is a symlink, owned by someone else, or has group/other bits makes `start` log once and stay inert. Never raise out of `start`, never `sys.exit`.
- Never `os.umask`. Dirs are created then `os.chmod(0o700)`; spool files must already be 0600 (anything else is rejected).
- `commit_item` is durable (unlink + fsync of `inbound/`) and raises only if the unlink fails; an fsync error after it is logged by class name. `release_items` only forgets in-flight names so the next `drain` redelivers.
- `rejected/` keeps the newest `MAX_REJECTED_FILES` (50) records.
- Lock state comes only from `TransportContext.lock_state` (optional, read-only, any thread; absent means publish nothing). Published at `start` and from the poll thread at most once per second, through `WebChatSink.publish_lock_state` (the ONLY `meta.lock` writer; its notice body is always null), which dedups against the log's newest `meta.lock`.
- At first activation, turns the log shows open get a `turn_end` with `meta.reason="restart"`.
- Privacy: inert only on a real refusal (mode, owner, symlink; helper `PermissionError` without errno), confirmed once after 0.3 s; any other error retries next tick. While inert keep re-checking (every 2 s) and recover. Going inert publishes "locked" best effort and calls `hooks.notify_owner` once per episode. `drain` reads nothing unless the check passes. Create dirs with `mkdir(mode=0o700)`.
- `ack` and `send_typing` only queue on `background_writer.OrderedEventWriter`; nothing on the main loop may wait on `events.lock` for a receipt. A `ChatEventLogLockTimeout` on content writes is raised (busy), never turned into a "could not be stored" notice.
- `read_spool_file` turns ANY unexpected error into `SpoolRejected`; `drain` also contains per-file errors. Rejected files are deleted; `rejected/` holds `{reason, rejected_at}` records only.
- Bubble bodies are made encodable and split under the log's line cap (`bodies.py`); an event the log still refuses becomes a warning notice.
- `send_status` splits: TOOL runs → `status`, each NOTICE line → its own `notice`, order kept. `turn_end` always clears the current turn id.
- `request_pause` at most once per spool file, from whichever of the poll thread or `drain` sees it first; `wake()` only after the file is in place.
- `ack`, `send_typing`, `turn_boundary` never raise. `send_text` / `send_status` / `send_notice` may raise (the core handles it).
- Never infer lock state from text (LOCKED_HELP / the unlock reply are plain bubbles here): model output can match them exactly.
- No import of `landline.transport.telegram` (the `/pause` rule is duplicated in `spool.is_pause_text`; `test_webchat_spool.py` checks both agree). Nothing outside this package except `transport/registry.py` may import it.
- Python 3.9, stdlib only. Keep modules under ~300 lines.
