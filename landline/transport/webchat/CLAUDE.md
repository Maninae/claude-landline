# `landline/transport/webchat/` — web chat backend

The browser chat as a Landline transport. Inbound: the web app drops one JSON file per owner action into `<chat_dir>/inbound/`. Outbound: every sink call appends one event to `<chat_dir>/events.jsonl`, which the web app streams to the client. Full contract table: [`docs/transport.md`](../../../docs/transport.md#how-web-chat-fills-the-contract).

## Modules

| Module | Responsibility |
|---|---|
| `transport.py` | `WebChatTransport`: poll thread (`/pause` fast path + wake), `drain` / `commit_item` / `release_items`, inert start |
| `spool.py` | Stateless spool reading: private-dir setup, listing, bounded read, payload validation |
| `spool_disposal.py` | Commit (unlink + fsync), reject (quarantine or unlink when sensitive), prune `rejected/` |
| `inbound_items.py` | Pure spool message → `InboundItem` mapping |
| `sink.py` | `WebChatSink`: sink call → chat event (table in its module docstring) |
| `event_log.py` | Vendored chat event log, byte-identical to the web app's copy. FROZEN: do not edit here; change both copies together through the owner |
| `capabilities.py` | Leaf: name, owner ids, `WEBCHAT_CAPABILITIES` |

## Rules

- Never log spool text, `unlock` passphrases, or event bodies. Log counts, kinds, item ids, exception class names.
- Fail closed, never fatal: a chat dir or spool dir that is a symlink, owned by someone else, or has group/other bits makes `start` log once and stay inert. Never raise out of `start`, never `sys.exit`.
- Never `os.umask`. Dirs are created then `os.chmod(0o700)`; spool files must already be 0600 (anything else is rejected).
- `commit_item` is durable (unlink + fsync of `inbound/`) and raises only if the unlink fails; an fsync error after it is logged by class name. `release_items` only forgets in-flight names so the next `drain` redelivers.
- A rejected file that is or may be an `unlock` (`SpoolRejected.sensitive`) is unlinked, never quarantined. `rejected/` keeps the newest `MAX_REJECTED_FILES` (50).
- Lock state comes only from `TransportContext.lock_state` (optional; absent means publish nothing). Published at `start` and from `check_health` at most once per second, through `WebChatSink.publish_lock_state`, which dedups against its own lock meta and the log's newest `meta.lock`.
- `send_status` splits: TOOL runs → `status`, each NOTICE line → its own `notice`, order kept. `turn_end` always clears the current turn id.
- `request_pause` at most once per spool file, from whichever of the poll thread or `drain` sees it first; `wake()` only after the file is in place.
- `ack`, `send_typing`, `turn_boundary` never raise. `send_text` / `send_status` / `send_notice` may raise (the core handles it).
- LOCKED_HELP and the unlock reply are recognised by comparing with `config.LOCKED_HELP` / `config.UNLOCKED_REPLY`; never match on other text.
- No import of `landline.transport.telegram` (the `/pause` rule is duplicated in `spool.is_pause_text`; `test_webchat_spool.py` checks both agree). Nothing outside this package except `transport/registry.py` may import it.
- Python 3.9, stdlib only. Keep modules under ~300 lines.
