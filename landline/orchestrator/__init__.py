"""The Landline coordinator: ``LandlineDaemon`` and its per-batch pipeline.

- ``daemon.py``: the coordinator (state, host API, main loop).
- ``batch.py``: classify + process one drained batch of ``InboundItem``s.
- ``lock_gate.py``: passphrase tries, unlock replies, LOCKED_HELP.
- ``overflow.py``: the per-batch item cap.
- ``item_isolation.py`` + ``finished_items.py``: per-item failure isolation,
  commit-only retries for finished items.
- ``restart.py``: the restart-continuation two-phase commit.

Tests patch names on the module that uses them (e.g.
``landline.orchestrator.daemon.save_state``,
``landline.orchestrator.batch.drain_inject_queue``).
"""

from landline.orchestrator.daemon import LandlineDaemon

__all__ = ["LandlineDaemon"]
