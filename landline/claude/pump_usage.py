"""Usage accounting for the stdout pump: a dispatched turn's result fields onto its handle, and an
unsolicited turn's usage into the daily aggregate (off the pump thread)."""

import threading
from typing import Any, Dict

from landline.runtime.logging import log


def capture_usage_fields(event: Dict, handle: Any) -> None:
    """Copy optional accounting fields from a ``result`` event onto the handle.

    Fields: ``usage`` (in/out/cache tokens), ``modelUsage`` (per-model),
    ``total_cost_usd``, ``num_turns``, ``duration_ms``. Defensive
    isinstance checks — CC event shapes drift and a missing/renamed key
    must never crash the pump thread.
    """
    usage = event.get("usage")
    if isinstance(usage, dict):
        handle.result_usage = usage
    model_usage = event.get("modelUsage")
    if isinstance(model_usage, dict):
        handle.result_model_usage = model_usage
    total_cost = event.get("total_cost_usd")
    if isinstance(total_cost, (int, float)):
        handle.result_total_cost_usd = float(total_cost)
    num_turns = event.get("num_turns")
    if isinstance(num_turns, int):
        handle.result_num_turns = num_turns
    duration_ms = event.get("duration_ms")
    if isinstance(duration_ms, int):
        handle.result_duration_ms = duration_ms

def record_unsolicited_usage(event: Dict) -> None:
    """Persist an unsolicited (background) turn's usage into the daily aggregate.

    - Fire-and-forget: fully wrapped so a broken usage_stats never affects
      the pump's routing. Lazy import keeps pump import-time side-effect-free.
    - Dispatched to a daemon thread — ``usage_stats.record_turn`` does a
      synchronous ``os.fsync`` inside its module-level ``_lock``; calling
      it on the pump thread would let a competing dispatch-thread
      ``record_turn`` (SSD stall) back-pressure the stdout pipe and break
      the "one reader for the process's life" invariant. See
      docs/ARCHITECTURE.md § StreamPump.
    """
    try:
        usage_snapshot = (
            event.get("usage")
            if isinstance(event.get("usage"), dict) else None
        )
        model_usage_snapshot = (
            event.get("modelUsage")
            if isinstance(event.get("modelUsage"), dict) else None
        )
        total_cost_snapshot = (
            float(event["total_cost_usd"])
            if isinstance(event.get("total_cost_usd"), (int, float))
            else None
        )
        duration_snapshot = (
            event.get("duration_ms")
            if isinstance(event.get("duration_ms"), int) else None
        )
    except Exception as capture_error:
        log(
            f"usage_stats.record_turn (unsolicited) capture failed: "
            f"{capture_error}"
        )
        return

    def _record_in_background() -> None:
        try:
            from landline.runtime import usage_stats
            usage_stats.record_turn(
                result_usage=usage_snapshot,
                result_model_usage=model_usage_snapshot,
                total_cost_usd=total_cost_snapshot,
                duration_ms=duration_snapshot,
                dispatched=False,
            )
        except Exception as stats_error:
            log(
                f"usage_stats.record_turn (unsolicited) failed: "
                f"{stats_error}"
            )

    try:
        threading.Thread(
            target=_record_in_background,
            daemon=True,
            name="landline-usage-stats",
        ).start()
    except Exception as spawn_error:
        # Thread creation failed (resource exhaustion). Pump keeps going
        # — losing one unsolicited bucket update beats stalling the pipe.
        log(
            f"usage_stats.record_turn (unsolicited) thread spawn "
            f"failed: {spawn_error}"
        )
