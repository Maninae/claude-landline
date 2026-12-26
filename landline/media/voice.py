"""Voice-note handling: lazy fetch, bounded decode, local whisper transcribe, dispatch.

Voice / audio / video_note items go through local whisper and reach Claude
as if typed.

- Lock gate BEFORE any fetch (a locked session must not leave audio in cache).
- Duration guard BEFORE fetch: a declared ``int(duration)`` over
  ``VOICE_MAX_DURATION_SECONDS`` sends a compact notice and commits.
- The declared duration is only a hint: ``voice_decode`` clips the fetched file
  to at most ``VOICE_DECODE_MAX_SECONDS`` of real audio, and whisper only ever
  sees that clip. Real audio past it gets the too-long notice, no whisper run.
  Decode and whisper share the one ``VOICE_TRANSCRIBE_TIMEOUT_SECONDS`` budget.
- Decode or whisper failure (timeout / non-zero / empty / no ffmpeg) sends a
  notice, no dispatch, commits. Nothing here raises, so the dispatch loop can't wedge.
- /pause: a pause already set BEFORE the decode starts lets it and whisper finish
  (the pause re-anchors on the Claude turn, so voice content is never dropped);
  a pause DURING the decode or whisper kills it and sends "(Paused.)".
- The transcript is UNTRUSTED: wrapped in ``<voice_note>`` after
  ``runtime.prompt_guard`` neutralizes frame tags (any case, blanks inside) and
  forged header lines (``[via web]`` ...). It never reaches the daemon log.
- ``Sink.send_transcript`` (web chat shows it under the owner's bubble;
  Telegram no-ops): the text right BEFORE dispatch; None on every other exit
  that ends the item without a transcript (lock gate, too long, failed
  download, decode or whisper failure, timeout, pause), so the client never
  waits on "Transcribing..." forever.
"""

from pathlib import Path
from typing import List, NamedTuple, Optional, TYPE_CHECKING

from landline.config import (
    TELEGRAM_VOICE_DIR,
    USER_NAME,
    VOICE_ALLOWED_EXTENSIONS,
    VOICE_DECODE_SLACK_SECONDS,
    VOICE_DECODE_TIMEOUT_SECONDS,
    VOICE_MAX_DURATION_SECONDS,
    VOICE_TRANSCRIBE_TIMEOUT_SECONDS,
    WHISPER_LANGUAGE,
    WHISPER_MODEL,
    WHISPER_MODEL_DIR,
)
from landline.media.common import clear_acks, file_timestamp
from landline.media.filenames import safe_basename
from landline.media.transcribe import TranscribeResult, transcribe_file
from landline.media.voice_decode import bounded_voice_clip
from landline.runtime.logging import log
from landline.runtime.owner_mirror import mirror_voice_item
from landline.runtime.prompt_guard import neutralize_caption_text
from landline.runtime.source_tag import prefix_source_tag
from landline.runtime.state import log_conversation
from landline.transport.base import InboundItem, MediaRef

if TYPE_CHECKING:  # pragma: no cover - typing-only
    from landline.orchestrator.daemon import LandlineDaemon

# Longest real audio whisper is ever handed (the declared duration is only a hint).
VOICE_DECODE_MAX_SECONDS = VOICE_MAX_DURATION_SECONDS + VOICE_DECODE_SLACK_SECONDS



class BoundedTranscript(NamedTuple):
    """``transcribe_bounded``'s outcome: whisper's result and the clip's real decoded length (None if unknown)."""

    result: TranscribeResult
    decoded_seconds: Optional[float]


# Synthesized extension per source field when the sender gave no file name.
_DEFAULT_VOICE_EXT_BY_SOURCE = {
    "voice": ".ogg",
    "audio": ".m4a",
    "video_note": ".mp4",
}


def process_voice_batch(daemon: "LandlineDaemon", items: List[InboundItem]) -> None:
    """Transcribe each voice item in order and dispatch its transcript.

    One batch-level lock gate (one LOCKED_HELP per batch); a locked batch
    clears 👀 on every item.
    """
    if not items:
        return
    if daemon._check_lock_gate(items):
        clear_acks(daemon, items)
        for item in items:
            _send_transcript(daemon, item, None)
        return
    for item in items:
        dispatch_voice(daemon, item)


def _send_transcript(daemon: "LandlineDaemon", item: InboundItem, text: Optional[str]) -> None:
    """``Sink.send_transcript`` for ``item``; a sink without it, or any error, is ignored.

    Never mirrors: the lock-gate exits call this too, and the mirror hooks run
    only after the gate (``_bail`` and the success path call ``mirror_voice_item``).
    """
    try:
        send_transcript = getattr(daemon._sink_for_item(item), "send_transcript", None)
        if send_transcript is not None:
            send_transcript(item.ack_ref, text)
    except Exception as transcript_error:
        log("Voice transcript marker failed (ignored): %s" % type(transcript_error).__name__)


def _format_duration(seconds: int) -> str:
    """Format seconds as ``M:SS``. 0-safe."""
    seconds = max(0, int(seconds))
    m, s = divmod(seconds, 60)
    return "%d:%02d" % (m, s)


def _voice_filename(media: MediaRef) -> str:
    """Safe local filename for fetched audio.

    Prefers the sender's ``original_filename`` (sanitized); otherwise
    synthesizes ``voice_<ts>`` with an extension chosen by source field.
    """
    raw_name = media.original_filename
    if isinstance(raw_name, str) and raw_name:
        sanitized = safe_basename(raw_name, VOICE_ALLOWED_EXTENSIONS)
        if sanitized:
            return sanitized
    ext = _DEFAULT_VOICE_EXT_BY_SOURCE.get(media.source_field, ".ogg")
    return "voice_%s%s" % (file_timestamp(), ext)


def _bail(daemon: "LandlineDaemon", item: InboundItem, notice: Optional[str]) -> None:
    """Send ``notice`` (if any), mark the transcript failed, clear 👀, commit (after the lock gate)."""
    mirror_voice_item(daemon, item, None)
    _send_transcript(daemon, item, None)
    if notice is not None:
        daemon._sink_for_item(item).send_text(notice)
    clear_acks(daemon, [item])
    daemon._commit_item(item)


def failure_notice(error: Optional[str]) -> str:
    """Owner-facing notice for a voice note that ends without a transcript (not a pause)."""
    if error == "too_long":
        return "(Voice note too long — the audio runs past %ds, cap %ds. Try under %ds.)" % (
            VOICE_DECODE_MAX_SECONDS, VOICE_MAX_DURATION_SECONDS, VOICE_MAX_DURATION_SECONDS,
        )
    if error == "timeout":
        return "(Couldn't transcribe that voice note — took too long. Try a shorter one.)"
    return "(Couldn't transcribe that voice note. Try again or send text.)"


def transcribe_bounded(audio_path: Path, pause_flag: Optional[object]) -> BoundedTranscript:
    """Clip ``audio_path`` to at most ``VOICE_DECODE_MAX_SECONDS`` of real audio, then whisper the clip.

    - The decode and whisper share one ``VOICE_TRANSCRIBE_TIMEOUT_SECONDS`` budget,
      so the main loop blocks no longer than before.
    - A refused decode comes back as a failed ``TranscribeResult`` with the
      decode's error (``too_long``, ``paused``, ``timeout``, ...).
    - ``decoded_seconds`` is the clip's real length, which the prompt shows
      instead of the sender's declared duration.
    """
    decode_timeout = min(VOICE_DECODE_TIMEOUT_SECONDS, VOICE_TRANSCRIBE_TIMEOUT_SECONDS)
    with bounded_voice_clip(audio_path, VOICE_DECODE_MAX_SECONDS, decode_timeout, pause_flag) as clip:
        if not clip.ok or clip.wav_path is None:
            return BoundedTranscript(TranscribeResult(
                ok=False, text="", duration_seconds=clip.elapsed_seconds, error=clip.error), clip.decoded_seconds)
        whisper_budget = VOICE_TRANSCRIBE_TIMEOUT_SECONDS - clip.elapsed_seconds
        if whisper_budget <= 0:
            return BoundedTranscript(TranscribeResult(
                ok=False, text="", duration_seconds=clip.elapsed_seconds, error="timeout"), clip.decoded_seconds)
        return BoundedTranscript(transcribe_file(
            clip.wav_path,
            model=WHISPER_MODEL,
            model_dir=WHISPER_MODEL_DIR,
            language=WHISPER_LANGUAGE,
            timeout_seconds=whisper_budget,
            pause_flag=pause_flag,
        ), clip.decoded_seconds)


def dispatch_voice(daemon: "LandlineDaemon", item: InboundItem) -> None:
    """Handle one voice/audio/video_note item end-to-end."""
    # Per-item re-check: the batch-level gate may have raced a lock transition.
    if daemon._check_lock_gate([item]):
        clear_acks(daemon, [item])
        _send_transcript(daemon, item, None)
        return

    chat_id = item.conversation_id
    if not item.media:
        log(
            f"Voice dispatch: message had no recognized voice field "
            f"(chat={chat_id})"
        )
        _bail(daemon, item, None)
        return
    media = item.media[0]

    try:
        duration_s = int(media.duration_seconds or 0)
    except (TypeError, ValueError):
        duration_s = 0

    if duration_s > VOICE_MAX_DURATION_SECONDS:
        log(
            f"Voice too long ({duration_s}s > {VOICE_MAX_DURATION_SECONDS}s), "
            f"chat={chat_id}"
        )
        _bail(
            daemon, item,
            "(Voice note too long — %ds, cap %ds. Try under %ds.)" % (
                duration_s,
                VOICE_MAX_DURATION_SECONDS,
                VOICE_MAX_DURATION_SECONDS,
            ),
        )
        return

    filename = f"{file_timestamp()}_{_voice_filename(media)}"
    local_path = daemon._fetch_media(
        item, media, filename, target_dir=TELEGRAM_VOICE_DIR,
    )
    if not local_path:
        log(f"Voice download failed for chat {chat_id}")
        _bail(daemon, item, "(Failed to download the voice note — please try again.)")
        return

    # Only a pause that arrives DURING the decode or whisper aborts it (see module docstring).
    pause_flag = getattr(daemon, "_pause_requested", None)
    already_paused_at_start = False
    if pause_flag is not None:
        try:
            already_paused_at_start = bool(pause_flag.is_set())
        except Exception:
            already_paused_at_start = False
    effective_pause_flag = None if already_paused_at_start else pause_flag
    result, decoded_seconds = transcribe_bounded(Path(local_path), effective_pause_flag)

    if not result.ok:
        if result.error == "paused":
            # Mirrors the dispatcher's pause finalize: "(Paused.)" then clear
            # the flag, so a still-pending /pause item takes the
            # "already consumed" branch. The voice content is NOT dispatched;
            # the failure marker still ends the client's "Transcribing...".
            mirror_voice_item(daemon, item, None)   # owner message before "(Paused.)"; _bail's repeat is deduped
            daemon._sink_for_item(item).send_text("(Paused.)")
            if pause_flag is not None:
                try:
                    pause_flag.clear()
                except Exception:
                    pass
            _bail(daemon, item, None)
            return
        _bail(daemon, item, failure_notice(result.error))
        return

    safe_text = neutralize_caption_text(result.text)
    # The real decoded length, not the sender's declared one (unknown only in stubbed tests).
    shown_seconds = int(round(decoded_seconds)) if decoded_seconds is not None else duration_s
    prompt_text = prefix_source_tag(
        "[voice note, %s, transcribed locally with whisper]\n"
        "<voice_note>\n%s\n</voice_note>" % (_format_duration(shown_seconds), safe_text),
        [item],
    )

    log(
        "Voice prompt: chat=%s duration=%ds chars=%d"
        % (chat_id, duration_s, len(result.text))
    )
    log_conversation(
        USER_NAME, "[voice] (%ds, %d chars)" % (duration_s, len(result.text)),
    )

    mirror_voice_item(daemon, item, result.text)
    _send_transcript(daemon, item, result.text)
    # Acks only this voice item: an earlier failure in the batch keeps its own.
    daemon._inject_and_dispatch(prompt_text, [item])
