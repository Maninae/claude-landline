"""Bound what whisper decodes: clip a fetched voice note to a private WAV before whisper sees it.

A voice note's declared duration (Telegram's ``duration``, the web spool's
``duration_s``) is only a hint the sender controls, and a container header is
just as easy to forge. Whisper decodes whatever the file really holds, so a
small file can carry hours of audio (memory and main-loop time grow with it).
This module makes the real decode the bound, for every transport:

- ffmpeg decodes at most ``max_seconds + 1`` seconds into 16 kHz mono PCM WAV
  (``-t``, plus a ``-fs`` byte cap as a second stop), inside a fresh 0700
  directory under the voice cache; nothing else ever reaches whisper.
- Decoded audio longer than ``max_seconds`` is ``too_long``: whisper never runs.
- The decode runs under the same interruptible runner as whisper: /pause kills
  it (``paused``), a wall-clock cap kills it (``timeout``); a missing ffmpeg is
  ``ffmpeg_missing`` and a decode error ``decode_failed`` (fail closed).
- ffmpeg may only open plain files (``-protocol_whitelist file``) through the
  single-file audio demuxers in ``VOICE_INPUT_DEMUXERS`` (``-format_whitelist``):
  content shaped like a playlist, concat script, manifest or SDP never makes it
  read another file. The list is wider than ``VOICE_ALLOWED_EXTENSIONS`` on
  purpose: a Telegram ``audio`` item with another extension (``song.flac``) is
  cached under a synthesized ``.m4a`` name and ffmpeg picks the demuxer from content.
- MP4 external data references stay off: ``enable_drefs`` and ``use_absolute_path``
  keep their ffmpeg default (false). They cannot be set explicitly in this one argv,
  because ffmpeg refuses a demuxer option the chosen demuxer lacks (every non-mov input).
- The clip directory is removed when the ``with`` block exits.
- Whisper resamples to 16 kHz mono itself, so an honest note gives whisper the
  same samples as before.
- Never logs a path or any content: only seconds, elapsed time and error class.

Python 3.9, stdlib only.
"""

import os
import shutil
import subprocess
import tempfile
import time
import wave
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, NamedTuple, Optional

from landline.config import FFMPEG_BIN, MEDIA_CACHE_DIR_MODE, TELEGRAM_VOICE_DIR, WHISPER_BIN
from landline.media.transcribe import _PauseInterrupted, _run_whisper_interruptible
from landline.runtime.logging import log

CLIP_SAMPLE_RATE_HZ = 16000
CLIP_BYTES_PER_SECOND = CLIP_SAMPLE_RATE_HZ * 2  # mono s16le
CLIP_HEADER_ROOM_BYTES = 64 * 1024
CLIP_FILENAME = "voice.wav"
# Single-file audio demuxers only: no playlist, concat, manifest, image-sequence or network demuxer.
# mov (.m4a/.mp4/.3gp), ogg, mp3, wav, raw ADTS aac, plus what honest Telegram ``audio``
# items carry: flac, matroska (.mka/.webm), aiff, caf, asf (.wma), w64, ac3, tta, wv, mpeg (PS), amr.
VOICE_INPUT_DEMUXERS = "mov,ogg,mp3,wav,aac,flac,matroska,aiff,caf,asf,w64,ac3,tta,wv,mpeg,amr"


class BoundedVoiceClip(NamedTuple):
    """Outcome of ``bounded_voice_clip``.

    Attributes:
        ok: True when ``wav_path`` holds the whole note, at most ``max_seconds`` long.
        wav_path: the clip to hand whisper (only when ``ok``).
        decoded_seconds: real decoded length when known.
        elapsed_seconds: wall-clock time the decode took.
        error: ``too_long`` / ``paused`` / ``timeout`` / ``ffmpeg_missing`` / ``decode_failed``.
    """

    ok: bool
    wav_path: Optional[Path]
    decoded_seconds: Optional[float]
    elapsed_seconds: float
    error: Optional[str]


def resolve_ffmpeg_bin() -> str:
    """The ffmpeg to run: an explicit path as given, else PATH, else next to an absolute whisper."""
    if os.sep in FFMPEG_BIN:
        return FFMPEG_BIN
    on_path = shutil.which(FFMPEG_BIN)
    if on_path:
        return on_path
    if os.path.isabs(WHISPER_BIN):
        beside_whisper = os.path.join(os.path.dirname(WHISPER_BIN), FFMPEG_BIN)
        if os.path.isfile(beside_whisper) and os.access(beside_whisper, os.X_OK):
            return beside_whisper
    return FFMPEG_BIN  # Popen raises FileNotFoundError -> ffmpeg_missing


def clip_command(ffmpeg_bin: str, audio_path: Path, wav_path: Path, max_seconds: float) -> list:
    """Fixed argv: decode at most ``max_seconds + 1`` s of the first audio stream to mono 16 kHz WAV."""
    decode_limit_seconds = int(max_seconds) + 1
    return [
        ffmpeg_bin, "-nostdin", "-hide_banner", "-loglevel", "error",
        "-protocol_whitelist", "file", "-format_whitelist", VOICE_INPUT_DEMUXERS,
        "-i", str(audio_path),
        "-vn", "-sn", "-dn",
        "-t", str(decode_limit_seconds),
        "-ac", "1", "-ar", str(CLIP_SAMPLE_RATE_HZ), "-c:a", "pcm_s16le",
        "-fs", str(decode_limit_seconds * CLIP_BYTES_PER_SECOND + CLIP_HEADER_ROOM_BYTES),
        "-f", "wav", "-y", str(wav_path),
    ]


def wav_duration_seconds(wav_path: Path) -> Optional[float]:
    """Length of a PCM WAV in seconds, or None when it cannot be read."""
    try:
        with wave.open(str(wav_path), "rb") as clip:
            frame_rate = clip.getframerate()
            return clip.getnframes() / float(frame_rate) if frame_rate > 0 else None
    except (wave.Error, EOFError, OSError):
        return None


def decode_clip(audio_path: Path, wav_path: Path, max_seconds: float, timeout_seconds: int,
                pause_flag: Optional[Any]) -> BoundedVoiceClip:
    """Run the bounded decode into ``wav_path`` and judge the result (see the module docstring)."""
    started_at = time.time()

    def outcome(error: Optional[str], decoded: Optional[float] = None) -> BoundedVoiceClip:
        return BoundedVoiceClip(ok=error is None, wav_path=wav_path if error is None else None,
                                decoded_seconds=decoded, elapsed_seconds=time.time() - started_at, error=error)

    cmd = clip_command(resolve_ffmpeg_bin(), audio_path, wav_path, max_seconds)
    try:
        proc = _run_whisper_interruptible(cmd, timeout_seconds, pause_flag, started_at)
    except subprocess.TimeoutExpired:
        log("voice_decode: ffmpeg timeout after %.1fs (cap %ds)" % (time.time() - started_at, timeout_seconds))
        return outcome("timeout")
    except _PauseInterrupted:
        log("voice_decode: interrupted by /pause after %.1fs" % (time.time() - started_at))
        return outcome("paused")
    except FileNotFoundError:
        log("voice_decode: ffmpeg not found (%s)" % FFMPEG_BIN)
        return outcome("ffmpeg_missing")
    except Exception as run_error:
        log("voice_decode: ffmpeg failed to start (%s)" % type(run_error).__name__)
        return outcome("decode_failed")
    if proc.returncode != 0:
        log("voice_decode: ffmpeg exit %s" % proc.returncode)
        return outcome("decode_failed")
    decoded = wav_duration_seconds(wav_path)
    if decoded is None or decoded <= 0:
        log("voice_decode: no audio decoded")
        return outcome("decode_failed", decoded)
    if decoded > max_seconds:
        log("voice_decode: audio runs past %ds (declared length ignored)" % int(max_seconds))
        return outcome("too_long", decoded)
    return outcome(None, decoded)


@contextmanager
def bounded_voice_clip(audio_path: Path, max_seconds: float, timeout_seconds: int,
                       pause_flag: Optional[Any] = None) -> Iterator[BoundedVoiceClip]:
    """Yield a ``BoundedVoiceClip`` for ``audio_path``; the clip directory is removed on exit.

    Args:
        max_seconds: longest real audio accepted (the cap plus its slack).
        timeout_seconds: wall-clock cap on the decode.
        pause_flag: the daemon's ``PauseFlag`` (or None: not interruptible by /pause).
    """
    try:
        TELEGRAM_VOICE_DIR.mkdir(parents=True, exist_ok=True, mode=MEDIA_CACHE_DIR_MODE)
        clip_dir = tempfile.mkdtemp(prefix="clip_", dir=str(TELEGRAM_VOICE_DIR))
    except OSError as mkdir_error:
        log("voice_decode: cannot make a clip dir (%s)" % type(mkdir_error).__name__)
        yield BoundedVoiceClip(ok=False, wav_path=None, decoded_seconds=None, elapsed_seconds=0.0,
                               error="decode_failed")
        return
    try:
        yield decode_clip(audio_path, Path(clip_dir) / CLIP_FILENAME, max_seconds, timeout_seconds, pause_flag)
    finally:
        shutil.rmtree(clip_dir, ignore_errors=True)
