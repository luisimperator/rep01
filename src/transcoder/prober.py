"""
FFprobe video analysis module.

Probes video files to detect codec, duration, and other properties.
"""

from __future__ import annotations

import json
import logging
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .ffmpeg_builder import VideoInfo
from .utils import SUBPROCESS_FLAGS

logger = logging.getLogger(__name__)


class ProbeError(Exception):
    """Error during video probing."""
    pass


class ProbeNotRun(ProbeError):
    """ffprobe never got to judge the file (timeout, process killed). Says
    nothing about the file, so it must be tried again, not marked corrupt."""
    pass


@dataclass
class ProbeResult:
    """Result of video probe."""
    video_info: VideoInfo
    raw_data: dict[str, Any]
    is_hevc: bool


def probe_video(
    input_path: Path,
    ffprobe_path: str = "ffprobe",
    timeout: int = 180,
) -> ProbeResult:
    """
    Probe video file to get codec and format information.

    Args:
        input_path: Path to video file.
        ffprobe_path: Path to ffprobe binary.
        timeout: Command timeout in seconds.

    Returns:
        ProbeResult with video information.

    Raises:
        ProbeError: If probe fails.
    """
    if not input_path.exists():
        raise ProbeError(f"Input file not found: {input_path}")

    cmd = [
        ffprobe_path,
        "-v", "error",      # the reason lands in stderr ("moov atom not found")
        "-print_format", "json",
        "-show_format",
        "-show_streams",
        str(input_path),
    ]

    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True, encoding="utf-8", errors="replace",
            timeout=timeout,
            **SUBPROCESS_FLAGS,
        )

        if result.returncode != 0:
            reason = (result.stderr or "").strip()
            if not reason:
                raise ProbeNotRun(f"ffprobe exited ({result.returncode}) without a reason")
            raise ProbeError(f"ffprobe failed: {reason[-300:]}")

        data = json.loads(result.stdout)

    except subprocess.TimeoutExpired:
        raise ProbeNotRun(f"ffprobe timeout after {timeout}s")
    except json.JSONDecodeError as e:
        raise ProbeError(f"Failed to parse ffprobe output: {e}")
    except FileNotFoundError:
        raise ProbeError(f"ffprobe not found at: {ffprobe_path}")

    # Find video stream
    video_stream = None
    audio_stream = None
    has_subtitles = False

    for stream in data.get('streams', []):
        codec_type = stream.get('codec_type')
        if codec_type == 'video' and video_stream is None:
            video_stream = stream
        elif codec_type == 'audio' and audio_stream is None:
            audio_stream = stream
        elif codec_type == 'subtitle':
            has_subtitles = True

    if not video_stream:
        raise ProbeError("No video stream found in file")

    # Extract video info
    codec_name = video_stream.get('codec_name', 'unknown')
    width = int(video_stream.get('width', 0))
    height = int(video_stream.get('height', 0))
    pix_fmt = video_stream.get('pix_fmt', 'yuv420p')

    # Parse frame rate
    fps = _parse_frame_rate(video_stream.get('r_frame_rate', '30/1'))

    # Parse duration (from format or stream)
    format_info = data.get('format', {})
    duration_str = video_stream.get('duration') or format_info.get('duration', '0')
    try:
        duration_sec = float(duration_str)
    except (ValueError, TypeError):
        duration_sec = 0.0

    # Parse bitrate
    bitrate_str = video_stream.get('bit_rate') or format_info.get('bit_rate', '0')
    try:
        bitrate_kbps = int(int(bitrate_str) / 1000)
    except (ValueError, TypeError):
        bitrate_kbps = 0

    # Detect bit depth
    bit_depth = _detect_bit_depth(video_stream, pix_fmt)

    # Detect chroma subsampling from pix_fmt (or H.264 profile string fallback).
    chroma = _detect_chroma(video_stream, pix_fmt)

    # Color metadata. Ffprobe omits the field entirely when the encoder
    # didn't write it (Sony S-Log3 from A7siii is the canonical case),
    # so a missing key stays None and the builder will skip the flag.
    color_primaries = video_stream.get('color_primaries')
    color_transfer = video_stream.get('color_transfer')
    color_space = video_stream.get('color_space')
    color_range = video_stream.get('color_range')
    # Normalize 'unknown' / empty / 'reserved' to None so callers don't
    # forward useless tags.
    def _norm(v: str | None) -> str | None:
        if not v:
            return None
        s = str(v).strip().lower()
        if s in {"unknown", "unspecified", "reserved", "n/a", ""}:
            return None
        return s
    color_primaries = _norm(color_primaries)
    color_transfer = _norm(color_transfer)
    color_space = _norm(color_space)
    color_range = _norm(color_range)

    # Audio codec
    audio_codec = audio_stream.get('codec_name') if audio_stream else None

    # Timecode: try the video stream's tags first (BMD/Apple cameras put it
    # there as e.g. "timecode": "14:39:32;17"), then fall back to a tmcd
    # data stream's tags. Premiere/Resolve read this when the H.265 lands
    # in a project — without it the multi-cam sync is gone.
    timecode = None
    for s in data.get('streams', []):
        tags = s.get('tags') or {}
        tc = tags.get('timecode') or tags.get('TIMECODE')
        if tc:
            timecode = tc
            break

    video_info = VideoInfo(
        codec_name=codec_name,
        width=width,
        height=height,
        fps=fps,
        duration_sec=duration_sec,
        bitrate_kbps=bitrate_kbps,
        bit_depth=bit_depth,
        pix_fmt=pix_fmt,
        has_audio=audio_stream is not None,
        has_subtitles=has_subtitles,
        audio_codec=audio_codec,
        timecode=timecode,
        chroma=chroma,
        color_primaries=color_primaries,
        color_transfer=color_transfer,
        color_space=color_space,
        color_range=color_range,
    )

    # Check if already HEVC (R1)
    is_hevc = codec_name.lower() in ('hevc', 'h265', 'hev1', 'hvc1')

    return ProbeResult(
        video_info=video_info,
        raw_data=data,
        is_hevc=is_hevc,
    )


def _parse_frame_rate(rate_str: str) -> float:
    """Parse frame rate string (e.g., '30/1' or '29.97')."""
    try:
        if '/' in rate_str:
            num, den = rate_str.split('/')
            return float(num) / float(den)
        return float(rate_str)
    except (ValueError, ZeroDivisionError):
        return 30.0


def _detect_chroma(video_stream: dict[str, Any], pix_fmt: str) -> str:
    """Detect chroma subsampling — '420' | '422' | '444'.

    pix_fmt is the canonical signal (yuv420p, yuv422p10le, yuv444p, etc.).
    H.264 'profile' strings ('High 4:2:2', 'High 4:4:4 Predictive') are a
    secondary fallback when pix_fmt isn't recognized.
    """
    pf = (pix_fmt or "").lower()
    if "444" in pf:
        return "444"
    if "422" in pf:
        return "422"
    if "420" in pf:
        return "420"

    profile = (video_stream.get("profile") or "").lower()
    if "4:4:4" in profile:
        return "444"
    if "4:2:2" in profile:
        return "422"
    return "420"  # safe default


def _detect_bit_depth(video_stream: dict[str, Any], pix_fmt: str) -> int:
    """Detect video bit depth from stream info."""
    # Check bits_per_raw_sample
    bits = video_stream.get('bits_per_raw_sample')
    if bits:
        try:
            return int(bits)
        except ValueError:
            pass

    # Check pixel format
    pix_fmt_lower = pix_fmt.lower()
    if '10' in pix_fmt_lower or '10le' in pix_fmt_lower or '10be' in pix_fmt_lower:
        return 10
    elif '12' in pix_fmt_lower:
        return 12

    # Default to 8-bit
    return 8


# How far the output's duration may drift from the source's. A plain 1% was
# wrong at both ends: a 1.5s clip failed for being ONE frame short (31 healthy
# clips marked corrupt on HEAVY7), while a 2h recording passed with 72s missing.
DURATION_TOLERANCE = 0.01
DURATION_DRIFT_FLOOR_SEC = 0.25
DURATION_DRIFT_CEILING_SEC = 2.0


def max_duration_drift(
    expected_sec: float, tolerance: float = DURATION_TOLERANCE,
) -> float:
    """Largest acceptable |output - source| duration difference, in seconds.

    1% of the duration, but at least 0.25s (never more than half of a tiny
    clip) and at most 2s however long the recording is.
    """
    floor = min(DURATION_DRIFT_FLOOR_SEC, expected_sec / 2)
    return min(max(expected_sec * tolerance, floor), DURATION_DRIFT_CEILING_SEC)


_MISMATCH_RE = re.compile(r"Duration mismatch: expected ([\d.]+)s, got [\d.]+s \(diff ([\d.]+)s")


def was_short_clip_false_positive(error_message: str | None) -> bool:
    """True when an old "Duration mismatch" verdict would pass today.

    The message holds values rounded to 0.1s, so the rounding error is counted
    against the clip: whatever is accepted here really is within tolerance and
    can't be marked corrupt again for the same reason.
    """
    m = _MISMATCH_RE.search(error_message or "")
    if not m:
        return False
    expected, diff = float(m.group(1)), float(m.group(2))
    return diff + 0.05 <= max_duration_drift(max(0.0, expected - 0.05))


def was_never_really_corrupt(error_message: str | None) -> bool:
    """Old SKIPPED_CORRUPT verdicts that said nothing about the file: a frame
    short on a tiny clip, or ffprobe timing out on a busy machine."""
    return (was_short_clip_false_positive(error_message)
            or (error_message or "").startswith("Probe failed: ffprobe timeout"))


def frame_count(probe: ProbeResult) -> int | None:
    """Frames in the first video stream, when the container records it."""
    for stream in probe.raw_data.get("streams", []):
        if stream.get("codec_type") == "video":
            try:
                n = int(stream.get("nb_frames") or 0)
            except (ValueError, TypeError):
                n = 0
            return n or None
    return None


def validate_output(
    output_path: Path,
    expected_duration_sec: float,
    ffprobe_path: str = "ffprobe",
    duration_tolerance: float = DURATION_TOLERANCE,
    timeout: int = 60,
    expected_frames: int | None = None,
) -> tuple[bool, str | None]:
    """
    Validate transcoded output file.

    Checks:
    - File exists and has size > 0
    - Can be probed successfully
    - Duration matches expected within tolerance
    - Has video stream

    Args:
        output_path: Path to output file.
        expected_duration_sec: Expected duration from input.
        ffprobe_path: Path to ffprobe binary.
        duration_tolerance: Allowed duration difference ratio (clamped, see
            max_duration_drift).
        timeout: Probe timeout.
        expected_frames: Source frame count, when known. An output holding
            every source frame is complete whatever the two containers say
            about duration (sources whose header duration covers a longer
            audio track, for instance).

    Returns:
        Tuple of (is_valid, error_message).
    """
    if not output_path.exists():
        return (False, "Output file does not exist")

    if output_path.stat().st_size == 0:
        return (False, "Output file is empty")

    try:
        result = probe_video(output_path, ffprobe_path, timeout)
    except ProbeError as e:
        return (False, f"Failed to probe output: {e}")

    # Check duration
    if expected_duration_sec > 0:
        duration_diff = abs(result.video_info.duration_sec - expected_duration_sec)
        max_diff = max_duration_drift(expected_duration_sec, duration_tolerance)
        out_frames = frame_count(result) if expected_frames else None
        all_frames_there = bool(out_frames and out_frames >= expected_frames)

        if duration_diff > max_diff and not all_frames_there:
            return (
                False,
                f"Duration mismatch: expected {expected_duration_sec:.1f}s, "
                f"got {result.video_info.duration_sec:.1f}s "
                f"(diff {duration_diff:.1f}s > {max_diff:.1f}s)"
            )

    # Verify it's HEVC
    if not result.is_hevc:
        return (
            False,
            f"Output is not HEVC: codec is {result.video_info.codec_name}"
        )

    return (True, None)


def probe_codec_from_file(
    input_path: Path,
    ffprobe_path: str = "ffprobe",
    timeout: int = 30,
) -> str | None:
    """
    Lightweight codec probe for possibly-partial files. Returns the lowercase
    codec_name of the first video stream, or None when ffprobe can't read
    enough of the file to decide. Never raises — callers fall back to a full
    download when this returns None.
    """
    if not input_path.exists() or input_path.stat().st_size == 0:
        return None

    cmd = [
        ffprobe_path,
        "-v", "quiet",
        "-print_format", "json",
        "-select_streams", "v:0",
        "-show_streams",
        str(input_path),
    ]
    try:
        result = subprocess.run(
            cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout,
            **SUBPROCESS_FLAGS,
        )
        if result.returncode != 0 or not result.stdout.strip():
            return None
        data = json.loads(result.stdout)
    except (subprocess.TimeoutExpired, json.JSONDecodeError, FileNotFoundError, OSError):
        return None

    for stream in data.get('streams', []):
        if stream.get('codec_type') == 'video':
            codec = stream.get('codec_name')
            if codec:
                return codec.lower()
    return None


HEVC_CODEC_NAMES = frozenset({'hevc', 'h265', 'hev1', 'hvc1'})


def is_hevc_codec(codec_name: str | None) -> bool:
    """True if the codec name (any case) identifies HEVC/H.265."""
    return bool(codec_name) and codec_name.lower() in HEVC_CODEC_NAMES


def get_video_info_string(video_info: VideoInfo) -> str:
    """Get human-readable video info string."""
    parts = [
        f"Codec: {video_info.codec_name}",
        f"Resolution: {video_info.width}x{video_info.height}",
        f"FPS: {video_info.fps:.2f}",
        f"Duration: {video_info.duration_sec:.1f}s",
        f"Bitrate: {video_info.bitrate_kbps} kbps",
        f"Bit depth: {video_info.bit_depth}-bit",
    ]
    if video_info.has_audio:
        parts.append(f"Audio: {video_info.audio_codec or 'yes'}")
    if video_info.has_subtitles:
        parts.append("Subtitles: yes")

    return " | ".join(parts)
