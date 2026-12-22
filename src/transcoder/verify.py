"""
Last check before an original is deleted.

The reorganize swap moves the H.264 to h264/ and puts the H.265 in its place;
minutes later the h264/ copy is deleted. Until v8.6.0 the only condition for
that delete was "a file with the same name exists in the parent folder". Here
the two files are opened on Dropbox itself (ffprobe over a temporary link reads
only the headers, a few MB) and compared: the successor must be a readable
file, in the expected codec, as long as the original.
"""

from __future__ import annotations

import json
import logging
import subprocess
from typing import TYPE_CHECKING, Callable

from .prober import max_duration_drift
from .utils import SUBPROCESS_FLAGS, path_is_alpha_mov, pix_fmt_has_alpha

if TYPE_CHECKING:
    from .dropbox_client import DropboxClient

logger = logging.getLogger(__name__)

_HEVC = {"hevc", "h265", "hev1", "hvc1"}

# Verdicts of a successor check.
OK = "ok"                      # safe to delete the original
BAD = "bad"                    # the successor is NOT equivalent: keep the original
INCONCLUSIVE = "inconclusive"  # couldn't tell (network, ffprobe): try again later

# (backup_path, successor_path) -> (verdict, reason)
SuccessorCheck = Callable[[str, str], "tuple[str, str]"]


def _probe_remote(dropbox: "DropboxClient", ffprobe_path: str, path: str) -> dict | None:
    """{'video': codec|None, 'audio': codec|None, 'duration': sec} or None."""
    url = dropbox.get_temporary_link(path)
    if not url:
        return None
    cmd = [
        ffprobe_path, "-v", "quiet", "-print_format", "json",
        "-show_streams", "-show_format", "-i", url,
    ]
    try:
        r = subprocess.run(
            cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120, **SUBPROCESS_FLAGS,
        )
        data = json.loads(r.stdout) if r.returncode == 0 and r.stdout.strip() else None
    except (subprocess.TimeoutExpired, OSError, json.JSONDecodeError) as e:
        logger.debug(f"verify: ffprobe failed for {path}: {type(e).__name__}")
        return None
    if not data:
        return None
    out: dict = {"video": None, "audio": None, "duration": 0.0, "pix_fmt": None}
    main_stream = None
    for s in data.get("streams", []):
        kind = s.get("codec_type")
        if kind in ("video", "audio") and out[kind] is None:
            out[kind] = (s.get("codec_name") or "").lower() or None
            if kind == "video":
                out["pix_fmt"] = s.get("pix_fmt")
            if kind == "video" or main_stream is None:
                main_stream = s
    raw = (main_stream or {}).get("duration") or data.get("format", {}).get("duration")
    try:
        out["duration"] = float(raw or 0)
    except (ValueError, TypeError):
        pass
    return out


def remote_has_alpha(dropbox: "DropboxClient", ffprobe_path: str, path: str) -> bool | None:
    """Does this file on Dropbox carry transparency? None = couldn't tell."""
    if path_is_alpha_mov(path):
        return True
    try:
        found = _probe_remote(dropbox, ffprobe_path, path)
    except Exception:
        return None
    if found is None or not found["video"]:
        return None
    return pix_fmt_has_alpha(found["pix_fmt"])


def without_alpha(dropbox: "DropboxClient", ffprobe_path: str, pairs: list) -> list:
    """The pairs that may be swapped. An original with transparency never is:
    the H.265 in its place would not have it. A .mov that can't be checked now
    waits for the next run."""
    keep = []
    for pair in pairs:
        path = pair.parent.rstrip("/") + "/" + pair.name
        if pair.name.lower().endswith(".mov"):
            alpha = remote_has_alpha(dropbox, ffprobe_path, path)
            if alpha is not False:
                logger.info(
                    f"reorganize: leaving {path} alone — "
                    + ("it has transparency" if alpha else "could not check it for transparency")
                )
                continue
        keep.append(pair)
    return keep


def make_successor_check(dropbox: "DropboxClient", ffprobe_path: str) -> SuccessorCheck:
    """Build the check used by reorganize.schedule_h264_delete."""

    def check(backup_path: str, successor_path: str) -> tuple[str, str]:
        try:
            original = _probe_remote(dropbox, ffprobe_path, backup_path)
            successor = _probe_remote(dropbox, ffprobe_path, successor_path)
        except Exception as e:
            return INCONCLUSIVE, f"could not open the files on Dropbox: {e}"
        if original is None or successor is None:
            which = "original" if original is None else "successor"
            return INCONCLUSIVE, f"ffprobe could not read the {which}"
        if original["video"]:
            if pix_fmt_has_alpha(original["pix_fmt"]):
                return BAD, "original has transparency, the successor can't"
            if successor["video"] not in _HEVC:
                return BAD, f"successor codec is {successor['video']}, not HEVC"
            if original["audio"] and not successor["audio"]:
                return BAD, "successor lost the audio track"
        elif not successor["audio"]:
            return BAD, "successor has no audio stream"
        if original["duration"] <= 0 or successor["duration"] <= 0:
            return INCONCLUSIVE, "duration unknown"
        diff = original["duration"] - successor["duration"]
        if diff > max_duration_drift(original["duration"]):
            return BAD, (
                f"successor is {diff:.1f}s shorter "
                f"({successor['duration']:.1f}s vs {original['duration']:.1f}s)"
            )
        return OK, ""

    return check
