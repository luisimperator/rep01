"""
Utility functions for the Dropbox Video Transcoder.

Path handling, formatting, and common operations.
"""

from __future__ import annotations

import fnmatch
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath


# On Windows, subprocess.Popen/run for console programs (ffmpeg, ffprobe,
# etc.) flashes a black cmd window per invocation, which is jarring when
# the daemon runs as a foreground Scheduled Task. CREATE_NO_WINDOW
# suppresses the console allocation entirely. No-op on POSIX.
if sys.platform == "win32":
    SUBPROCESS_FLAGS: dict = {"creationflags": subprocess.CREATE_NO_WINDOW}
else:
    SUBPROCESS_FLAGS: dict = {}


def normalize_dropbox_path(path: str) -> str:
    """
    Normalize a Dropbox path.

    - Ensures leading slash
    - Removes trailing slash
    - Normalizes separators
    """
    path = path.strip()
    path = path.replace('\\', '/')

    # Remove duplicate slashes
    while '//' in path:
        path = path.replace('//', '/')

    # Ensure leading slash
    if not path.startswith('/'):
        path = '/' + path

    # Remove trailing slash (unless root)
    if path != '/' and path.endswith('/'):
        path = path.rstrip('/')

    return path


def get_output_path(
    input_path: str,
    layout: str = "sibling",
    dropbox_root: str | None = None,
    mirror_root: str = "_h265_output",
) -> str:
    """
    Calculate output path for a given input path (R3).

    Layouts:
    - sibling (legacy): /A/B/clip001.MP4 -> /A/B/h265/clip001.MP4.
      Collides when sibling folders contain files with the same name.
    - mirror: /A/B/clip001.MP4 with dropbox_root=/ -> /_h265_output/A/B/clip001.MP4.
      Preserves the source folder hierarchy under a single output root.

    Preserves exact filename and extension.
    """
    input_path = normalize_dropbox_path(input_path)
    p = PurePosixPath(input_path)

    if layout == "mirror":
        root = normalize_dropbox_path(dropbox_root or "/")
        root_p = PurePosixPath(root)
        try:
            rel = p.relative_to(root_p)
        except ValueError:
            # input is not under dropbox_root; fall back to sibling layout
            output_dir = p.parent / "h265"
            return str(output_dir / p.name)
        # Strip the filename: rel.parent is the relative folder hierarchy
        output_dir = root_p / mirror_root / rel.parent
        output_path = output_dir / p.name
        return str(output_path)

    # sibling (default / legacy)
    output_dir = p.parent / "h265"
    output_path = output_dir / p.name
    return str(output_path)


def get_h265_log_path(
    input_path: str,
    layout: str = "sibling",
    dropbox_root: str | None = None,
    mirror_root: str = "_h265_output",
) -> str:
    """
    Get path to h265 feito.txt log file for a given input path.

    Tracks the same layout convention as get_output_path so the log lives
    next to the output it describes.
    """
    output_path = get_output_path(input_path, layout, dropbox_root, mirror_root)
    p = PurePosixPath(output_path)
    return str(p.parent / "h265 feito.txt")


def is_in_h265_folder(path: str, mirror_root: str = "_h265_output") -> bool:
    """
    Check if path is inside an h265 output folder (R4).

    Case-insensitive check for "/h265/" or the configured mirror_root anywhere
    in the path.
    """
    path_lower = path.lower()
    if '/h265/' in path_lower or path_lower.endswith('/h265'):
        return True
    mr = mirror_root.lower().strip('/')
    if mr and (f'/{mr}/' in path_lower or path_lower.endswith(f'/{mr}')):
        return True
    return False


def matches_exclude_pattern(path: str, patterns: list[str]) -> bool:
    """
    Check if path matches any exclude pattern.

    Uses glob-style matching.
    """
    for pattern in patterns:
        if fnmatch.fnmatch(path.lower(), pattern.lower()):
            return True
    return False


_ASSETS_SEGMENT_NAMES = {"assets", "Assets", "ASSETS"}


def path_has_assets_segment(path: str) -> bool:
    """True when any path segment matches an 'assets' folder name.

    Independent of config.exclude_patterns so a user override on that
    list can never accidentally re-enable scanning of project resource
    folders. Walks all segments so deeply-nested files like
    `/foo/assets/sub/sub/file.mp4` are caught.
    """
    if not path:
        return False
    from pathlib import PurePosixPath
    for seg in PurePosixPath(path).parts:
        if seg in _ASSETS_SEGMENT_NAMES:
            return True
    return False


# Adobe Premiere Pro writes timeline render previews into a folder named
# "Adobe Premiere Pro Video Previews" alongside the .prproj. Inside it,
# every render produces a UUID-named .mov in a `<sequence>.PRV/` subdir.
# These are EPHEMERAL — Premiere regenerates them whenever the timeline
# changes — so transcoding them is pure waste of bandwidth and CPU.
_PREMIERE_PREVIEW_FOLDER = "Adobe Premiere Pro Video Previews"
# Render caches Premiere regenerates on demand — throwaway once the edit is
# cold. "Adobe Premiere Pro Auto-Save" is deliberately NOT here: those are
# the project's backups and are never deleted.
_PREMIERE_PREVIEW_FOLDERS = frozenset(
    name.lower() for name in (
        _PREMIERE_PREVIEW_FOLDER,
        "Adobe Premiere Pro Audio Previews",
    )
)


def path_is_premiere_preview(path: str) -> bool:
    """True when the path lives under an Adobe Premiere Pro preview cache
    (video or audio previews).

    Matches the literal folder names Premiere uses; case-insensitive. Walks
    all path segments so deep nesting (`*.PRV/Rendered - <uuid>.mov`) is
    still caught.
    """
    return premiere_preview_root(path) is not None


def premiere_preview_root(path: str) -> str | None:
    """Outermost Premiere preview-cache folder containing `path`, or None.

    `/a/Adobe Premiere Pro Video Previews/x.PRV/r.mov` →
    `/a/Adobe Premiere Pro Video Previews`. Lets the daily sweep delete the
    whole cache in one call.
    """
    if not path:
        return None
    from pathlib import PurePosixPath
    parts = PurePosixPath(path).parts
    for i, seg in enumerate(parts):
        if seg.lower() in _PREMIERE_PREVIEW_FOLDERS:
            return str(PurePosixPath(*parts[: i + 1]))
    return None


# Cameras (Sony FX3/A7S III: `<original>_Proxy.<ext>`) and NLEs (Premiere
# "Create proxies", DaVinci) write low-bitrate proxy copies of every clip
# into a `Proxies/` subfolder. They're only useful for offline edit on
# slower machines — if the user has the originals (we already scan those),
# downloading/transcoding the proxies is pure waste. Until v7.7.x only
# Sony-named `*_Proxy.*` files were matched; the operator confirmed every
# `Proxies/` folder in this pipeline is regenerable, so the whole folder
# is now treated as throwaway regardless of the file naming inside.
# Folder names cameras/NLEs use for the proxy tree. Sony/Premiere/DaVinci
# write `Proxies/`; some camera dumps use a singular `proxy/` next to the
# originals (e.g. `cam 03/proxy/C0462_Proxy.mov`). Both are throwaway.
_PROXIES_SEGMENT_NAMES = {"proxies", "proxy"}


def path_is_in_proxies_folder(path: str) -> bool:
    """True when the path lives anywhere under a proxy folder (`Proxies/` or
    `proxy/`).

    Case-insensitive segment match, any depth — Premiere proxy trees nest as
    `Proxies/<resolution>/clip.mov`, Sony as `Proxies/clip_Proxy.mp4`, and some
    camera setups use a singular `proxy/` beside the originals.
    """
    if not path:
        return False
    from pathlib import PurePosixPath
    return any(
        seg.lower() in _PROXIES_SEGMENT_NAMES
        for seg in PurePosixPath(path).parts
    )


def proxies_folder_root(path: str) -> str | None:
    """Return the path of the outermost proxy-folder ancestor of `path`.

    `/a/b/Proxies/sub/clip.mov` → `/a/b/Proxies`; `/a/cam 03/proxy/x.mov` →
    `/a/cam 03/proxy`. None when the path has no proxy segment. Used to delete
    the whole proxy tree in one files_delete_v2 call instead of file-by-file.
    """
    if not path:
        return None
    from pathlib import PurePosixPath
    parts = PurePosixPath(path).parts
    for i, seg in enumerate(parts):
        if seg.lower() in _PROXIES_SEGMENT_NAMES:
            return str(PurePosixPath(*parts[: i + 1]))
    return None


def path_is_proxy_filename(path: str) -> bool:
    """True when the filename is a Sony-style proxy: stem ends with `_proxy`
    (case-insensitive), e.g. `C0462_Proxy.mov`.

    Catches proxies dropped NEXT to the originals rather than inside a proxy
    folder. These are skipped file-by-file (there's no proxy folder to delete
    wholesale). `approxy.mov` is NOT matched (needs the `_` separator).
    """
    if not path:
        return False
    from pathlib import PurePosixPath
    return PurePosixPath(path).stem.lower().endswith("_proxy")


_ALPHA_WORD = re.compile(r"(?:^|[^a-z])alpha(?:[^a-z]|$)")
_ALPHA_PIX_FMTS = ("yuva", "rgba", "bgra", "argb", "abgr", "gbrap", "ya8", "ya16", "ayuv", "vuya")


def path_is_alpha_mov(path: str) -> bool:
    """True for a .mov named, or kept in a folder named, "alpha": keyed cameras
    the editors export with a transparent background ("Cam alpha/cam 3.mov").

    Our H.265 has no transparency, so converting one makes a useless file and
    swapping it in would destroy the original. Only the file's own folder
    counts: a client called Alpha still gets its footage converted.
    """
    p = PurePosixPath((path or "").lower())
    return p.suffix == ".mov" and bool(
        _ALPHA_WORD.search(p.stem) or _ALPHA_WORD.search(p.parent.name)
    )


def pix_fmt_has_alpha(pix_fmt: str | None) -> bool:
    """True when ffprobe's pix_fmt carries a transparency channel."""
    return (pix_fmt or "").lower().startswith(_ALPHA_PIX_FMTS)


# Codecs that ffprobe reports for files that are technically images
# wrapped in a movie container (After Effects exports, motion graphics
# templates, etc). They're not real video and trying to transcode them
# usually fails (PNG with rgb24/gbr colorspace is the canonical case).
IMAGE_CODECS = frozenset({
    "png", "mjpeg", "mjpegb", "jpeg2000", "jpegls",
    "gif", "bmp", "tiff", "webp", "ppm", "pgm", "pgmyuv",
    "targa", "exr", "dpx", "psd", "qoi", "smc",
})


def is_image_codec(codec_name: str | None) -> bool:
    """True when the codec is an image format wrapped in a video container.
    These shouldn't be transcoded as video — they're typically After Effects
    exports of logos / overlays / lower thirds."""
    return bool(codec_name) and codec_name.lower() in IMAGE_CODECS


def is_video_file(path: str, extensions: list[str]) -> bool:
    """Check if path has a video file extension."""
    ext = Path(path).suffix.lower()
    return ext.lower() in [e.lower() for e in extensions]


def is_partial_file(path: str) -> bool:
    """Check if file is a partial/temp download."""
    name = Path(path).name.lower()
    return (
        name.endswith('.partial') or
        name.endswith('.tmp') or
        name.endswith('.part') or
        name.startswith('.') or
        name.startswith('~')
    )


def is_youtube_download(path: str) -> bool:
    """
    Check if file appears to be downloaded from YouTube.

    YouTube downloads (e.g., from yt-dlp) already have good compression
    and should not be transcoded again. Detects patterns like:
    - (2160p_24fps_AV1-128kbit_AAC)
    - (1080p_30fps_H264-128kbit_AAC)
    - (720p_60fps_VP9-256kbit_OPUS)
    """
    name = Path(path).name
    # Pattern: (RESp_FPSfps_CODEC-BITRATEkbit_AUDIO)
    # Matches common YouTube download naming from yt-dlp and similar tools
    youtube_pattern = re.compile(
        r'\(\d+p_\d+fps_[A-Za-z0-9]+-\d+kbit_[A-Za-z0-9]+\)'
    )
    return bool(youtube_pattern.search(name))


def format_bytes(size: int) -> str:
    """Format bytes to human readable string."""
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if abs(size) < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} PB"


def format_duration(seconds: float) -> str:
    """Format duration in seconds to human readable string."""
    if seconds < 60:
        return f"{seconds:.1f}s"
    elif seconds < 3600:
        mins = int(seconds // 60)
        secs = int(seconds % 60)
        return f"{mins}m {secs}s"
    else:
        hours = int(seconds // 3600)
        mins = int((seconds % 3600) // 60)
        return f"{hours}h {mins}m"


def format_bitrate(kbps: int) -> str:
    """Format bitrate in kbps to human readable string."""
    if kbps < 1000:
        return f"{kbps} kbps"
    else:
        return f"{kbps / 1000:.1f} Mbps"


def parse_ffmpeg_progress(line: str) -> dict[str, any] | None:
    """
    Parse FFmpeg progress output line.

    Returns dict with parsed values or None if not a progress line.
    """
    progress = {}

    # Match time=HH:MM:SS.MS
    time_match = re.search(r'time=(\d{2}):(\d{2}):(\d{2})\.(\d{2})', line)
    if time_match:
        hours, mins, secs, ms = map(int, time_match.groups())
        progress['time_sec'] = hours * 3600 + mins * 60 + secs + ms / 100

    # Match speed=X.XXx
    speed_match = re.search(r'speed=\s*([\d.]+)x', line)
    if speed_match:
        progress['speed'] = float(speed_match.group(1))

    # Match frame=NNNN
    frame_match = re.search(r'frame=\s*(\d+)', line)
    if frame_match:
        progress['frame'] = int(frame_match.group(1))

    # Match fps=NN.N
    fps_match = re.search(r'fps=\s*([\d.]+)', line)
    if fps_match:
        progress['fps'] = float(fps_match.group(1))

    # Match bitrate=NNNNkbits/s
    bitrate_match = re.search(r'bitrate=\s*([\d.]+)kbits/s', line)
    if bitrate_match:
        progress['bitrate_kbps'] = float(bitrate_match.group(1))

    # Match size=NNNNN
    size_match = re.search(r'size=\s*(\d+)', line)
    if size_match:
        progress['size'] = int(size_match.group(1))

    return progress if progress else None


def safe_filename(name: str) -> str:
    """Make a filename safe for local filesystem."""
    # Remove/replace problematic characters
    name = re.sub(r'[<>:"/\\|?*]', '_', name)
    # Limit length
    if len(name) > 200:
        ext = Path(name).suffix
        name = name[:200 - len(ext)] + ext
    return name


def get_staging_paths(
    staging_dir: Path,
    job_id: int,
    original_name: str,
) -> tuple[Path, Path, Path]:
    """
    Get staging paths for a job.

    Returns:
        Tuple of (job_dir, input_path, output_path)
    """
    ext = Path(original_name).suffix
    safe_name = safe_filename(Path(original_name).stem)

    job_dir = staging_dir / f"job_{job_id}"
    input_path = job_dir / f"input{ext}"
    output_path = job_dir / f"output{ext}"

    return job_dir, input_path, output_path


def network_link_mbps() -> int | None:
    """Speed the fastest connected network card negotiated, in Mbps (Windows).

    A gigabit card behind a bad cable or port silently falls back to 100 Mbps:
    downloads on HEAVY7 sat at exactly 11 MB/s for days and went to 70 after a
    reboot.
    """
    if sys.platform != "win32":
        return None
    script = ("(Get-NetAdapter -Physical | Where-Object Status -eq 'Up' | "
              "Measure-Object -Property Speed -Maximum).Maximum")
    try:
        r = subprocess.run(
            ["powershell", "-NoProfile", "-Command", script],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=30, **SUBPROCESS_FLAGS,
        )
        return int(float((r.stdout or "").strip().replace(",", "."))) // 1_000_000 or None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None
