"""
Post-upload Dropbox reorganization helpers.

Replicates the legacy GUI's "swap H.265 into the original's spot, back the
H.264 up under h264/, journal it in h265 feito.txt" workflow. Used both by
the live UploadWorker and by the `hd reorganize-existing` retroactive sweep.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Iterable

from .dropbox_client import DropboxClient, DropboxFileInfo, DropboxNotFoundError

if TYPE_CHECKING:
    from .database import Database
    from .verify import SuccessorCheck

logger = logging.getLogger(__name__)


@dataclass
class FolderActivity:
    """Result of an is_folder_settled check."""
    settled: bool
    newest_modified: datetime | None
    days_since_newest: float | None
    threshold_days: int
    # Which signal decided this: "prproj" (an Adobe Premiere project drove it),
    # "media" (no project found — fell back to the footage's real date),
    # "empty" (nothing to protect), or "disabled" (min_age_days <= 0).
    source: str = "media"


# Extensions whose mtime means "an edit is in progress here". A Premiere
# project's last-save time is the truth about whether a folder of footage is
# still being worked on — far better than "was any file in the folder touched",
# which a bulk re-upload of finished, years-old footage trips falsely.
_EDIT_PROJECT_EXTS = (".prproj",)

# Daemon-written files that are never "user activity".
_NON_ACTIVITY_NAMES = {"h265 feito.txt", "mp3 feito.txt"}

# How many ancestor levels to walk up looking for the nearest .prproj before
# giving up and using the media-date fallback. Bounds Dropbox calls on a
# pathological tree; real edit folders sit a few levels above the media.
_PROJECT_SEARCH_MAX_DEPTH = 10


def _to_naive_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _is_project_file(name: str) -> bool:
    low = name.lower()
    return any(low.endswith(ext) for ext in _EDIT_PROJECT_EXTS)


def _real_modified(entry: DropboxFileInfo) -> datetime | None:
    """The file's real on-disk date (client_modified), falling back to the
    Dropbox upload time only if the client date is missing."""
    return _to_naive_utc(entry.client_modified or entry.server_modified)


# The house layout keeps each recording's Premiere project in a sibling
# subfolder next to the media folders: <recording>/projeto/edit.prproj beside
# <recording>/video/... Dropbox paths are case-insensitive, so listing
# "<folder>/projeto" also finds "Projeto"/"PROJETO". Only files DIRECTLY in it
# count — the non-recursive listing never descends into
# "projeto/Adobe Premiere Pro Auto-Save/", whose backups aren't real saves.
_PROJECT_SUBFOLDER = "projeto"


def _newest_of(a: datetime | None, b: datetime | None) -> datetime | None:
    if a is None:
        return b
    if b is None:
        return a
    return max(a, b)


def _newest_prproj_in_listing(dropbox: DropboxClient, folder: str) -> datetime | None:
    """Newest .prproj directly in `folder`; None when absent or no project.

    Only a missing folder is swallowed. Any other failure propagates — a
    project we couldn't read must never make an active edit look settled.
    """
    newest: datetime | None = None
    try:
        for entry in dropbox.list_folder(folder, recursive=False):
            if not _is_project_file(entry.name):
                continue
            newest = _newest_of(newest, _real_modified(entry))
    except DropboxNotFoundError:
        return None
    return newest


def _projeto_subfolder(folder: str) -> str:
    return folder.rstrip("/") + "/" + _PROJECT_SUBFOLDER


def _newest_prproj_modified(
    dropbox: DropboxClient,
    folder: str,
    cache: dict | None = None,
) -> datetime | None:
    """Newest .prproj real save-time for `folder`, or None if none.

    Looks directly in `folder` AND directly in its `projeto/` subfolder; the
    newest of the two wins. Cached per folder for the caller's pass.
    """
    if cache is not None and folder in cache:
        return cache[folder]
    newest = _newest_of(
        _newest_prproj_in_listing(dropbox, folder),
        _newest_prproj_in_listing(dropbox, _projeto_subfolder(folder)),
    )
    if cache is not None:
        cache[folder] = newest
    return newest


def _ancestor_chain(start: str, dropbox_root: str | None, max_depth: int) -> list[str]:
    """`start` then each parent, up to and including dropbox_root (or '/'),
    never above it, capped at max_depth."""
    ceiling = PurePosixPath("/" + dropbox_root.strip("/")) if dropbox_root else PurePosixPath("/")

    def under(x: PurePosixPath) -> bool:
        return x == ceiling or ceiling in x.parents

    chain: list[str] = []
    p = PurePosixPath(start)
    for anc in [p, *p.parents]:
        if not under(anc):
            break
        chain.append(str(anc))
        if anc == ceiling or len(chain) >= max_depth:
            break
    return chain


def is_folder_settled(
    dropbox: DropboxClient,
    parent: str,
    min_age_days: int,
    *,
    dropbox_root: str | None = None,
    cache: dict | None = None,
) -> FolderActivity:
    """
    Decide whether `parent` belongs to an edit that is DONE — so its H.265
    outputs may be swapped in and the H.264 backups deleted.

    The signal is the Adobe Premiere project (.prproj), NOT "was any file in
    the folder touched recently":

      1. Walk up from `parent` to the nearest ancestor holding a .prproj and
         use that project's real last-save time (client_modified). A project
         saved within `min_age_days` is still being edited -> NOT settled.
         At every level both the folder itself and its `projeto/` subfolder
         count (house layout: <recording>/projeto/ beside <recording>/video/),
         newest wins; Auto-Save backups inside projeto/ never count.
      2. If no .prproj exists anywhere up to `dropbox_root`, fall back to the
         real capture date (client_modified) of the media directly in `parent`.

    Crucially this uses client_modified (the real on-disk date), never
    server_modified (the Dropbox upload time): a folder of years-old footage
    that was merely re-synced to Dropbox last week must still read as settled,
    and re-syncing must never reset the clock and freeze reorganization.

    `cache` (caller-owned, scoped to a single pass) memoises per-folder .prproj
    lookups so sibling media folders sharing an ancestor don't re-list it.

    A min_age_days of 0 short-circuits to settled=True.
    """
    if min_age_days <= 0:
        return FolderActivity(True, None, None, min_age_days, source="disabled")

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    threshold = now - timedelta(days=min_age_days)

    # One pass over `parent`: capture both its own .prproj (if any) and the
    # newest real media date, so the no-project path never lists it twice.
    parent_prproj: datetime | None = None
    media_newest: datetime | None = None
    for entry in dropbox.list_folder(parent, recursive=False):
        modified = _real_modified(entry)
        if modified is None:
            continue
        if _is_project_file(entry.name):
            if parent_prproj is None or modified > parent_prproj:
                parent_prproj = modified
            continue
        if entry.name.lower() in _NON_ACTIVITY_NAMES:
            continue
        if media_newest is None or modified > media_newest:
            media_newest = modified
    # The project may also live in <parent>/projeto/ (house layout).
    if cache is not None and parent in cache:
        parent_prproj = _newest_of(parent_prproj, cache[parent])
    else:
        parent_prproj = _newest_of(
            parent_prproj,
            _newest_prproj_in_listing(dropbox, _projeto_subfolder(parent)),
        )
    if cache is not None:
        cache[parent] = parent_prproj

    prproj = parent_prproj
    if prproj is None:
        # Nearest .prproj strictly above `parent`, up to dropbox_root.
        ancestors = _ancestor_chain(
            str(PurePosixPath(parent).parent), dropbox_root, _PROJECT_SEARCH_MAX_DEPTH,
        )
        for folder in ancestors:
            found = _newest_prproj_modified(dropbox, folder, cache)
            if found is not None:
                prproj = found
                break

    if prproj is not None:
        days = (now - prproj).total_seconds() / 86400.0
        return FolderActivity(prproj < threshold, prproj, days, min_age_days, source="prproj")

    # No project anywhere — fall back to the footage's real date.
    if media_newest is None:
        return FolderActivity(True, None, None, min_age_days, source="empty")
    days_since = (now - media_newest).total_seconds() / 86400.0
    return FolderActivity(media_newest < threshold, media_newest, days_since, min_age_days, source="media")


@dataclass
class ReorganizeLayout:
    """Defines the directory + extension scheme for one reorganize batch.

    The video pipeline backs <name>.mp4 up to h264/<name>.mp4 and lifts
    h265/<name>.mp4 into the original's spot. The audio pipeline does the
    same dance with wav/ and mp3/ — but the output extension differs from
    the input, so output_ext is what the swapped file ends up named with
    (instead of preserving the original ext).
    """
    backup_subdir: str       # 'h264' or 'wav'
    output_subdir: str       # 'h265' or 'mp3'
    output_ext: str | None   # None = keep original extension; else '.mp3' etc.
    feito_filename: str      # journal file written inside <parent>/<output_subdir>/

    def output_name(self, original_name: str) -> str:
        """The filename the swapped file should have under <parent>/."""
        if self.output_ext is None:
            return original_name
        return PurePosixPath(original_name).stem + self.output_ext


VIDEO_LAYOUT = ReorganizeLayout(
    backup_subdir="h264",
    output_subdir="h265",
    output_ext=None,                  # H.265 keeps the .mp4 extension
    feito_filename="h265 feito.txt",
)

AUDIO_LAYOUT = ReorganizeLayout(
    backup_subdir="wav",
    output_subdir="mp3",
    output_ext=".mp3",
    feito_filename="mp3 feito.txt",
)


def reorganize_pair(
    dropbox: DropboxClient,
    parent: str,
    name: str,
    original_size: int,
    output_size: int,
    layout: ReorganizeLayout = VIDEO_LAYOUT,
) -> str:
    """
    Atomically swap the transcoded output into the original's spot.

    Steps (illustrated for the video layout — audio is identical with
    h264→wav, h265→mp3, and an extension change):
      1. Ensure /<parent>/h264/ exists.
      2. Move /<parent>/<name> (the H.264 original) to /<parent>/h264/<name>.
      3. Move /<parent>/h265/<name> (the H.265) to /<parent>/<name>.
         On failure, rolls step 2 back so the original stays at its
         canonical path.
      4. Append a line to /<parent>/h265/h265 feito.txt in the legacy
         GUI's format.

    Returns the final Dropbox path of the swapped file. Raises on
    unrecoverable failure.
    """
    parent = parent.rstrip('/') if parent != '/' else ''
    backup_dir = parent + '/' + layout.backup_subdir
    backup_path = backup_dir + '/' + name
    output_name = layout.output_name(name)
    output_temp = parent + '/' + layout.output_subdir + '/' + output_name
    final_path = parent + '/' + output_name
    feito_path = parent + '/' + layout.output_subdir + '/' + layout.feito_filename
    original_path = parent + '/' + name

    from .utils import path_is_alpha_mov
    if path_is_alpha_mov(original_path):
        raise ValueError("original has transparency (alpha); never replaced")

    logger.info(f"reorganize: backing original up to {backup_path}")
    dropbox.create_folder(backup_dir)
    dropbox.move_file(original_path, backup_path, allow_overwrite=True)

    try:
        logger.info(f"reorganize: swapping output into {final_path}")
        dropbox.move_file(output_temp, final_path, allow_overwrite=False)
    except Exception:
        logger.warning(
            f"reorganize: swap failed; rolling back backup "
            f"from {backup_path} to {original_path}"
        )
        try:
            dropbox.move_file(backup_path, original_path, allow_overwrite=False)
        except Exception as rollback_err:
            logger.error(
                f"reorganize: rollback also failed: {rollback_err}. "
                f"Original is at {backup_path}; output at {output_temp}."
            )
        raise

    try:
        _append_feito_log(dropbox, feito_path, name, original_size, output_size)
    except Exception as log_err:
        logger.warning(f"reorganize: feito.txt append failed: {log_err}")

    logger.info(
        f"reorganize complete: original at {backup_path}, output at {final_path}"
    )
    return final_path


def _append_feito_log(
    dropbox: DropboxClient,
    feito_path: str,
    name: str,
    input_size: int,
    output_size: int,
) -> None:
    input_mb = input_size / (1024 ** 2)
    output_mb = output_size / (1024 ** 2)
    reduction = (1 - output_size / input_size) * 100 if input_size > 0 else 0.0
    line = (
        f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | "
        f"{name} | "
        f"{input_mb:.1f}MB -> {output_mb:.1f}MB ({reduction:.1f}% menor)\n"
    )
    existing = dropbox.read_text_file(feito_path) or ""
    if existing and not existing.endswith("\n"):
        existing += "\n"
    dropbox.write_text_file(feito_path, existing + line)


# --------------------------------------------------------------------------
# Retroactive sweep: find pairs (original at /<parent>/<name>, H.265 at
# /<parent>/h265/<name>, no /<parent>/h264/<name> yet) and reorganize them.
# --------------------------------------------------------------------------


@dataclass
class PairCandidate:
    parent: str
    name: str
    original: DropboxFileInfo
    h265: DropboxFileInfo


@dataclass
class FolderCandidate:
    parent: str
    pairs: list[PairCandidate]
    activity: FolderActivity | None = None
    skip_reason: str | None = None


def find_unreorganized_pairs(
    dropbox: DropboxClient,
    dropbox_root: str,
    layout: ReorganizeLayout = VIDEO_LAYOUT,
) -> list[FolderCandidate]:
    """
    Walk `dropbox_root` recursively and find folders with outputs of the
    given layout that haven't been reorganized into the legacy spot yet.

    For VIDEO_LAYOUT a folder is a candidate when it contains BOTH:
      - /<parent>/<name>           (original, presumed H.264)
      - /<parent>/h265/<name>      (H.265 output)
    AND does NOT already contain:
      - /<parent>/h264/<name>      (would mean already reorganized)

    For AUDIO_LAYOUT the same idea applies with wav/mp3 subfolder names
    AND the output extension differs (.wav -> .mp3); we look up the
    expected output filename via layout.output_name().

    The case of the subfolder names is normalized when matching, but the
    actual move uses the path Dropbox returned.
    """
    entries = list(dropbox.list_folder(dropbox_root, recursive=True))
    return find_unreorganized_pairs_in_entries(entries, layout)


# A folder move can restamp files a little apart from each other.
_OUTDATED_MARGIN = timedelta(minutes=10)


def output_is_outdated(original, output) -> bool:
    """True when the original was replaced after its H.265/MP3 was uploaded.

    Editors re-export under the same name all the time. Pairing by name alone,
    the swap would put the old version in the new one's place and then delete
    the new one.
    """
    a = getattr(original, "server_modified", None)
    b = getattr(output, "server_modified", None)
    if not isinstance(a, datetime) or not isinstance(b, datetime):
        return False
    return _to_naive_utc(a) - _to_naive_utc(b) > _OUTDATED_MARGIN


def index_entries_by_parent(
    entries: Iterable[DropboxFileInfo],
) -> dict[str, dict[str, DropboxFileInfo]]:
    """{parent_path: {filename: entry}} for one recursive listing."""
    by_parent: dict[str, dict[str, DropboxFileInfo]] = {}
    for entry in entries:
        parent_path = str(PurePosixPath(entry.path).parent)
        by_parent.setdefault(parent_path, {})[entry.name] = entry
    return by_parent


def find_unreorganized_pairs_in_entries(
    entries: Iterable[DropboxFileInfo] | dict[str, dict[str, DropboxFileInfo]],
    layout: ReorganizeLayout = VIDEO_LAYOUT,
    outdated: list[PairCandidate] | None = None,
) -> list[FolderCandidate]:
    """find_unreorganized_pairs over an already-fetched recursive listing
    (or its index_entries_by_parent), so one tree walk can serve several
    passes (both layouts, the throwaway sweep, the ._ sweep).

    Pairs whose output is older than the original are left out, and appended
    to `outdated` when given."""
    by_parent = entries if isinstance(entries, dict) else index_entries_by_parent(entries)
    # Case-insensitive parent lookup, built once: O(1) per subfolder probe
    # instead of scanning every folder (quadratic on a ~1M-entry tree).
    by_parent_lower = {p.lower(): files for p, files in by_parent.items()}

    def find_subfolder_files(parent: str, sub: str) -> dict[str, DropboxFileInfo]:
        return by_parent_lower.get((parent.rstrip('/') + '/' + sub).lower(), {})

    candidates: list[FolderCandidate] = []
    skip_dirs_lower = {layout.backup_subdir.lower(), layout.output_subdir.lower()}

    for parent, files in by_parent.items():
        # Skip the layout's own subfolder names — they're not target parents.
        last = PurePosixPath(parent).name.lower()
        if last in skip_dirs_lower:
            continue

        out_files = find_subfolder_files(parent, layout.output_subdir)
        if not out_files:
            continue
        out_by_lower = {n.lower(): info for n, info in out_files.items()}
        backup_lower = {
            n.lower() for n in find_subfolder_files(parent, layout.backup_subdir)
        }

        pairs: list[PairCandidate] = []
        for name, original in files.items():
            if name.lower() == layout.feito_filename.lower():
                continue
            # The output file may have a different extension (audio: .wav -> .mp3).
            out_match = out_by_lower.get(layout.output_name(name).lower())
            if out_match is None:
                continue
            # Already-reorganized check: if a file with the same ORIGINAL name
            # exists under the backup subfolder, the swap was already done.
            if name.lower() in backup_lower:
                continue
            pair = PairCandidate(
                parent=parent,
                name=name,
                original=original,
                h265=out_match,
            )
            if output_is_outdated(original, out_match):
                if outdated is not None:
                    outdated.append(pair)
                continue
            pairs.append(pair)

        if pairs:
            candidates.append(FolderCandidate(parent=parent, pairs=pairs))

    return candidates


# --------------------------------------------------------------------------
# Per-folder gating: only reorganize when every job in a folder is finished.
# Used by the live UploadWorker so the swap happens once per folder instead
# of once per file.
# --------------------------------------------------------------------------


@dataclass
class FolderCompletion:
    """Result of an is_folder_complete check."""
    complete: bool
    total_jobs: int
    pending_states: dict[str, int]  # state name -> count of jobs blocking us
    reason: str


def is_folder_complete(db: "Database", parent: str) -> FolderCompletion:
    """
    Check whether every job whose dropbox_path lives directly in `parent` has
    reached a terminal state (DONE or any SKIPPED_*). FAILED and RETRY_WAIT
    block — the user opted into "all-or-nothing": one bad job freezes the
    folder until they intervene. In-progress states (DOWNLOADING etc.) also
    block.

    Returns FolderCompletion(False, ...) when there are no jobs at all — a
    folder we've never seen isn't a folder we should reorganize.
    """
    from .database import TERMINAL_STATES
    jobs = db.get_jobs_in_folder(parent)
    if not jobs:
        return FolderCompletion(False, 0, {}, "no jobs tracked in this folder")
    pending: dict[str, int] = {}
    for j in jobs:
        if j.state not in TERMINAL_STATES:
            pending[j.state.value] = pending.get(j.state.value, 0) + 1
    if pending:
        summary = ", ".join(f"{n}×{s}" for s, n in sorted(pending.items()))
        return FolderCompletion(False, len(jobs), pending, summary)
    return FolderCompletion(True, len(jobs), {}, "")


def find_unreorganized_pairs_in_folder(
    dropbox: DropboxClient,
    parent: str,
    layout: ReorganizeLayout = VIDEO_LAYOUT,
) -> list[PairCandidate]:
    """
    Single-folder version of find_unreorganized_pairs.

    Lists `<parent>/`, `<parent>/<output_subdir>/` and
    `<parent>/<backup_subdir>/` (each non-recursive) and returns the pairs
    where:
      - `<parent>/<name>`                       (original) still exists
      - `<parent>/<output_subdir>/<output>`    (transcode output) exists
      - `<parent>/<backup_subdir>/<name>`       (already-reorganized backup)
                                                 does NOT exist

    For audio the output filename has a different extension than the
    original (.wav → .mp3); we look it up via layout.output_name().

    Survives missing subfolders by treating them as empty.
    """
    parent = parent.rstrip('/') if parent != '/' else ''

    def _safe_list(path: str) -> list[DropboxFileInfo]:
        try:
            return list(dropbox.list_folder(path or '/', recursive=False))
        except Exception:
            return []

    parent_entries = _safe_list(parent)
    out_entries = _safe_list(parent + '/' + layout.output_subdir)
    if not out_entries:
        return []
    backup_entries = _safe_list(parent + '/' + layout.backup_subdir)

    out_by_lower = {e.name.lower(): e for e in out_entries}
    backup_lower = {e.name.lower() for e in backup_entries}

    pairs: list[PairCandidate] = []
    for entry in parent_entries:
        if entry.name.lower() == layout.feito_filename.lower():
            continue
        # Map the original name to its expected output name (extension may
        # differ for audio). Match in the output subfolder.
        expected_output = layout.output_name(entry.name)
        out_match = out_by_lower.get(expected_output.lower())
        if out_match is None:
            continue
        if entry.name.lower() in backup_lower:
            # Already reorganized in a previous run.
            continue
        if output_is_outdated(entry, out_match):
            logger.warning(
                f"reorganize: NOT swapping {parent}/{entry.name} — the original "
                f"was replaced after this {layout.output_subdir}/ copy was made"
            )
            continue
        pairs.append(PairCandidate(
            parent=parent,
            name=entry.name,
            original=entry,
            h265=out_match,
        ))
    return pairs


# Originals the last check refused to delete since this process started
# ((path, reason), newest last). Self-health reports the count.
KEPT_ORIGINALS: "deque[tuple[str, str]]" = deque(maxlen=200)

# An inconclusive check (network, Dropbox hiccup) is repeated this many times,
# this far apart, before the original is left alone.
_CHECK_ATTEMPTS = 3
_CHECK_RETRY_SEC = 600


def _check_successors(
    entries: list,
    dir_path: str,
    parent_path: str,
    successor_resolver: "Callable[[str], str]",
    successor_check: "SuccessorCheck",
) -> list:
    """Entries whose successor was opened and found equivalent."""
    approved = []
    todo = list(entries)
    for attempt in range(1, _CHECK_ATTEMPTS + 1):
        unsure = []
        for entry in todo:
            backup = dir_path.rstrip('/') + '/' + entry.name
            successor = parent_path.rstrip('/') + '/' + successor_resolver(entry.name)
            verdict, why = successor_check(backup, successor)
            if verdict == "ok":
                approved.append(entry)
            elif verdict == "bad":
                KEPT_ORIGINALS.append((backup, why))
                logger.error(
                    f"reorganize: KEEPING original {backup} — its replacement "
                    f"failed the final check: {why}"
                )
            else:
                unsure.append((entry, why))
        if not unsure:
            break
        if attempt < _CHECK_ATTEMPTS:
            time.sleep(_CHECK_RETRY_SEC)
            todo = [e for e, _ in unsure]
            continue
        for entry, why in unsure:
            backup = dir_path.rstrip('/') + '/' + entry.name
            KEPT_ORIGINALS.append((backup, why))
            logger.warning(
                f"reorganize: keeping original {backup} — could not check its "
                f"replacement after {_CHECK_ATTEMPTS} attempts: {why}"
            )
    return approved


def schedule_h264_delete(
    dropbox: DropboxClient,
    dir_path: str,
    delay_seconds: int,
    successor_resolver: "Callable[[str], str] | None" = None,
    successor_check: "SuccessorCheck | None" = None,
) -> None:
    """
    Spawn a background daemon thread that sleeps `delay_seconds` and then
    deletes every file inside `dir_path` while keeping the folder itself.
    Works for any backup/quarantine subfolder — h264/, wav/, ponto tracinho/.

    A `<basename> deletado.txt` audit log is written INSIDE the same folder
    (so the parent stays clean) listing every file that was removed plus the
    deletion timestamp. Subsequent batches append a new section to the same
    file. Originals are recoverable via Dropbox version history.

    SAFETY (when `successor_resolver` is provided): for each file in
    `dir_path`, look up `successor_resolver(filename)` in the parent folder
    BEFORE deleting. If the expected successor isn't there, skip just that
    file (logged) — we never delete a backup whose original was supposed
    to take its place but didn't. This guards against:
      - A reorganize batch that succeeded for some pairs but failed for
        others (the successful ones get cleaned, failed backups stay).
      - Manual intervention between schedule + execution that removed
        the swapped file from the parent.
      - Stale schedule lingering after a folder was already cleaned up.
    Pass `None` (default) to disable the check — used for ponto tracinho
    where the items being deleted have no successor by design.

    `successor_check` (v8.6.0, see verify.make_successor_check) goes further
    than the name: it opens both files on Dropbox and refuses the delete when
    the successor is unreadable, in the wrong codec or shorter than the
    original.

    Errors are logged, never raised.
    """
    if delay_seconds <= 0:
        return

    folder_basename = PurePosixPath(dir_path).name
    audit_log_filename = f"{folder_basename} deletado.txt"
    audit_log_path = dir_path.rstrip('/') + '/' + audit_log_filename

    def _worker() -> None:
        time.sleep(delay_seconds)

        try:
            entries = list(dropbox.list_folder(dir_path, recursive=False))
        except Exception as e:
            logger.warning(f"reorganize: list {dir_path} for cleanup failed: {e}")
            return

        # Skip the audit log itself so we never delete our own paper trail.
        files_to_delete = [
            e for e in entries
            if e.name.lower() != audit_log_filename.lower()
        ]
        if not files_to_delete:
            logger.info(
                f"reorganize: {dir_path} already empty (or only audit log), "
                f"nothing to delete"
            )
            return

        # SAFETY: drop any file whose expected successor is missing from
        # the parent folder. Best to bail conservatively here than risk
        # deleting an unrecoverable original (Dropbox history is a
        # backstop, not a license to be reckless).
        skipped_no_successor: list[str] = []
        if successor_resolver is not None:
            parent_path = str(PurePosixPath(dir_path).parent)
            try:
                parent_entries = list(
                    dropbox.list_folder(parent_path, recursive=False)
                )
                parent_lower = {e.name.lower() for e in parent_entries}
            except Exception as e:
                logger.warning(
                    f"reorganize: couldn't list parent {parent_path} for "
                    f"successor check ({e}); ABORTING cleanup of {dir_path} "
                    f"to avoid risk of orphan deletion. Will retry next batch."
                )
                return

            safe = []
            for entry in files_to_delete:
                expected = successor_resolver(entry.name)
                if expected.lower() in parent_lower:
                    safe.append(entry)
                else:
                    skipped_no_successor.append(entry.name)
            files_to_delete = safe

            if skipped_no_successor:
                logger.warning(
                    f"reorganize: skipped {len(skipped_no_successor)} file(s) "
                    f"in {dir_path} — no matching successor in {parent_path}: "
                    f"{skipped_no_successor[:5]}"
                    + (f" (+{len(skipped_no_successor)-5} more)"
                       if len(skipped_no_successor) > 5 else "")
                )

            if successor_check is not None and files_to_delete:
                files_to_delete = _check_successors(
                    files_to_delete, dir_path, parent_path,
                    successor_resolver, successor_check,
                )

        if not files_to_delete:
            logger.info(
                f"reorganize: nothing safe to delete in {dir_path} "
                f"({len(skipped_no_successor)} without a successor; the rest, "
                f"if any, failed the final check)"
            )
            return

        # Write the log BEFORE deletion so the file list is captured even if
        # the per-file deletes fail halfway.
        try:
            _write_h264_deletion_log(
                dropbox, dir_path, audit_log_path,
                files_to_delete, delay_seconds, folder_basename,
            )
        except Exception as log_err:
            logger.warning(
                f"reorganize: failed to write deletion log {audit_log_path}: {log_err}"
            )

        deleted = 0
        for entry in files_to_delete:
            file_path = dir_path.rstrip('/') + '/' + entry.name
            try:
                dropbox.delete_file(file_path)
                deleted += 1
            except Exception as e:
                logger.warning(f"reorganize: delete {file_path} failed: {e}")

        logger.info(
            f"reorganize: cleaned {deleted}/{len(files_to_delete)} file(s) "
            f"inside {dir_path} after {delay_seconds}s "
            f"(folder kept; audit log at {audit_log_path}; "
            f"recoverable via Dropbox history)"
        )

    t = threading.Thread(
        target=_worker,
        name=f"backup-cleanup-{dir_path}",
        daemon=True,
    )
    t.start()


def _video_successor_name(backup_name: str) -> str:
    """For h264/<name>, expect <name> in the parent (same name)."""
    return backup_name


def _audio_successor_name(backup_name: str) -> str:
    """For wav/<stem>.wav, expect <stem>.mp3 in the parent."""
    return PurePosixPath(backup_name).stem + ".mp3"


def _write_h264_deletion_log(
    dropbox: DropboxClient,
    dir_path: str,
    audit_log_path: str,
    files: list,
    delay_seconds: int,
    folder_basename: str,
) -> None:
    """Append a deletion record to the audit log inside `dir_path`. Receives
    the pre-computed file list so we don't list twice — the caller already
    excluded the audit log itself from the deletion set."""
    if not files:
        return

    files_sorted = sorted(files, key=lambda e: e.name.lower())
    total_bytes = sum(e.size for e in files_sorted)

    now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    name_width = max((len(e.name) for e in files_sorted), default=4)
    name_width = max(name_width, len("FILENAME"))

    lines = [
        "================================================================",
        f"DELETED AT: {now_str}",
        f"FOLDER:     {dir_path}",
        f"REASON:     scheduled cleanup after {delay_seconds}s",
        f"RECOVERY:   Dropbox version history (Plus 30d / Business 180d)",
        "",
        f"{'FILENAME'.ljust(name_width)}    SIZE",
    ]
    for e in files_sorted:
        lines.append(f"{e.name.ljust(name_width)}    {_format_size(e.size)}")
    lines.append("")
    lines.append(f"Total: {len(files_sorted)} file(s), {_format_size(total_bytes)} freed")
    lines.append("")
    lines.append("")
    new_section = "\n".join(lines)

    existing = dropbox.read_text_file(audit_log_path) or ""
    if not existing:
        # First time — add a header.
        header = (
            f"HeavyDrops Transcoder — {folder_basename}/ cleanup log\n"
            f"{'=' * (40 + len(folder_basename))}\n"
            "\n"
            f"Each section below records one batch cleanup of the {folder_basename}/\n"
            "folder. The folder itself is preserved; only the files inside are\n"
            "removed. Files are recoverable via Dropbox version history for the\n"
            "timeframe shown.\n"
            "\n"
            "\n"
        )
        existing = header
    elif not existing.endswith("\n"):
        existing += "\n"

    dropbox.write_text_file(audit_log_path, existing + new_section)


def _format_size(num_bytes: int) -> str:
    """Human-readable size (binary units)."""
    for unit in ('B', 'KB', 'MB', 'GB', 'TB'):
        if num_bytes < 1024 or unit == 'TB':
            if unit == 'B':
                return f"{num_bytes} {unit}"
            return f"{num_bytes:.2f} {unit}"
        num_bytes /= 1024
    return f"{num_bytes:.2f} PB"


# --------------------------------------------------------------------------
# ATEM cleanup: ._ macOS resource forks (4 KB Finder metadata files) that
# get scattered everywhere when ATEM writes media. We move them into a
# 'ponto tracinho' subfolder, then schedule deletion so Dropbox version
# history still has them in case anyone needs the metadata.
# --------------------------------------------------------------------------


PONTO_TRACINHO_SUBDIR = "ponto tracinho"


def sweep_dot_underscore_under_root(
    dropbox: DropboxClient,
    dropbox_root: str,
    delete_after_seconds: int,
    target_folder_names: list[str],
    max_size_bytes: int = 10240,
) -> dict[str, int]:
    """Walk `dropbox_root` recursively and clean ._ files in every folder
    whose name matches one of `target_folder_names` (case-insensitive).

    Designed to be called on a periodic schedule from the scan loop AND
    on demand from the dashboard ('Sweep now' button). Either way, this
    closes the gap where ._ files arrive AFTER the per-folder reorganize
    batch already ran — those files would otherwise stay orphaned because
    cleanup only fires at batch end.

    Returns {parent_path: count_quarantined} for every folder we touched.
    Empty dict if nothing was found. Errors per-folder are logged but
    don't abort the sweep.
    """
    try:
        # Keep only the ._ files: the full listing is ~1M entries (~800 MB).
        # Collected before cleaning, since cleaning moves files mid-listing.
        entries = [
            e for e in dropbox.list_folder(dropbox_root, recursive=True)
            if e.name.startswith('._')
        ]
    except Exception as e:
        logger.warning(f"sweep_dot_underscore: list root failed: {e}")
        return {}
    return sweep_dot_underscore_in_entries(
        dropbox, entries, delete_after_seconds, target_folder_names,
        max_size_bytes=max_size_bytes,
    )


def sweep_dot_underscore_in_entries(
    dropbox: DropboxClient,
    entries: Iterable[DropboxFileInfo],
    delete_after_seconds: int,
    target_folder_names: list[str],
    max_size_bytes: int = 10240,
) -> dict[str, int]:
    """The ._ sweep over an already-fetched recursive listing."""
    targets_lower = {n.lower() for n in target_folder_names}
    seen_parents: set[str] = set()
    results: dict[str, int] = {}

    # Only folders that actually hold a ._ fork are worth a cleanup call.
    for entry in entries:
        if not entry.name.startswith('._'):
            continue
        parent = str(PurePosixPath(entry.path).parent)
        if parent in seen_parents:
            continue
        if PurePosixPath(parent).name.lower() not in targets_lower:
            continue
        seen_parents.add(parent)
        try:
            moved = cleanup_dot_underscore_files(
                dropbox,
                parent,
                delete_after_seconds,
                target_folder_names=target_folder_names,
                max_size_bytes=max_size_bytes,
            )
            if moved > 0:
                results[parent] = moved
        except Exception as e:
            logger.warning(f"sweep_dot_underscore: {parent} failed: {e}")

    return results


def cleanup_dot_underscore_files(
    dropbox: DropboxClient,
    parent: str,
    delete_after_seconds: int,
    target_folder_names: list[str] | None = None,
    max_size_bytes: int = 10240,
) -> int:
    """Sweep `._*` resource forks out of `parent` (non-recursive).

    Only runs when:
      (a) `parent`'s last segment matches one of `target_folder_names`
          (case-insensitive) — typically the ATEM "Video ISO Files" and
          "Audio Source Files" folders, the only places these resource
          forks belong; and
      (b) the file is smaller than `max_size_bytes` — real macOS
          resource forks are ~4 KB, the limit catches anomalies.

    Files matching both criteria are moved into
    `<parent>/ponto tracinho/<name>` and the subfolder is queued for
    cleanup via schedule_h264_delete (folder kept, files deleted, audit
    log left inside).

    Returns the number of files actually moved.
    """
    parent = parent.rstrip('/') if parent != '/' else ''

    if target_folder_names is None:
        target_folder_names = ["Video ISO Files", "Audio Source Files"]
    targets_lower = {name.lower() for name in target_folder_names}

    # Gate (a): must be one of the configured ATEM folders. Anything else
    # we leave alone, even if it has tiny ._ files in it.
    if PurePosixPath(parent).name.lower() not in targets_lower:
        return 0

    try:
        entries = list(dropbox.list_folder(parent or '/', recursive=False))
    except Exception as e:
        logger.warning(f"cleanup_dot_underscore: list {parent} failed: {e}")
        return 0

    targets = [
        e for e in entries
        if e.name.startswith('._') and e.size < max_size_bytes
    ]
    if not targets:
        return 0

    quarantine_dir = parent + '/' + PONTO_TRACINHO_SUBDIR
    try:
        dropbox.create_folder(quarantine_dir)
    except Exception as e:
        logger.warning(
            f"cleanup_dot_underscore: create {quarantine_dir} failed: {e}; "
            f"skipping cleanup for this folder"
        )
        return 0

    moved = 0
    already_gone = 0
    for entry in targets:
        src = parent + '/' + entry.name
        dst = quarantine_dir + '/' + entry.name
        try:
            dropbox.move_file(src, dst, allow_overwrite=True)
            moved += 1
        except DropboxNotFoundError:
            # Source ._ fork already vanished (a concurrent reorganize swept
            # it, or Dropbox removed it between our listing and the move).
            # The fork is gone, which is exactly the goal — idempotent, not an
            # error. Skip silently instead of burning the full retry backoff.
            already_gone += 1
        except Exception as e:
            logger.warning(f"cleanup_dot_underscore: move {src} -> {dst} failed: {e}")

    if already_gone:
        logger.debug(
            f"cleanup_dot_underscore: {already_gone} ._ file(s) in {parent} "
            f"were already relocated/removed; skipped"
        )

    if moved == 0:
        return 0

    logger.info(
        f"cleanup_dot_underscore: quarantined {moved} ._ file(s) "
        f"into {quarantine_dir}"
    )
    if delete_after_seconds > 0:
        schedule_h264_delete(dropbox, quarantine_dir, delete_after_seconds)

    return moved
