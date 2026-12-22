"""
Dropbox folder scanner with file stability detection.

Phases:
- BULK: first pass over a brand-new archive. Enumerates the full tree via
  list_folder(root, recursive=True), checkpoints the cursor after every N
  entries so restarts resume. Uses the aggressive stability profile because
  the archive is effectively frozen.
- DELTA: once the bulk pass has completed, subsequent scans call
  list_folder_continue(cursor) and only see added/modified/deleted entries.
  Uses the conservative stability profile.

Implements R2 (stability), R4 (h265 exclusion), R5 (min size).
"""

from __future__ import annotations

import logging
import shutil
import threading
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from .database import Database, JobState
from .dropbox_client import DropboxClient, DropboxFileInfo
from .utils import (
    get_h265_log_path,
    get_output_path,
    is_in_h265_folder,
    is_partial_file,
    is_video_file,
    is_youtube_download,
    matches_exclude_pattern,
    path_is_alpha_mov,
)

if TYPE_CHECKING:
    from .config import Config, StabilitySettings

logger = logging.getLogger(__name__)


class StabilityResult:
    """Result of stability check."""
    STABLE = "stable"
    WAITING = "waiting"
    CHANGED = "changed"


class Scanner:
    """
    Scans Dropbox folder for eligible video files in two modes (BULK, DELTA).

    Implements:
    - R2: File stability detection (two profiles: bulk aggressive / steady)
    - R4: Exclude h265 output folders
    - R5: Minimum file size filter
    """

    def __init__(
        self,
        config: Config,
        db: Database,
        dropbox_client: DropboxClient,
        stop_event: threading.Event | None = None,
    ):
        self.config = config
        self.db = db
        self.dropbox = dropbox_client
        # stop_event lets a long-running bulk pass bail cleanly on shutdown.
        self.stop_event = stop_event or threading.Event()
        # In-process memoisation of feito.txt reads within a single scan call,
        # backed by a persistent DB cache across scans.
        self._feito_memo: dict[str, set[str]] = {}
        # Proxies/ folders already deleted (or confirmed gone) — every file
        # inside a deleted folder still shows up as its own scan entry, so
        # without this memo each sibling would re-issue the settled check +
        # delete call against a folder that no longer exists.
        self._deleted_proxy_dirs: set[str] = set()
        # Per-scan memo of .prproj lookups (folder -> newest project mtime or
        # None) so sibling media folders sharing an edit ancestor don't each
        # re-list the whole chain during the settled check.
        self._settled_prproj_cache: dict = {}

    # ------------------------------------------------------------------ public

    def scan(self, dry_run: bool = False) -> dict[str, int]:
        """
        Run one scan pass. In bulk mode this may walk the whole tree (with
        resumable cursor checkpoints); in delta mode it processes only changed
        entries.
        """
        stats = self._empty_stats()
        self._feito_memo.clear()
        # Per-scan memo: a Proxies/ folder recreated by a new edit session
        # must be re-evaluated on later scans once it ages past the gate.
        self._deleted_proxy_dirs.clear()
        self._settled_prproj_cache.clear()

        state = self.db.get_scan_state(self.config.dropbox_root)
        logger.info(
            "scan: root=%s bulk_pass_complete=%s cursor=%s entries_seen=%d",
            state.dropbox_root,
            state.bulk_pass_complete,
            _cursor_preview(state.cursor),
            state.entries_seen,
        )

        from .progress import REGISTRY as _REGISTRY
        mode_label = "bulk" if not state.bulk_pass_complete else "delta"
        _REGISTRY.scan_begin(mode_label)
        try:
            if not state.bulk_pass_complete:
                stats['mode'] = 1  # 1 = bulk, 0 = delta (kept as int for table printing)
                self._run_bulk(state, stats, dry_run)
            else:
                stats['mode'] = 0
                self._run_delta(state, stats, dry_run)
        except _StopScan:
            logger.info("scan: stop_event signalled, exiting early")
        finally:
            _REGISTRY.scan_end()

        logger.info(
            "scan complete: scanned=%d new=%d new_audio=%d waiting=%d rechecked=%d skipped_h265_log=%d youtube=%d",
            stats['scanned'],
            stats['new'],
            stats['new_audio'],
            stats['waiting_stable'],
            stats['rechecked'],
            stats['skipped_h265_log'],
            stats['skipped_youtube'],
        )
        return stats

    def check_file_stability(
        self,
        dropbox_path: str,
    ) -> tuple[str, DropboxFileInfo | None]:
        """Check stability of a specific file (used by watchdog/doctor)."""
        file_info = self.dropbox.get_metadata(dropbox_path)
        if not file_info:
            return (StabilityResult.CHANGED, None)
        stability = self._check_stability(file_info, self._stability_settings())
        return (stability, file_info)

    def verify_job_rev(self, job_id: int, dropbox_path: str, expected_rev: str) -> bool:
        """Verify that file revision hasn't changed during a download."""
        file_info = self.dropbox.get_metadata(dropbox_path)
        if not file_info:
            logger.warning(f"File not found during rev check: {dropbox_path}")
            return False

        if file_info.rev != expected_rev:
            logger.warning(
                f"Rev changed during job {job_id}: {expected_rev} -> {file_info.rev}"
            )
            self.db.update_job_state(
                job_id,
                JobState.STABLE_WAIT,
                error_message="File revision changed during processing",
                dropbox_rev=file_info.rev,
            )
            self.db.clear_stability_checks(dropbox_path)
            return False

        return True

    # ---------------------------------------------------------------- BULK mode

    def _run_bulk(
        self,
        state,  # ScanState; avoid circular imports
        stats: dict[str, int],
        dry_run: bool,
    ) -> None:
        """First-pass enumeration of the configured Dropbox root."""
        self.db.mark_bulk_started()

        checkpoint_every = self.config.scanner.cursor_checkpoint_entries
        entries_seen = state.entries_seen
        entries_since_checkpoint = 0
        stability_cfg = self.config.stability_profiles.bulk

        if state.cursor:
            logger.info("bulk: resuming from saved cursor at %d entries", entries_seen)
            iterator = self.dropbox.list_folder_delta(state.cursor)
        else:
            iterator = self.dropbox.list_folder_entries(
                self.config.dropbox_root, recursive=True
            )

        for item in iterator:
            self._raise_if_stopped()

            if isinstance(item, str):
                # Page boundary: persist cursor so we can resume after crashes.
                cursor = item
                entries_since_checkpoint = 0
                self.db.save_scan_cursor(cursor, entries_seen)
                continue

            # Could be DropboxFileInfo (from list_folder_entries)
            # or ("file"|"deleted", payload) (from list_folder_delta when resuming).
            file_info = self._coerce_entry(item, stats)
            if file_info is None:
                continue

            entries_seen += 1
            entries_since_checkpoint += 1
            self._handle_file(file_info, stats, dry_run, stability_cfg)

            from .progress import REGISTRY as _REGISTRY
            _REGISTRY.scan_update(
                current_path=file_info.path,
                entries_seen=entries_seen,
            )

            if entries_since_checkpoint >= checkpoint_every:
                # Cursor hasn't updated yet in mid-page iteration, but we bump
                # entries_seen so a crash+restart preserves progress visibility.
                self.db.save_scan_cursor(state.cursor or "", entries_seen)
                entries_since_checkpoint = 0

        # Finished the whole tree: flip the flag and persist.
        self.db.mark_bulk_complete()
        logger.info("bulk pass complete: entries_seen=%d", entries_seen)

    # --------------------------------------------------------------- DELTA mode

    def _run_delta(
        self,
        state,
        stats: dict[str, int],
        dry_run: bool,
    ) -> None:
        """Incremental scan: consume only changes since the saved cursor."""
        if not state.cursor:
            # Shouldn't happen (bulk_pass_complete without a cursor), but guard:
            logger.warning("delta: no cursor saved; falling back to bulk")
            self._run_bulk(state, stats, dry_run)
            return

        stability_cfg = self.config.stability_profiles.steady
        entries_seen = state.entries_seen
        # Paths already stability-checked in this pass, so the WAITING
        # recheck below never records two checks for one file in one scan.
        seen: set[str] = set()

        for item in self.dropbox.list_folder_delta(state.cursor):
            self._raise_if_stopped()

            if isinstance(item, str):
                # Cursor persists after each delta page so we never re-deliver.
                self.db.save_scan_cursor(item, entries_seen)
                continue

            kind, payload = item
            if kind == "deleted":
                folder = str(PurePosixPath(payload).parent)
                self.db.invalidate_feito_cache(folder)
                continue

            file_info = payload  # type: ignore[assignment]
            if not isinstance(file_info, DropboxFileInfo):
                continue

            # A new/updated feito.txt invalidates the parent folder's cache
            if PurePosixPath(file_info.path).name.lower() == "h265 feito.txt":
                self.db.invalidate_feito_cache(str(PurePosixPath(file_info.path).parent))

            entries_seen += 1
            seen.add(file_info.path)
            self._handle_file(file_info, stats, dry_run, stability_cfg)

            from .progress import REGISTRY as _REGISTRY
            _REGISTRY.scan_update(
                current_path=file_info.path,
                entries_seen=entries_seen,
            )

        self._recheck_waiting(stats, dry_run, stability_cfg, seen)
        if not dry_run:
            self._requeue_parked()
        self.db.mark_delta_pass()

    # Per-scan caps on WAITING rechecks (one get_metadata call each). The
    # fast lane gets its own budget so a big general backlog of waiting
    # files can never starve a Podfactory file of its second check.
    _RECHECK_PRIORITY_LIMIT = 200
    _RECHECK_GENERAL_LIMIT = 300

    def _recheck_waiting(
        self,
        stats: dict[str, int],
        dry_run: bool,
        stability_cfg: "StabilitySettings",
        seen: set[str],
    ) -> None:
        """Give every WAITING file its next stability check.

        Before v8.4.0 a file that arrived in steady (delta) mode got ONE
        stability check — then Dropbox never re-delivered it (the delta only
        carries changes), so with checks_required > 1 it waited forever and
        never became a job. Now each scan re-reads the metadata of files
        still on record as waiting and runs them through the normal path:
        unchanged for long enough → job; changed → the clock restarts;
        gone from Dropbox → forgotten.
        """
        # No age-based purge here on purpose: files stranded WAITING by the
        # pre-8.4.0 bug can be weeks old, and dropping their checks would
        # lose them for good (the delta will never deliver them again). The
        # list drains by itself — every recheck ends in a job, a restart of
        # the clock, or "gone from Dropbox".
        paths: list[str] = []
        globs = list(self.config.priority.paths or [])
        if globs:
            paths.extend(self.db.get_pending_stability_paths(
                self._RECHECK_PRIORITY_LIMIT, path_globs=globs,
            ))
        for p in self.db.get_pending_stability_paths(self._RECHECK_GENERAL_LIMIT):
            if p not in paths:
                paths.append(p)

        consecutive_failures = 0
        for path in paths:
            self._raise_if_stopped()
            if path in seen:
                continue
            try:
                file_info = self.dropbox.get_metadata(path)
            except Exception as e:
                consecutive_failures += 1
                logger.debug(f"recheck: metadata failed for {path}: {e}")
                # Each call already retried with backoff; three in a row
                # means Dropbox/network is down — try again next scan
                # instead of stalling this one for the whole list.
                if consecutive_failures >= 3:
                    logger.warning(
                        "recheck: Dropbox unreachable, deferring the rest of "
                        "the waiting-file recheck to the next scan"
                    )
                    return
                continue
            consecutive_failures = 0
            stats['rechecked'] += 1
            if file_info is None:
                if not dry_run:
                    self.db.clear_stability_checks(path)
                continue
            seen.add(path)
            waiting_before = stats['waiting_stable']
            errors_before = stats['errors']
            self._handle_file(file_info, stats, dry_run, stability_cfg)
            still_waiting = stats['waiting_stable'] > waiting_before
            errored = stats['errors'] > errors_before
            # Anything that is no longer waiting (queued, skipped, excluded,
            # already had a job) must drop off the recheck list, or it would
            # cost one metadata call per scan forever. A transient error keeps
            # its checks so the next scan simply tries again.
            if not still_waiting and not errored and not dry_run:
                self.db.clear_stability_checks(path)

    def _effective_stability(
        self,
        path: str,
        cfg: "StabilitySettings",
    ) -> "StabilitySettings":
        """Fast-lane files use the looser of their profile and the active one."""
        if not self.config.is_priority_path(path):
            return cfg
        fast = self.config.priority.stability
        if (fast.checks_required >= cfg.checks_required
                and fast.min_age_sec >= cfg.min_age_sec):
            return cfg
        return cfg.model_copy(update={
            'checks_required': min(fast.checks_required, cfg.checks_required),
            'min_age_sec': min(fast.min_age_sec, cfg.min_age_sec),
        })

    # ---------------------------------------------------------------- per-file

    def _handle_file(
        self,
        file_info: DropboxFileInfo,
        stats: dict[str, int],
        dry_run: bool,
        stability_cfg: "StabilitySettings",
    ) -> None:
        stats['scanned'] += 1
        try:
            result = self._process_file(file_info, dry_run, stability_cfg)
            if result:
                stats[result] += 1
        except Exception as e:
            logger.error(f"Error processing {file_info.path}: {e}")
            stats['errors'] += 1

    def _process_file(
        self,
        file_info: DropboxFileInfo,
        dry_run: bool,
        stability_cfg: "StabilitySettings",
    ) -> str | None:
        path = file_info.path

        # Hardcoded skip: anything under an /assets/ or /Assets/ folder.
        # These are project resources (LUTs, plates, ProRes 4444 graphics
        # renders, fonts) and must NEVER be touched by the transcoder. We
        # check by path component because the user's exclude_patterns
        # config may have been overridden and lost the default; this gate
        # is independent of that.
        if _path_has_assets_segment(path):
            logger.debug(f"Skipping (under /assets/): {path}")
            return 'skipped_excluded'

        # Throwaway files: Adobe Premiere preview cache and camera/NLE
        # proxies (anything under a `Proxies/` folder). Both are
        # regenerable/redundant — transcoding them wastes bandwidth + CPU.
        # Always skip; optionally delete from Dropbox when
        # scanner.delete_throwaway_files is on (Dropbox version history
        # covers the delete for ~30 days). Proxies are deleted as a WHOLE
        # FOLDER (one files_delete_v2 on the Proxies/ root) — per-file
        # deletes left empty Proxies trees behind and missed files that
        # don't follow the Sony `*_Proxy.*` naming.
        #
        # SAFETY: when deleting, gate behind the same folder-age check
        # that reorganize uses (is_folder_settled / legacy_reorganize_min_age_days).
        # If the editor was active in the folder recently, deleting the
        # Premiere previews would interrupt an in-flight render and force
        # Premiere to regenerate them — disruptive. Same for proxies during
        # an active offline edit ("delete Proxies folders older than X
        # days"). The skip itself is always safe and runs regardless of
        # folder age.
        is_preview = _path_is_premiere_preview(path)
        is_proxy_folder = _path_is_in_proxies_folder(path)
        is_proxy_file = _path_is_proxy_filename(path)
        is_proxy = is_proxy_folder or is_proxy_file
        if is_preview or is_proxy:
            kind = "Premiere preview" if is_preview else "camera/NLE proxy"
            # Whole-folder delete only when inside a proxy folder; a loose
            # _Proxy.* file (or a preview) is handled file-by-file.
            proxy_root = _proxies_folder_root(path) if is_proxy_folder else None
            if proxy_root is not None and proxy_root in self._deleted_proxy_dirs:
                logger.debug(
                    f"Skipping (throwaway {kind}, Proxies folder already "
                    f"deleted this scan): {path}"
                )
                return 'skipped_excluded'
            if (
                getattr(self.config.scanner, "delete_throwaway_files", False)
                and not dry_run
            ):
                # For proxies, both the age check and the delete target the
                # Proxies/ folder itself — its newest entry is exactly "how
                # old the proxies are". Previews stay file-by-file.
                target = proxy_root or path
                age_scope = proxy_root or str(PurePosixPath(path).parent)
                min_age = int(getattr(
                    self.config, "legacy_reorganize_min_age_days", 0
                ) or 0)
                try:
                    settled = _is_folder_settled(
                        self.dropbox, age_scope, min_age,
                        dropbox_root=getattr(self.config, "dropbox_root", None),
                        cache=self._settled_prproj_cache,
                    )
                except Exception as e:
                    logger.warning(
                        f"Skipping (throwaway {kind}, folder-age check failed): "
                        f"{path}: {e}"
                    )
                    return 'skipped_excluded'

                if not settled.settled:
                    days_str = (
                        f"{settled.days_since_newest:.1f}d"
                        if settled.days_since_newest is not None
                        else "?d"
                    )
                    logger.info(
                        f"Skipping (throwaway {kind}, folder still hot — "
                        f"newest activity {days_str} ago, threshold "
                        f"{settled.threshold_days}d): {path} — deferring delete"
                    )
                    return 'skipped_excluded'

                try:
                    deleted = self.dropbox.delete_file(target)
                except Exception as e:
                    logger.warning(
                        f"Skipping (throwaway {kind}, delete failed): {target}: {e}"
                    )
                else:
                    if proxy_root is not None:
                        self._deleted_proxy_dirs.add(proxy_root)
                    if deleted:
                        logger.info(
                            f"Deleted throwaway {kind} from Dropbox: {target} "
                            f"(recoverable via version history for ~30 days)"
                        )
                    else:
                        logger.debug(
                            f"Throwaway {kind} already gone from Dropbox: {target}"
                        )
            else:
                logger.debug(f"Skipping (throwaway {kind}): {path}")
            return 'skipped_excluded'

        # Audio path takes priority: extension matches AND the file lives
        # directly inside a folder whose name matches the configured audio
        # source folder name. WAVs anywhere else are intentionally ignored.
        if self._is_audio_candidate(path):
            return self._process_audio_file(file_info, dry_run, stability_cfg)

        if not is_video_file(path, self.config.video_extensions):
            return None

        if is_in_h265_folder(path, mirror_root=self.config.output_mirror_root):
            logger.debug(f"Skipping (in h265 folder): {path}")
            return 'skipped_excluded'

        if is_partial_file(path):
            logger.debug(f"Skipping (partial file): {path}")
            return 'skipped_excluded'

        if matches_exclude_pattern(path, self.config.exclude_patterns):
            logger.debug(f"Skipping (excluded pattern): {path}")
            return 'skipped_excluded'

        if path_is_alpha_mov(path):
            logger.debug(f"Skipping (transparent .mov): {path}")
            return 'skipped_excluded'

        if is_youtube_download(path):
            logger.debug(f"Skipping (YouTube download): {path}")
            return 'skipped_youtube'

        # Fast-lane folders have no size floor: the auto-edit timeline links
        # h265/<name> for EVERY ISO, a short intro included.
        min_bytes = self.config.min_size_bytes()
        if file_info.size < min_bytes and not self.config.is_priority_path(path):
            if not dry_run:
                self._create_skipped_job(file_info, JobState.SKIPPED_TOO_SMALL)
            return 'skipped_small'

        if self._is_in_h265_feito_log(file_info):
            logger.debug(f"Skipping (in h265 feito.txt): {path}")
            return 'skipped_h265_log'

        output_path = self._output_path(path)
        if self._has_current_output(file_info, output_path):
            if not dry_run:
                self._create_skipped_job(file_info, JobState.SKIPPED_ALREADY_EXISTS)
            return 'skipped_exists'

        existing_job = self.db.get_job_by_path(path)
        if existing_job:
            if existing_job.dropbox_rev == file_info.rev:
                if existing_job.state not in {JobState.FAILED, JobState.RETRY_WAIT}:
                    return 'already_queued'
            else:
                logger.info(f"File modified since last job: {path}")

        stability = self._check_stability(
            file_info, self._effective_stability(path, stability_cfg),
        )
        if stability == StabilityResult.STABLE:
            if not dry_run:
                self._create_new_job(file_info)
            if self.config.is_priority_path(path):
                logger.info(f"New job created (priority fast lane): {path}")
            else:
                logger.info(f"New job created: {path}")
            return 'new'
        return 'waiting_stable'

    # ------------------------------------------------------------- feito cache

    def _is_in_h265_feito_log(self, file_info: DropboxFileInfo) -> bool:
        """
        Return True if the file is already recorded in its folder's
        `h265 feito.txt`. Uses the in-process scan memo, the persistent DB
        cache (TTL-bounded), and falls back to reading from Dropbox.
        """
        log_path = get_h265_log_path(
            file_info.path,
            layout=self.config.output_layout.value,
            dropbox_root=self.config.dropbox_root,
            mirror_root=self.config.output_mirror_root,
        )
        filename = PurePosixPath(file_info.path).name

        # In-scan memo
        filenames = self._feito_memo.get(log_path)
        if filenames is not None:
            return filename in filenames

        # Persistent DB cache
        ttl = self.config.scanner.feito_cache_ttl_sec
        cached = self.db.get_feito_cache(log_path, ttl_sec=ttl)
        if cached is not None:
            self._feito_memo[log_path] = cached
            return filename in cached

        # Cold read from Dropbox
        log_content = self.dropbox.read_text_file(log_path)
        if log_content is None:
            empty: set[str] = set()
            self._feito_memo[log_path] = empty
            self.db.put_feito_cache(log_path, empty)
            return False

        filenames = set()
        for line in log_content.splitlines():
            parts = line.split('|')
            if len(parts) >= 2:
                filenames.add(parts[1].strip())

        self._feito_memo[log_path] = filenames
        self.db.put_feito_cache(log_path, filenames)
        return filename in filenames

    # ---------------------------------------------------------------- stability

    def _stability_settings(self) -> "StabilitySettings":
        """
        Default profile used by ad-hoc helpers (watchdog etc.): picks the
        steady-state profile once bulk is done, bulk otherwise.
        """
        state = self.db.get_scan_state(self.config.dropbox_root)
        if state.bulk_pass_complete:
            return self.config.stability_profiles.steady
        return self.config.stability_profiles.bulk

    def _check_stability(
        self,
        file_info: DropboxFileInfo,
        cfg: "StabilitySettings",
    ) -> str:
        """Stability gate using the supplied profile (bulk or steady)."""
        path = file_info.path
        checks_required = cfg.checks_required
        min_age_sec = cfg.min_age_sec

        # Fast path for bulk: one-check trust, no age requirement.
        if checks_required <= 1 and min_age_sec == 0:
            return StabilityResult.STABLE

        recent_checks = self.db.get_recent_stability_checks(path, limit=checks_required)

        self.db.add_stability_check(
            dropbox_path=path,
            size=file_info.size,
            rev=file_info.rev,
            server_modified=file_info.server_modified.isoformat(),
            content_hash=file_info.content_hash,
        )

        if len(recent_checks) < checks_required - 1:
            return StabilityResult.WAITING

        for check in recent_checks:
            if (check.size != file_info.size or
                check.rev != file_info.rev or
                check.server_modified != file_info.server_modified.isoformat()):
                self.db.clear_stability_checks(path)
                self.db.add_stability_check(
                    dropbox_path=path,
                    size=file_info.size,
                    rev=file_info.rev,
                    server_modified=file_info.server_modified.isoformat(),
                    content_hash=file_info.content_hash,
                )
                return StabilityResult.CHANGED

        oldest_check = recent_checks[-1] if recent_checks else None
        if oldest_check:
            age = (datetime.now(timezone.utc) - oldest_check.check_time).total_seconds()
            if age < min_age_sec:
                return StabilityResult.WAITING

        return StabilityResult.STABLE

    # ----------------------------------------------------------- job creation

    def _output_path(self, dropbox_path: str) -> str:
        return get_output_path(
            dropbox_path,
            layout=self.config.output_layout.value,
            dropbox_root=self.config.dropbox_root,
            mirror_root=self.config.output_mirror_root,
        )

    # ----------------------------------------------------------- audio (WAV→MP3)

    def _is_audio_candidate(self, dropbox_path: str) -> bool:
        """True when this file matches an audio extension AND its parent folder
        is the configured Audio Source Files folder. Both checks are required —
        WAVs scattered around other folders are not converted.
        """
        if not self.config.audio.enabled:
            return False
        p = PurePosixPath(dropbox_path)
        ext = p.suffix.lower()
        if ext not in {e.lower() for e in self.config.audio.extensions}:
            return False
        # Skip macOS resource forks (._<name>) — handled elsewhere if at all.
        if p.name.startswith('._'):
            return False
        if p.parent.name.lower() != self.config.audio.source_folder_name.lower():
            return False
        return True

    def _audio_output_path(self, dropbox_path: str) -> str:
        """Where the MP3 lands before the per-folder reorganize swap."""
        p = PurePosixPath(dropbox_path)
        return str(p.parent / "mp3" / (p.stem + ".mp3"))

    def _process_audio_file(
        self,
        file_info: DropboxFileInfo,
        dry_run: bool,
        stability_cfg: "StabilitySettings",
    ) -> str | None:
        path = file_info.path

        if is_partial_file(path):
            return 'skipped_excluded'
        if matches_exclude_pattern(path, self.config.exclude_patterns):
            return 'skipped_excluded'

        # Tiny .wav files are usually placeholders or online-only stubs; skip.
        if file_info.size < 4096:
            return 'skipped_small'

        output_path = self._audio_output_path(path)
        if self._has_current_output(file_info, output_path):
            if not dry_run:
                self._create_skipped_audio_job(file_info, JobState.SKIPPED_ALREADY_EXISTS)
            return 'skipped_exists'

        # Already-reorganized: the swap moved <name>.wav → wav/<name>.wav and
        # placed <name>.mp3 in its spot. The original WAV path no longer
        # exists, so we'll never reach this branch — but check defensively
        # for the swapped MP3 too.
        mp3_final = str(PurePosixPath(path).parent / (PurePosixPath(path).stem + ".mp3"))
        if self.dropbox.file_exists(mp3_final):
            if not dry_run:
                self._create_skipped_audio_job(file_info, JobState.SKIPPED_ALREADY_EXISTS)
            return 'skipped_exists'

        existing_job = self.db.get_job_by_path(path)
        if existing_job:
            if existing_job.dropbox_rev == file_info.rev:
                if existing_job.state not in {JobState.FAILED, JobState.RETRY_WAIT}:
                    return 'already_queued'

        stability = self._check_stability(
            file_info, self._effective_stability(path, stability_cfg),
        )
        if stability == StabilityResult.STABLE:
            if not dry_run:
                self.db.create_job(
                    dropbox_path=path,
                    dropbox_rev=file_info.rev,
                    dropbox_size=file_info.size,
                    output_path=output_path,
                    state=JobState.NEW,
                    kind="audio",
                    source_modified=_recorded_at(file_info),
                    on_replaced=self._drop_staging,
                )
                self.db.clear_stability_checks(path)
            logger.info(f"New audio job created: {path}")
            return 'new_audio'
        return 'waiting_stable'

    def _create_skipped_audio_job(
        self,
        file_info: DropboxFileInfo,
        state: JobState,
    ) -> None:
        self.db.create_job(
            dropbox_path=file_info.path,
            dropbox_rev=file_info.rev,
            dropbox_size=file_info.size,
            output_path=self._audio_output_path(file_info.path),
            state=state,
            kind="audio",
            source_modified=_recorded_at(file_info),
        )

    def _create_new_job(self, file_info: DropboxFileInfo) -> None:
        self.db.create_job(
            dropbox_path=file_info.path,
            dropbox_rev=file_info.rev,
            dropbox_size=file_info.size,
            output_path=self._output_path(file_info.path),
            state=JobState.NEW,
            source_modified=_recorded_at(file_info),
            on_replaced=self._drop_staging,
        )
        self.db.clear_stability_checks(file_info.path)

    def _has_current_output(self, file_info: DropboxFileInfo, output_path: str) -> bool:
        """True when the converted copy exists and isn't from an older export."""
        if not self.dropbox.file_exists(output_path):
            return False
        from .reorganize import output_is_outdated
        try:
            output = self.dropbox.get_metadata(output_path)
        except Exception:
            return True
        if output_is_outdated(file_info, output):
            logger.info(f"File re-exported after its conversion, converting again: {file_info.path}")
            return False
        return True

    def _drop_staging(self, job_id: int) -> None:
        """Delete what was downloaded for a revision that no longer exists."""
        d = Path(self.config.local_staging_dir) / f"job_{job_id}"
        if d.is_dir():
            shutil.rmtree(d, ignore_errors=True)

    # Parked jobs looked at per scan (one metadata call each).
    _PARKED_LIMIT = 300

    def _requeue_parked(self) -> None:
        """Bring back jobs parked in STABLE_WAIT because the file changed.

        Nothing ever read that state: Dropbox reports a change once, so the
        file was only picked up again if it changed again. 2207 were stuck on
        HEAVY7 by 2026-12-22. A file untouched for the fast lane's minimum age
        goes back in line at its current revision.
        """
        settled = self.config.priority.stability.min_age_sec
        failures = back = 0
        for job in self.db.get_jobs_by_state(JobState.STABLE_WAIT, limit=self._PARKED_LIMIT):
            self._raise_if_stopped()
            try:
                info = self.dropbox.get_metadata(job.dropbox_path)
            except Exception as e:
                logger.debug(f"parked: metadata failed for job {job.id}: {e}")
                failures += 1
                if failures >= 3:
                    break           # Dropbox unreachable; next scan
                continue
            failures = 0
            if info is None:
                self.db.update_job_state(
                    job.id, JobState.SKIPPED_NOT_FOUND,
                    error_message="gone from Dropbox while parked",
                )
                self._drop_staging(job.id)
                continue
            changed_at = info.server_modified
            if changed_at.tzinfo is None:
                changed_at = changed_at.replace(tzinfo=timezone.utc)
            if (datetime.now(timezone.utc) - changed_at).total_seconds() < settled:
                continue
            if info.rev != job.dropbox_rev or info.size != job.dropbox_size:
                self._drop_staging(job.id)
            back += self.db.requeue_revision(
                job.id, info.rev, info.size, _recorded_at(info),
            )
        if back:
            logger.info(f"parked jobs: {back} changed file(s) back in line")

    def _create_skipped_job(
        self,
        file_info: DropboxFileInfo,
        state: JobState,
    ) -> None:
        self.db.create_job(
            dropbox_path=file_info.path,
            dropbox_rev=file_info.rev,
            dropbox_size=file_info.size,
            output_path=self._output_path(file_info.path),
            state=state,
            source_modified=_recorded_at(file_info),
        )

    # -------------------------------------------------------------- internals

    @staticmethod
    def _empty_stats() -> dict[str, int]:
        return {
            'scanned': 0,
            'new': 0,
            'new_audio': 0,
            'skipped_small': 0,
            'skipped_excluded': 0,
            'skipped_exists': 0,
            'skipped_h265_log': 0,
            'skipped_youtube': 0,
            'waiting_stable': 0,
            'rechecked': 0,
            'already_queued': 0,
            'errors': 0,
            'mode': 0,
        }

    @staticmethod
    def _coerce_entry(item, stats: dict[str, int]) -> DropboxFileInfo | None:
        """Unwrap an iterator entry into a DropboxFileInfo, or None to skip."""
        if isinstance(item, DropboxFileInfo):
            return item
        if isinstance(item, tuple) and len(item) == 2:
            kind, payload = item
            if kind == "file" and isinstance(payload, DropboxFileInfo):
                return payload
        return None

    def _raise_if_stopped(self) -> None:
        if self.stop_event.is_set():
            raise _StopScan()


class _StopScan(Exception):
    """Signals the outer scan() to bail cleanly on shutdown."""


def _recorded_at(file_info: DropboxFileInfo):
    """The file's real date: client_modified (camera/recorder time), or the
    Dropbox upload time when the client didn't stamp one."""
    return file_info.client_modified or file_info.server_modified


def _cursor_preview(cursor: str | None) -> str:
    if not cursor:
        return "<none>"
    return cursor[:16] + "..."


# Re-export the canonical helper from utils so existing call sites in
# scanner keep working without churn.
from .utils import path_has_assets_segment as _path_has_assets_segment  # noqa: E402
from .utils import path_is_premiere_preview as _path_is_premiere_preview  # noqa: E402
from .utils import path_is_in_proxies_folder as _path_is_in_proxies_folder  # noqa: E402
from .utils import path_is_proxy_filename as _path_is_proxy_filename  # noqa: E402
from .utils import proxies_folder_root as _proxies_folder_root  # noqa: E402
from .reorganize import is_folder_settled as _is_folder_settled  # noqa: E402
