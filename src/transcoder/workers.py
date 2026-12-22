"""
Worker implementations for the transcoding pipeline.

Provides Downloader, Transcoder, and Uploader workers that process jobs
from the queue and move them through states.
"""

from __future__ import annotations

import logging
import os
import shutil
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from queue import Empty, Queue
from typing import TYPE_CHECKING, Callable

from .database import Database, Job, JobState
from .disk_budget import DiskBudget
from .dispatcher import JobDispatcher
from .dropbox_client import (
    DropboxClient,
    DropboxNotFoundError,
    DropboxRevChangedError,
)
from .encoder_detect import EncoderType, select_best_encoder
from .ffmpeg_builder import FFmpegCommand, FFmpegCommandBuilder
from .prober import ProbeError, ProbeNotRun, ProbeResult, frame_count, probe_video, validate_output
from .scanner import Scanner
from .progress import REGISTRY
from .verify import make_successor_check, remote_has_alpha, without_alpha
from .utils import (
    SUBPROCESS_FLAGS,
    format_bytes,
    format_duration,
    get_staging_paths,
    parse_ffmpeg_progress,
    path_is_alpha_mov,
    pix_fmt_has_alpha,
)

if TYPE_CHECKING:
    from .config import Config
    from .claims import ClaimStore

logger = logging.getLogger(__name__)

# How long worker.queue.get() blocks before re-checking stop_event.
_QUEUE_GET_TIMEOUT_SEC = 5.0

# Error-message marker: the transcode output came up short (duration
# mismatch) even though the input was SOFTWARE-decoded and ffmpeg exited 0.
# Software decode is the most error-tolerant path we have, so a truncation
# there means the source bitstream itself ends/breaks at that timestamp —
# re-running can only re-produce the same bytes. TranscodeWorker
# _handle_failure treats this prefix as terminal (SKIPPED_CORRUPT) instead
# of burning GPU-hours on identical retries (HEAVY7: 4178.7s source died at
# exactly 2157.4s on every attempt, ~35 min of QSV time per lap, forever).
TRUNCATED_DESPITE_SW_DECODE = "Output truncated despite software decode:"


class WorkerStop(Exception):
    """Signal to stop worker."""
    pass


class TranscodePaused(Exception):
    """The transcode was interrupted because the pipeline paused (e.g. night
    mode yielding the GPU). The job should be requeued, NOT retried/failed."""
    pass


class DownloadPaused(Exception):
    """The download was interrupted because the pipeline paused (night mode)
    or because downloads alone were paused. The partial is kept and the job
    requeued, so it resumes from there."""
    pass


class DownloadYielded(DownloadPaused):
    """A backlog download gave its slot to a waiting fast-lane (priority)
    file. Same handling as a pause — partial kept, job requeued — so it
    resumes from where it stopped once a slot frees up."""
    pass


class FFmpegNeverStarted(Exception):
    """The ffmpeg process died before opening the input. An environment
    problem, not a problem with the file: retry later."""
    pass


def _ffmpeg_wrote_anything(log_file: Path) -> bool:
    """False when the per-job log holds nothing but our own command header."""
    try:
        with open(log_file, "r", encoding="utf-8", errors="replace") as f:
            return any(ln.strip() and not ln.startswith("# command:") for ln in f)
    except OSError:
        return True  # can't tell: keep the normal failure path


class BaseWorker(threading.Thread):
    """Base class for pipeline workers."""

    # Subclasses set this to identify which dispatcher queue to consume from.
    stage: str = ""
    # Fast-lane-only worker: pulls nothing but priority jobs from its queue
    # (the dedicated Podfactory transcoder, v8.4.0).
    priority_only: bool = False

    def __init__(
        self,
        name: str,
        config: Config,
        db: Database,
        stop_event: threading.Event,
        dispatcher: JobDispatcher,
    ):
        super().__init__(name=name, daemon=True)
        self.config = config
        self.db = db
        self.stop_event = stop_event
        self.dispatcher = dispatcher
        self.queue: Queue = dispatcher.queue_for_stage(self.stage)
        self._current_job: Job | None = None

    def run(self) -> None:
        """Main worker loop: pull jobs from dispatcher, process, release slot."""
        logger.info(f"Worker {self.name} started (stage={self.stage})")

        while not self.stop_event.is_set():
            try:
                if self.priority_only:
                    job = self.queue.get_priority(timeout=_QUEUE_GET_TIMEOUT_SEC)
                else:
                    job = self.queue.get(timeout=_QUEUE_GET_TIMEOUT_SEC)
            except Empty:
                continue

            job = self._refresh(job)
            if job is None:
                continue
            self._current_job = job
            try:
                self.process_job(job)
            except WorkerStop:
                self.dispatcher.mark_done(job.id)
                break
            except Exception as e:
                logger.exception(f"Worker {self.name} error on job {job.id}: {e}")
                time.sleep(1)
            finally:
                self._current_job = None
                REGISTRY.end(self.name)
                self.dispatcher.mark_done(job.id)

        logger.info(f"Worker {self.name} stopped")

    def _skip_alpha(self, job: Job) -> None:
        logger.info(f"[{self.name}] Skipping (has transparency): {job.dropbox_path}")
        self.db.update_job_state(
            job.id, JobState.SKIPPED_EXCLUDED,
            error_message="has transparency (alpha) — never transcoded",
        )

    def _refresh(self, job: Job) -> Job | None:
        """The job as it is in the database now, or None if this stage has
        nothing left to do on it.

        A job can wait in the in-memory queue for days; meanwhile the scanner
        may have moved it to a newer revision of the file.
        """
        fresh = self.db.get_job(job.id)
        if fresh is None or fresh.state != job.state:
            logger.info(f"[{self.name}] job {job.id} changed while queued; skipping")
            self.dispatcher.mark_done(job.id)
            return None
        return fresh

    def process_job(self, job: Job) -> None:
        """Process a single job. Override in subclasses."""
        raise NotImplementedError

    def should_stop(self) -> bool:
        """Check if worker should stop."""
        return self.stop_event.is_set()

    def abort_job(self, job_id: int, reason: str = "") -> bool:
        """Kill this worker's in-flight process if it is working `job_id`.

        Called by the watchdog (from its own thread) when the job exceeds its
        stage timeout. Killing the process unblocks this worker's thread, so
        its normal failure path runs the cleanup — retry increment, state
        flip, disk-budget release — exactly as if the process had died on its
        own. Returns True only when a kill was actually delivered; False when
        this worker doesn't own the job or has nothing killable (the watchdog
        then handles the job in the DB itself).
        """
        job = self._current_job
        if job is None or job.id != job_id:
            return False
        if not self._abort_current():
            return False
        logger.warning(
            f"[{self.name}] watchdog killed in-flight work for job {job_id}: "
            f"{reason}"
        )
        return True

    def _abort_current(self) -> bool:
        """Subclass hook: kill whatever process/stream the worker is blocked
        on right now. Return True if a kill was delivered."""
        return False


class DownloadWorker(BaseWorker):
    """Worker that downloads files from Dropbox."""

    stage = "download"

    def __init__(
        self,
        worker_id: int,
        config: Config,
        db: Database,
        dropbox: DropboxClient,
        scanner: Scanner,
        stop_event: threading.Event,
        dispatcher: JobDispatcher,
        disk_budget: DiskBudget | None = None,
        claims: "ClaimStore | None" = None,
    ):
        super().__init__(f"downloader-{worker_id}", config, db, stop_event, dispatcher)
        self.dropbox = dropbox
        self.scanner = scanner
        self.disk_budget = disk_budget
        self.claims = claims
        # Set by the watchdog (via abort_job) to break out of an in-flight
        # transfer; checked in the download progress callback. Cleared at the
        # start of every job so one abort never bleeds into the next.
        self._abort_download = threading.Event()
        # (job_id, bytes_downloaded, monotonic_ts) of the last byte progress.
        # The watchdog reads it (download_stall_seconds) to kill only STALLED
        # downloads — total duration is the wrong measure for 40-100 GB files
        # that need many hours but are streaming along fine.
        self._progress_marker: tuple[int, int, float] | None = None

    def _abort_current(self) -> bool:
        self._abort_download.set()
        return True

    def download_stall_seconds(self, job_id: int) -> float | None:
        """Seconds since this worker's download of `job_id` last advanced.

        None when this worker isn't currently downloading that job (the
        watchdog then falls back to its orphan handling). A download that
        never receives its first byte counts as stalled since job start.
        """
        job = self._current_job
        marker = self._progress_marker
        if job is None or job.id != job_id:
            return None
        if marker is None or marker[0] != job_id:
            return None
        return time.monotonic() - marker[2]

    def _on_hold(self) -> bool:
        """True while no download may run: full pause or downloads-only pause."""
        return self.dispatcher.is_paused() or self.dispatcher.is_download_paused()

    def process_job(self, job: Job) -> None:
        """Download the file for the given job."""
        self._abort_download.clear()
        # Arm the stall clock at job start so a download that never gets its
        # first byte still times out on the stall threshold.
        self._progress_marker = (job.id, -1, time.monotonic())
        # Defensive: even though scanner skips /assets/ paths since v6.2.2,
        # jobs created BEFORE that update may still be sitting in the DB
        # in NEW state. Catch them here BEFORE wasting bandwidth on the
        # download — dispatcher feeds whatever's in NEW, regardless of
        # which scanner version queued it.
        from .utils import (
            path_has_assets_segment,
            path_is_in_proxies_folder,
            path_is_proxy_filename,
        )
        if path_has_assets_segment(job.dropbox_path):
            logger.info(
                f"[{self.name}] Skipping (under /assets/): {job.dropbox_path}"
            )
            self.db.update_job_state(
                job.id, JobState.SKIPPED_EXCLUDED,
                error_message="path under /assets/ — project resources never transcoded",
            )
            return

        # Same defensive gate for camera/NLE proxies: jobs queued before the
        # Proxies/ rule (or by an older scanner) must not burn bandwidth on
        # regenerable proxy files. The scanner handles the optional folder
        # delete; here we only refuse to download.
        if path_is_in_proxies_folder(job.dropbox_path) or path_is_proxy_filename(job.dropbox_path):
            logger.info(
                f"[{self.name}] Skipping (camera/NLE proxy): {job.dropbox_path}"
            )
            self.db.update_job_state(
                job.id, JobState.SKIPPED_EXCLUDED,
                error_message="camera/NLE proxy (proxy folder or _Proxy filename) — never transcoded",
            )
            return

        if self.dispatcher.is_download_paused():
            # It was already in the queue when downloads were paused. The job
            # is still NEW in the database, so leaving it there is enough: the
            # dispatcher picks it again after the pause.
            logger.debug(f"[{self.name}] Downloads paused; job {job.id} stays in line")
            return

        # Keyed cameras and graphics with a transparent background. The folder
        # name settles most of them; any other .mov is opened on Dropbox first,
        # which is far cheaper than downloading several GB to find out.
        if job.dropbox_path.lower().endswith(".mov") and remote_has_alpha(
            self.dropbox, self.config.ffprobe_path, job.dropbox_path,
        ):
            self._skip_alpha(job)
            shutil.rmtree(
                Path(self.config.local_staging_dir) / f"job_{job.id}", ignore_errors=True,
            )
            return

        # Cross-machine claim: when several machines share one Dropbox pool,
        # ensure exactly one of them works this file. Losing the claim means
        # another machine already owns it — skip without wasting bandwidth.
        if self.claims is not None and not self.claims.try_claim(job.dropbox_path):
            logger.info(
                f"[{self.name}] Skipping (claimed by another machine): "
                f"{job.dropbox_path}"
            )
            self.db.update_job_state(
                job.id, JobState.SKIPPED_EXCLUDED,
                error_message="claimed by another machine (coordination)",
            )
            return

        logger.info(f"[{self.name}] Downloading: {job.dropbox_path}")
        REGISTRY.begin(
            self.name, "download", job.id, job.dropbox_path,
            bytes_total=int(job.dropbox_size or 0),
        )

        # Fast-path: input.MP4 already on disk with the expected size (e.g.
        # daemon was restarted mid-pipeline and the file survived the crash).
        # Skip BOTH the disk-budget reservation AND the download itself —
        # those bytes are already on disk, asking the budget to reserve fresh
        # space for them would falsely deny admission when the staging dir
        # is recovered post-crash and free disk has dropped below the
        # reservation threshold (the deadlock seen in v6.7.3 and earlier).
        original_name = Path(job.dropbox_path).name
        _job_dir, input_path, _ = get_staging_paths(
            self.config.local_staging_dir, job.id, original_name,
        )
        expected = int(job.dropbox_size or 0)
        if expected and input_path.exists():
            try:
                actual_size = input_path.stat().st_size
            except OSError:
                actual_size = -1
            if actual_size == expected:
                logger.info(
                    f"[{self.name}] Reusing previously downloaded "
                    f"{input_path} ({format_bytes(actual_size)}) — skipping "
                    f"download and disk-budget reservation"
                )
                self.db.update_job_state(
                    job.id, JobState.DOWNLOADED,
                    local_input_path=str(input_path),
                )
                return

        # Block until staging has room. On stop_event, bail cleanly and let the
        # dispatcher re-enqueue the job on next refill (state is still NEW).
        # A resumed download only needs the bytes it is still missing: the
        # partial already sits on disk and is already out of the free space.
        # Reserving the full size double-counted it, so every kept partial
        # made its own job harder to finish (v8.5.3).
        if self.disk_budget is not None and self.disk_budget.enabled:
            partial_path = input_path.with_suffix(input_path.suffix + '.partial')
            try:
                have = partial_path.stat().st_size if partial_path.exists() else 0
            except OSError:
                have = 0
            need = max(0, int(job.dropbox_size or 0) - have)
        else:
            need = None

        try:
            if need is not None:
                priority = self.dispatcher.job_is_priority(job)
                granted = self.disk_budget.wait_for_slot(
                    job.id, need, self.stop_event,
                    interrupt=self._make_slot_interrupt(priority),
                    min_free_scale=(
                        self.config.disk_budget.priority_min_free_fraction
                        if priority else 1.0
                    ),
                )
                if not granted:
                    logger.info(f"[{self.name}] Aborting job {job.id}: shutting down")
                    return
            self._download_job(job)
        except DropboxRevChangedError as e:
            logger.warning(f"[{self.name}] Rev changed during download: {e}")
            self.db.update_job_state(
                job.id,
                JobState.STABLE_WAIT,
                error_message=str(e),
            )
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)
        except DownloadYielded:
            logger.info(
                f"[{self.name}] Yielded slot to a priority file — requeuing "
                f"job {job.id}; resumes from the partial later"
            )
            self.db.update_job_state(job.id, JobState.NEW)
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)
        except DownloadPaused:
            if self.dispatcher.is_download_paused():
                logger.info(
                    f"[{self.name}] Downloads paused — job {job.id} back in "
                    f"line; resumes from the partial"
                )
            else:
                logger.info(
                    f"[{self.name}] Download paused (night mode) — requeuing job "
                    f"{job.id}; resumes from the partial next window"
                )
            self.db.update_job_state(job.id, JobState.NEW)
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)
        except DropboxNotFoundError as e:
            self._handle_not_found(job, e)
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)
        except WorkerStop:
            raise       # shutting down is not a failure of this file
        except Exception as e:
            logger.error(f"[{self.name}] Download failed: {e}")
            self._handle_failure(job, str(e))
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)

    def _make_slot_interrupt(self, priority: bool) -> Callable[[], None]:
        """Check run every second while a job waits for disk space.

        A barred worker used to be deaf: it ignored the pause button, and four
        barred backlog jobs held all four slots while a fast-lane file sat in
        the queue for hours (HEAVY7, 2026-12-07).
        """
        def interrupt() -> None:
            if self._on_hold():
                raise DownloadPaused()
            if not priority and self.dispatcher.priority_download_waiting():
                raise DownloadYielded()
        return interrupt

    def _verify_download(self, job: Job, partial_path: Path) -> None:
        """Compare the downloaded bytes with Dropbox's own content hash.

        Size alone was the only check: a segment damaged on the way (or a
        partial resumed over bad bytes) would be encoded as it was, and the
        good original deleted. Raises on a mismatch, after discarding the file
        so the retry starts clean.
        """
        info = self.dropbox.get_metadata(job.dropbox_path)
        expected = getattr(info, "content_hash", None)
        if not isinstance(expected, str) or not expected:
            return
        if getattr(info, "rev", None) != job.dropbox_rev:
            return  # changed meanwhile: verify_job_rev deals with it

        def progress(_hashed: int) -> None:
            if self.should_stop():
                raise WorkerStop("Worker stopping")
            if self._on_hold():
                raise DownloadPaused()
            # Hashing 100 GB takes minutes: keep the watchdog's stall clock and
            # the activity panel alive.
            marker = self._progress_marker
            if marker is not None and marker[0] == job.id:
                self._progress_marker = (job.id, marker[1], time.monotonic())
            REGISTRY.touch(self.name)

        actual = self.dropbox.compute_content_hash(partial_path, progress=progress)
        if actual != expected:
            partial_path.unlink(missing_ok=True)
            raise ValueError(
                "Downloaded file does not match Dropbox (content hash differs); "
                "discarded, downloading again"
            )

    def _download_job(self, job: Job) -> None:
        """Download file for job."""
        # Convoy mode: register so the dispatcher can elect a leader and
        # throttle the rest when transcode_q is empty (see should_throttle_download).
        # Wrapped around the entire download body — preflight, partial, and
        # full transfers all consume bandwidth.
        self.dispatcher.register_download_active(self.name, job.id)
        try:
            self._download_job_inner(job)
        finally:
            self.dispatcher.unregister_download_active(self.name)

    def _download_job_inner(self, job: Job) -> None:
        """Actual download body — split out so convoy register/unregister
        can wrap it with a clean try/finally."""
        # Update state
        self.db.update_job_state(job.id, JobState.DOWNLOADING)

        # Setup staging paths
        original_name = Path(job.dropbox_path).name
        job_dir, input_path, _ = get_staging_paths(
            self.config.local_staging_dir,
            job.id,
            original_name,
        )

        # Create job directory
        job_dir.mkdir(parents=True, exist_ok=True)

        # Partial file path during download
        partial_path = input_path.with_suffix(input_path.suffix + '.partial')

        # Idempotency: a previous attempt may have already produced
        # input.mp4 (the transcode then failed and the job was queued for
        # retry). On Windows, partial.rename(input) fails with
        # ERR_FILE_EXISTS in that case, so the same job loops forever
        # downloading and never transcodes. If the existing file matches
        # the expected size, skip download entirely; otherwise wipe it.
        if input_path.exists():
            try:
                actual_size = input_path.stat().st_size
            except OSError:
                actual_size = -1
            expected = int(job.dropbox_size or 0)
            if expected and actual_size == expected:
                logger.info(
                    f"[{self.name}] Reusing previously downloaded "
                    f"{input_path} ({format_bytes(actual_size)})"
                )
                self.db.update_job_state(
                    job.id,
                    JobState.DOWNLOADED,
                    local_input_path=str(input_path),
                )
                return
            logger.warning(
                f"[{self.name}] Stale {input_path} found "
                f"({format_bytes(actual_size)} vs expected {format_bytes(expected)}); "
                f"deleting and re-downloading."
            )
            try:
                input_path.unlink()
            except OSError as e:
                logger.error(f"[{self.name}] Could not remove stale input: {e}")
                raise

        # Resume: keep leftover partial from previous attempt so the
        # range-download picks up where it left off instead of re-pulling
        # 25 GB from zero. Rev-change (file modified on Dropbox) wipes
        # the partial inside the except block below.
        if partial_path.exists():
            partial_size = partial_path.stat().st_size
            expected = int(job.dropbox_size or 0)
            # A complete partial (interrupted while being checked) is kept too:
            # the client returns at once and only the hash check is repeated.
            if partial_size > 0 and (not expected or partial_size <= expected):
                logger.info(
                    f"[{self.name}] Resumable partial found: "
                    f"{format_bytes(partial_size)} of {format_bytes(expected)}"
                    + (f" ({partial_size / expected * 100:.1f}%)" if expected else "")
                )
            else:
                logger.info(
                    f"[{self.name}] Discarding stale partial "
                    f"({format_bytes(partial_size)} vs expected {format_bytes(expected)})"
                )
                try:
                    partial_path.unlink()
                except OSError:
                    pass

        # Preflight HEVC probe: range-download a few MB and run ffprobe on
        # the chunk so we never download a 100 GB file just to discover it's
        # already H.265. Returns True (= early-exit) when the file was
        # detected as HEVC and the job has been marked SKIPPED_HEVC.
        if self._preflight_hevc_check(job, job_dir):
            return

        try:
            # Download with rev check
            self.dropbox.download_file_with_rev_check(
                job.dropbox_path,
                partial_path,
                expected_rev=job.dropbox_rev,
                progress_callback=self._make_progress_callback(job),
                check_interval_mb=self.config.download_rev_check_interval_mb,
            )

            # Final rev check before committing
            if not self.scanner.verify_job_rev(job.id, job.dropbox_path, job.dropbox_rev):
                # Job was reset to STABLE_WAIT
                if partial_path.exists():
                    partial_path.unlink()
                return

            self._verify_download(job, partial_path)

            # Rename to final path. If something raced and re-created
            # input_path between our existence check above and now, fall
            # back to overwriting (Path.replace is atomic on Windows).
            try:
                partial_path.rename(input_path)
            except FileExistsError:
                partial_path.replace(input_path)

            # Update state
            self.db.update_job_state(
                job.id,
                JobState.DOWNLOADED,
                local_input_path=str(input_path),
            )

            logger.info(f"[{self.name}] Download complete: {job.dropbox_path}")

        except DropboxRevChangedError:
            # Rev changed = file was modified on Dropbox. The partial is
            # from a stale version and MUST be wiped.
            if partial_path.exists():
                partial_path.unlink()
            raise
        except Exception:
            if partial_path.exists():
                sz = partial_path.stat().st_size
                logger.info(
                    f"[{self.name}] Keeping partial "
                    f"({format_bytes(sz)}) for resume: {partial_path}"
                )
            else:
                logger.warning(
                    f"[{self.name}] No partial file to keep at {partial_path} "
                    f"(download may have failed before writing any data)"
                )
            raise

    def _preflight_hevc_check(self, job: Job, job_dir: Path) -> bool:
        """
        Detect natively-encoded H.265 files via a partial download + ffprobe
        BEFORE pulling the whole file. Marks the job SKIPPED_HEVC and tears
        down the staging dir on a hit so a 100 GB native-HEVC clip costs ~32
        MB instead of 100 GB.

        Strategy: try the head first (faststart MP4s have moov at start),
        fall back to the tail (camera/Premiere exports often have moov at
        end). Both probes use the chunk size from
        config.preflight_hevc_probe_mb. Returns True when the job was
        short-circuited.

        Inconclusive probes (ffprobe couldn't find the codec in either
        chunk) fall through to the normal full download — better to spend
        the bandwidth than mis-skip an H.264 file.
        """
        from .prober import is_hevc_codec, probe_codec_from_file

        probe_mb = int(getattr(self.config, 'preflight_hevc_probe_mb', 0) or 0)
        if probe_mb <= 0:
            return False

        chunk_bytes = probe_mb * 1024 * 1024
        file_size = int(job.dropbox_size or 0)
        # If the whole file is smaller than two probe chunks the round-trip
        # cost outweighs the bandwidth saved. Just download it normally.
        if file_size and file_size <= chunk_bytes * 2:
            return False

        head_path = job_dir / "preflight-head.tmp"
        tail_path = job_dir / "preflight-tail.tmp"
        detected: str | None = None

        try:
            try:
                self.dropbox.download_partial(
                    job.dropbox_path, head_path, 0, chunk_bytes,
                )
                detected = probe_codec_from_file(head_path, self.config.ffprobe_path)
            except DropboxNotFoundError:
                # Source is gone — don't waste the tail probe + full download
                # on the same 404. process_job terminal-skips the job.
                raise
            except Exception as e:
                logger.debug(f"[{self.name}] preflight head probe error: {e}")

            if not detected and file_size:
                tail_start = max(0, file_size - chunk_bytes)
                try:
                    self.dropbox.download_partial(
                        job.dropbox_path, tail_path, tail_start, chunk_bytes,
                    )
                    detected = probe_codec_from_file(tail_path, self.config.ffprobe_path)
                except DropboxNotFoundError:
                    raise
                except Exception as e:
                    logger.debug(f"[{self.name}] preflight tail probe error: {e}")

            if not detected:
                logger.debug(
                    f"[{self.name}] preflight inconclusive for "
                    f"{job.dropbox_path}; proceeding with full download"
                )
                return False

            if not is_hevc_codec(detected):
                logger.debug(
                    f"[{self.name}] preflight detected {detected} (not HEVC); "
                    f"full download next"
                )
                return False

            saved = max(0, file_size - chunk_bytes * 2)
            logger.info(
                f"[{self.name}] Preflight detected HEVC ({detected}) for "
                f"{job.dropbox_path} — skipping full download "
                f"(~{format_bytes(saved)} saved)"
            )
            self.db.update_job_state(
                job.id,
                JobState.SKIPPED_HEVC,
                input_codec=detected,
            )
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)
            # Tear down the staging dir we created — there's nothing to
            # transcode. Safe-guard the rmtree behind the job_ prefix so a
            # mis-typed path can never wipe something else.
            if job_dir.exists() and job_dir.name.startswith('job_'):
                try:
                    shutil.rmtree(job_dir)
                except Exception as e:
                    logger.warning(
                        f"[{self.name}] failed to clean preflight staging: {e}"
                    )
            return True
        finally:
            for p in (head_path, tail_path):
                try:
                    if p.exists():
                        p.unlink()
                except OSError:
                    pass

    def _make_progress_callback(
        self,
        job: Job,
    ) -> Callable[[int, int], None]:
        """Create progress callback for download."""
        last_log = [0.0]
        last_throttle_log = [0.0]

        def callback(downloaded: int, total: int) -> None:
            if self.should_stop():
                raise WorkerStop("Worker stopping")
            # Watchdog decided this download exceeded its timeout. Raising
            # here lands in the generic failure path: retry increment,
            # RETRY_WAIT, reservation released; the partial is kept on disk
            # so the retry resumes instead of restarting.
            if self._abort_download.is_set():
                raise RuntimeError(
                    "download aborted by watchdog (stage timeout exceeded)"
                )
            # Feed the watchdog's stall clock: any byte advance counts.
            # Convoy-throttle keepalive chunks advance it too, so a download
            # deliberately paused to yield bandwidth is never seen as stalled.
            marker = self._progress_marker
            if marker is None or marker[0] != job.id or downloaded > marker[1]:
                self._progress_marker = (job.id, downloaded, time.monotonic())
            # Night mode, a manual pause or a downloads-only pause. The partial
            # is kept, so it resumes from here.
            if self._on_hold():
                raise DownloadPaused()
            # Fast lane: a priority file is waiting and every slot is busy —
            # this backlog download steps aside (partial kept on disk).
            if self.dispatcher.should_yield_download(self.name):
                raise DownloadYielded()
            # A priority file is downloading: hold this backlog stream (one
            # keepalive chunk per convoy_keepalive_sec so the connection
            # stays open) and give the fast lane the whole link.
            if self.dispatcher.should_throttle_for_priority(self.name):
                now = time.time()
                if now - last_throttle_log[0] > 300:
                    logger.info(
                        f"[{self.name}] Holding backlog download — bandwidth "
                        f"goes to the priority file downloading now"
                    )
                    last_throttle_log[0] = now
                waited = 0.0
                keepalive = self.dispatcher.convoy_keepalive_sec
                while (
                    waited < keepalive
                    and self.dispatcher.should_throttle_for_priority(self.name)
                ):
                    if self.should_stop():
                        raise WorkerStop("Worker stopping")
                    if self._on_hold():
                        raise DownloadPaused()
                    if self.dispatcher.should_yield_download(self.name):
                        raise DownloadYielded()
                    time.sleep(0.5)
                    waited += 0.5

            REGISTRY.update(self.name, bytes_done=downloaded, bytes_total=total)

            now = time.time()
            if now - last_log[0] > 30:  # Log every 30s
                pct = (downloaded / total * 100) if total else 0
                logger.info(
                    f"[{self.name}] Download progress: {pct:.1f}% "
                    f"({format_bytes(downloaded)}/{format_bytes(total)})"
                )
                last_log[0] = now

            # Convoy throttle: when transcode_q is empty AND another
            # downloader has been elected leader, PAUSE here (not just slow
            # down) so the leader gets effectively all the WAN and finishes
            # first. We poll every ~0.5s and resume the instant convoy clears
            # (transcoder fed, leader done, or <2 active downloaders). To keep
            # the open Dropbox HTTP stream from idle-timing-out while paused,
            # we cap the wait at convoy_keepalive_sec and then let exactly one
            # chunk through as a keepalive — still effectively ~0 bandwidth.
            if self.dispatcher.should_throttle_download(self.name):
                if now - last_throttle_log[0] > 60:
                    logger.info(
                        f"[{self.name}] Convoy throttle active — pausing to "
                        f"yield bandwidth to convoy leader (transcoder is "
                        f"starving)"
                    )
                    last_throttle_log[0] = now
                waited = 0.0
                keepalive = self.dispatcher.convoy_keepalive_sec
                while (
                    waited < keepalive
                    and self.dispatcher.should_throttle_download(self.name)
                ):
                    if self.should_stop():
                        raise WorkerStop("Worker stopping")
                    # Only the downloads-only pause: a full pause is still
                    # noticed at the next chunk, as it always was here.
                    if self.dispatcher.is_download_paused():
                        raise DownloadPaused()
                    time.sleep(0.5)
                    waited += 0.5

        return callback

    def _handle_not_found(self, job: Job, error: Exception) -> None:
        """The source path 404'd on Dropbox.

        Files vanish from under queued jobs when the editors move/rename a
        folder (or delete it) after the scan. A 404 is permanent for THIS
        path — retrying re-runs the same doomed lookup, and the FAILED
        auto-revive (v6.7.8) then resurrects the job forever (the HEAVY7
        loop: 22 jobs cycling 404 → RETRY_WAIT → FAILED → revive).

        One direct metadata lookup re-confirms the miss so a transient
        glitch can't terminal-skip a live file; then the job goes to
        SKIPPED_NOT_FOUND (terminal — auto-revive only touches FAILED).
        If the file ever comes back, a move gives it a new rev, so the
        scanner re-queues it as a fresh job (terminal states are excluded
        from the unique active-path index).
        """
        still_missing = False
        try:
            still_missing = self.dropbox.get_metadata(job.dropbox_path) is None
        except Exception as meta_err:
            # Couldn't confirm (auth hiccup, network, rate limit) — keep the
            # normal retry path rather than risk skipping a live file.
            logger.debug(
                f"[{self.name}] not-found confirmation probe failed "
                f"(treating as transient): {meta_err}"
            )

        if not still_missing:
            logger.error(f"[{self.name}] Download failed: {error}")
            self._handle_failure(job, str(error))
            return

        logger.warning(
            f"[{self.name}] Source gone from Dropbox — marking job {job.id} "
            f"SKIPPED_NOT_FOUND (file moved/renamed/deleted after scan; the "
            f"scanner re-queues it if it reappears): {job.dropbox_path}"
        )
        self.db.update_job_state(
            job.id,
            JobState.SKIPPED_NOT_FOUND,
            error_message=str(error)[:500],
        )
        self._cleanup_staging_on_failure(job)

    def _handle_failure(self, job: Job, error: str) -> None:
        """Handle job failure with retry logic."""
        retry_count, should_fail = self.db.increment_retry(
            job.id,
            self.config.watchdog.max_retries,
        )

        if should_fail:
            self.db.update_job_state(
                job.id,
                JobState.FAILED,
                error_message=f"Max retries exceeded: {error}",
            )
            self._cleanup_staging_on_failure(job)
        else:
            # Exponential backoff delay
            delay = min(300, 5 * (2 ** retry_count))
            self.db.update_job_state(
                job.id,
                JobState.RETRY_WAIT,
                error_message=f"Retry {retry_count}: {error}",
            )
            logger.info(f"[{self.name}] Will retry job {job.id} in {delay}s")

    def _cleanup_staging_on_failure(self, job: Job) -> None:
        """Remove staging dir when a download job reaches terminal FAILED state."""
        original_name = Path(job.dropbox_path).name
        job_dir, _, _ = get_staging_paths(
            self.config.local_staging_dir, job.id, original_name,
        )
        if job_dir.exists() and job_dir.name.startswith('job_'):
            try:
                shutil.rmtree(job_dir)
                logger.info(f"[{self.name}] Cleaned staging for FAILED job {job.id}: {job_dir}")
            except Exception as e:
                logger.warning(f"[{self.name}] Could not clean staging for job {job.id}: {e}")


class TranscodeWorker(BaseWorker):
    """Worker that transcodes downloaded videos."""

    stage = "transcode"

    def __init__(
        self,
        worker_id: int | str,
        config: Config,
        db: Database,
        stop_event: threading.Event,
        dispatcher: JobDispatcher,
        encoder: EncoderType | None = None,
        disk_budget: DiskBudget | None = None,
        incident_reporter=None,
    ):
        super().__init__(f"transcoder-{worker_id}", config, db, stop_event, dispatcher)
        self.encoder = encoder
        self.command_builder = FFmpegCommandBuilder(config)
        self._ffmpeg_process: subprocess.Popen | None = None
        self.disk_budget = disk_budget
        self.incident_reporter = incident_reporter
        self._last_ffmpeg_log: Path | None = None
        # The last ffmpeg run failed without printing anything at all.
        self._last_run_silent = False

    def process_job(self, job: Job) -> None:
        """Transcode the file for the given job."""
        logger.info(f"[{self.name}] Transcoding: {job.dropbox_path}")
        REGISTRY.begin(self.name, "transcode", job.id, job.dropbox_path)

        try:
            self._transcode_job(job)
        except TranscodePaused:
            # Night mode (or a manual pause) interrupted this transcode. Put the
            # job back so it's re-transcoded when work resumes — not a failure,
            # so it doesn't burn a retry. The downloaded input stays on disk.
            logger.info(
                f"[{self.name}] Transcode paused — requeuing job {job.id} "
                f"({Path(job.dropbox_path).name}) to finish later"
            )
            self.db.update_job_state(job.id, JobState.DOWNLOADED)
        except Exception as e:
            logger.error(f"[{self.name}] Transcode failed: {e}")
            self._handle_failure(job, str(e))
        finally:
            self._ffmpeg_process = None

    def _transcode_job(self, job: Job) -> None:
        """Transcode video file."""
        if not job.local_input_path:
            raise ValueError("Job has no local input path")

        input_path = Path(job.local_input_path)
        if not input_path.exists():
            raise ValueError(f"Input file not found: {input_path}")

        # Probe input
        self.db.update_job_state(job.id, JobState.PROBING)
        try:
            probe_result = probe_video(input_path, self.config.ffprobe_path)
        except ProbeNotRun as e:
            # Not a verdict on the file (busy machine, Windows closing).
            raise ValueError(f"Could not probe: {e}")
        except ProbeError as e:
            raise ValueError(f"Probe failed: {e}")

        # Skip when source is actually an image codec wrapped in a movie
        # container (PNG / MJPEG / etc — common for After Effects motion
        # graphics templates exported as .mov). They tend to fail with
        # gbr/rgb24 colorspaces the encoders don't understand, and even
        # if they didn't, transcoding 2s of a logo to H.265 makes no sense.
        from .utils import is_image_codec
        if is_image_codec(probe_result.video_info.codec_name):
            logger.info(
                f"[{self.name}] Skipping (image codec wrapped in container): "
                f"{job.dropbox_path} — codec={probe_result.video_info.codec_name}"
            )
            self.db.update_job_state(
                job.id, JobState.SKIPPED_EXCLUDED,
                input_codec=probe_result.video_info.codec_name,
                error_message=f"image codec '{probe_result.video_info.codec_name}' is not real video",
            )
            self._cleanup_staging(job)
            return

        # Our H.265 can't hold transparency: converting would only make a copy
        # that must never take the original's place.
        if (path_is_alpha_mov(job.dropbox_path)
                or pix_fmt_has_alpha(probe_result.video_info.pix_fmt)):
            self._skip_alpha(job)
            self._cleanup_staging(job)
            return

        # R1: Skip if already HEVC
        if probe_result.is_hevc:
            logger.info(f"[{self.name}] Skipping (already HEVC): {job.dropbox_path}")
            self.db.update_job_state(
                job.id,
                JobState.SKIPPED_HEVC,
                input_codec=probe_result.video_info.codec_name,
            )
            # Clean up staging
            self._cleanup_staging(job)
            return

        # Skip when input bitrate is already low (YouTube / streaming-grade
        # H.264). Re-encoding 5 Mbps 1080p to HEVC at our CQ either bloats
        # the file or burns compute for trivial savings — neither helpful.
        # Threshold scales with resolution so 4K and 1080p use the same knob.
        threshold_mbps_per_mp = float(getattr(
            self.config, "low_bitrate_skip_mbps_per_megapixel", 0.0
        ))
        # Fast-lane folders are exempt: every ISO needs its h265/<name> for
        # the auto-edit timeline, even a low-bitrate one. HEVC sources are
        # still skipped above.
        if threshold_mbps_per_mp > 0 and not self.config.is_priority_path(job.dropbox_path):
            vi = probe_result.video_info
            megapixels = (vi.width * vi.height) / 1_000_000.0
            input_mbps = (vi.bitrate_kbps or 0) / 1000.0
            if megapixels > 0 and input_mbps > 0:
                bpmp = input_mbps / megapixels
                if bpmp < threshold_mbps_per_mp:
                    threshold_mbps = threshold_mbps_per_mp * megapixels
                    logger.info(
                        f"[{self.name}] Skipping (low bitrate): "
                        f"{job.dropbox_path} — input {input_mbps:.1f} Mbps "
                        f"at {vi.width}x{vi.height} ({bpmp:.2f} Mbps/MP) "
                        f"is below threshold {threshold_mbps:.1f} Mbps "
                        f"({threshold_mbps_per_mp} Mbps/MP). Re-transcoding "
                        f"would not save space."
                    )
                    self.db.update_job_state(
                        job.id,
                        JobState.SKIPPED_LOW_BITRATE,
                        input_codec=vi.codec_name,
                        input_bitrate_kbps=vi.bitrate_kbps,
                    )
                    self._cleanup_staging(job)
                    return

        # Select encoder
        encoder = self.encoder or select_best_encoder(self.config, verify=False)

        # Per-job override: route to libx265 (CPU) only when QSV/NVENC
        # truly can't produce the required OUTPUT format. The hybrid
        # mode (software decode + hardware encode) handles 4:2:2 INPUT
        # fine — chroma is downsampled to 4:2:0 in software via -vf
        # format=... and then QSV/NVENC encodes the 4:2:0 frames at
        # full hardware speed. So we only force CPU when:
        #   - preserve_chroma_422 is ON AND source is 4:2:2: output
        #     needs Main 4:2:2, no consumer HW path.
        #   - 4:4:4 source: even after downsample the source is exotic;
        #     CPU is the safer/saner fallback.
        #   - 12-bit output: hevc_qsv rejects "main12" profile string
        #     (v6.2.2 incident).
        # Plain 4:2:2 with preserve=OFF used to force CPU here too;
        # that band-aid (v6.2.2) was over-aggressive and starved every
        # ATEM / Sony 4:2:2 source of hardware acceleration. Removed.
        if encoder != EncoderType.CPU:
            vi = probe_result.video_info
            in_chroma = vi.chroma or "420"
            in_depth = vi.bit_depth or 8
            preserve_422 = bool(getattr(self.config, "preserve_chroma_422", False))
            needs_cpu = False
            why = ""
            if preserve_422 and in_chroma == "422":
                needs_cpu = True
                why = (
                    f"preserve_chroma_422 is ON and source is 4:2:2 — "
                    f"{encoder.value} has no Main 4:2:2 profile"
                )
            elif in_chroma == "444":
                needs_cpu = True
                why = (
                    f"source chroma is 4:4:4 — {encoder.value} consumer "
                    f"hardware has no path; falling to libx265"
                )
            elif in_depth > 10:
                needs_cpu = True
                why = (
                    f"source bit_depth={in_depth} requires HEVC Main12 which "
                    f"{encoder.value} doesn't implement"
                )

            if needs_cpu:
                logger.warning(
                    f"[{self.name}] Forcing libx265 (CPU): {why}. "
                    f"This job will run roughly 10x slower than {encoder.value}. "
                    f"File: {job.dropbox_path}"
                )
                encoder = EncoderType.CPU
            elif in_chroma == "422":
                # Will run via hybrid path: software decode (chroma is
                # outside the hw decoder's reach), -vf format=yuv420p[10le]
                # downsample, then QSV/NVENC hardware encode. Roughly 5-8x
                # slower than full-HW for the chosen res but still 5x+
                # faster than libx265.
                logger.info(
                    f"[{self.name}] {encoder.value} hybrid mode: source 4:2:2 "
                    f"→ sw decode + 4:2:0 conversion → hw encode. "
                    f"File: {job.dropbox_path}"
                )

        # Setup output path
        job_dir = input_path.parent
        output_path = job_dir / f"output{input_path.suffix}"

        # Build command
        cmd = self.command_builder.build_transcode_command(
            input_path,
            output_path,
            probe_result.video_info,
            encoder,
        )

        logger.info(f"[{self.name}] {cmd.description}")
        # Promote the full command to INFO so empty-stderr failures are
        # actionable: if the command is malformed in some Windows-specific
        # way the args themselves are the diagnostic.
        logger.info(f"[{self.name}] ffmpeg cmd: {cmd.as_string()}")

        # Update state
        self.db.update_job_state(
            job.id,
            JobState.TRANSCODING,
            input_codec=probe_result.video_info.codec_name,
            input_duration_sec=probe_result.video_info.duration_sec,
            input_bitrate_kbps=probe_result.video_info.bitrate_kbps,
            transcode_start=datetime.now(timezone.utc),
            encoder_used=encoder.value,
        )
        REGISTRY.update(self.name, encoder=encoder.value)

        # Run FFmpeg
        audio_fallback_used = False
        success = self._run_ffmpeg(cmd, job)

        if not success and self._last_run_silent:
            # ffmpeg died before printing a single line: it never got as far as
            # opening the file (Windows shutting down, driver being replaced).
            # Says nothing about this file, so don't burn hours on the CPU
            # encoder or report the video as broken; try again later.
            raise FFmpegNeverStarted(
                "ffmpeg could not start (exited without any output)"
            )

        if not success and probe_result.video_info.has_audio:
            # Try with audio re-encode fallback (only meaningful when the
            # source actually has an audio stream — otherwise the cmd has
            # `-an` and the substitution would be a no-op, just wasting
            # another failed launch).
            logger.warning(f"[{self.name}] Retrying with audio re-encode")
            audio_fallback_used = True
            cmd = self.command_builder.build_audio_fallback_command(
                input_path,
                output_path,
                probe_result.video_info,
                encoder,
            )
            success = self._run_ffmpeg(cmd, job)

        if not success and encoder != EncoderType.CPU:
            # Hardware encoder couldn't handle this file (driver missing,
            # unsupported pixel format, decoder mismatch, etc). Fall back to
            # libx265 so the job actually completes — slower but reliable.
            logger.warning(
                f"[{self.name}] {encoder.value} failed twice; "
                f"falling back to libx265 (CPU)."
            )
            encoder = EncoderType.CPU
            self.db.update_job_state(job.id, JobState.TRANSCODING, encoder_used=encoder.value)
            REGISTRY.update(self.name, encoder=encoder.value)
            cmd = self.command_builder.build_transcode_command(
                input_path,
                output_path,
                probe_result.video_info,
                encoder,
            )
            logger.info(f"[{self.name}] {cmd.description}")
            audio_fallback_used = False
            success = self._run_ffmpeg(cmd, job)
            if not success and probe_result.video_info.has_audio:
                logger.warning(f"[{self.name}] CPU retry with audio re-encode")
                audio_fallback_used = True
                cmd = self.command_builder.build_audio_fallback_command(
                    input_path,
                    output_path,
                    probe_result.video_info,
                    encoder,
                )
                success = self._run_ffmpeg(cmd, job)

        if not success and self._last_run_silent:
            raise FFmpegNeverStarted(
                "ffmpeg could not start (exited without any output)"
            )

        if not success:
            # File an auto-incident before raising so the operator (and any AI
            # tailing the repo) sees the actual ffmpeg stderr without having
            # to copy logs by hand.
            if self.incident_reporter is not None:
                tail = ""
                if self._last_ffmpeg_log:
                    tail = self._tail_ffmpeg_log(self._last_ffmpeg_log, lines=30)
                self.incident_reporter.report(
                    kind="transcode-fail",
                    summary=f"{encoder.value} failed on {Path(job.dropbox_path).name} "
                            f"({probe_result.video_info.codec_name} "
                            f"{probe_result.video_info.width}x{probe_result.video_info.height})",
                    log_tail=tail,
                    context={
                        "job_id": job.id,
                        "dropbox_path": job.dropbox_path,
                        "input_size": f"{(job.dropbox_size or 0)/(1024**3):.2f} GB",
                        "input_codec": probe_result.video_info.codec_name,
                        "input_resolution": f"{probe_result.video_info.width}x{probe_result.video_info.height}",
                        "input_duration_sec": probe_result.video_info.duration_sec,
                        "encoder_attempted": encoder.value,
                        "worker": self.name,
                    },
                )
            raise ValueError("FFmpeg transcode failed")

        # Promote temp to final. Use Path.replace (NOT .rename) so we
        # overwrite any stale output.mp4 left over from a previous attempt
        # whose rename succeeded but later steps (validation/upload) failed.
        # On Windows, rename() raises WinError 183 if the destination
        # exists — replace() is the cross-platform "overwrite atomically"
        # that we actually want here.
        if cmd.temp_output_path.exists():
            cmd.temp_output_path.replace(output_path)

        # Validate output
        source_frames = frame_count(probe_result)
        is_valid, error = validate_output(
            output_path,
            probe_result.video_info.duration_sec,
            self.config.ffprobe_path,
            expected_frames=source_frames,
        )

        duration_truncated = bool(error) and error.startswith("Duration mismatch")
        if not is_valid and duration_truncated and "-hwaccel" in cmd.args:
            # ffmpeg exited 0 but the output stops short of the source: the
            # QSV/NVENC decoder hit a broken spot in the bitstream and bailed
            # quietly. Deterministic — an identical retry truncates at the
            # exact same timestamp. Software decode powers through most of
            # these (error concealment), so re-run once in hybrid mode
            # (sw decode + same HW encoder) before declaring the source
            # corrupt.
            logger.warning(
                f"[{self.name}] Output truncated with hardware decode "
                f"({error}) — retrying once with software decode"
            )
            if output_path.exists():
                output_path.unlink()
            build = (
                self.command_builder.build_audio_fallback_command
                if audio_fallback_used
                else self.command_builder.build_transcode_command
            )
            cmd = build(
                input_path,
                output_path,
                probe_result.video_info,
                encoder,
                force_sw_decode=True,
            )
            logger.info(f"[{self.name}] {cmd.description}")
            logger.info(f"[{self.name}] ffmpeg cmd: {cmd.as_string()}")
            # Refresh updated_at so the watchdog's transcode timeout clock
            # restarts for the (slower) sw-decode pass.
            self.db.update_job_state(job.id, JobState.TRANSCODING)
            if not self._run_ffmpeg(cmd, job):
                raise ValueError("FFmpeg transcode failed")
            if cmd.temp_output_path.exists():
                cmd.temp_output_path.replace(output_path)
            is_valid, error = validate_output(
                output_path,
                probe_result.video_info.duration_sec,
                self.config.ffprobe_path,
                expected_frames=source_frames,
            )
            duration_truncated = bool(error) and error.startswith("Duration mismatch")

        if not is_valid:
            if output_path.exists():
                output_path.unlink()
            if duration_truncated:
                # The input was software-decoded (natively — CPU/hybrid — or
                # via the retry above) and the output STILL stops short: the
                # source bitstream itself ends there. Marker prefix sends
                # this to SKIPPED_CORRUPT in _handle_failure (terminal).
                raise ValueError(f"{TRUNCATED_DESPITE_SW_DECODE} {error}")
            raise ValueError(f"Output validation failed: {error}")

        # Probe output for stats
        try:
            output_probe = probe_video(output_path, self.config.ffprobe_path)
            output_bitrate = output_probe.video_info.bitrate_kbps
            output_duration = output_probe.video_info.duration_sec
        except ProbeError:
            output_bitrate = 0
            output_duration = 0

        # Update job
        self.db.update_job_state(
            job.id,
            JobState.UPLOADING,  # Ready for upload
            local_output_path=str(output_path),
            output_codec="hevc",
            output_duration_sec=output_duration,
            output_bitrate_kbps=output_bitrate,
            transcode_end=datetime.now(timezone.utc),
        )

        logger.info(
            f"[{self.name}] Transcode complete: {job.dropbox_path} "
            f"({format_bytes(input_path.stat().st_size)} -> "
            f"{format_bytes(output_path.stat().st_size)})"
        )

    def _run_ffmpeg(self, cmd: FFmpegCommand, job: Job) -> bool:
        """Run FFmpeg command with progress tracking.

        Subprocess stdout/stderr are redirected DIRECTLY to the per-job log
        file at the OS level (no Popen pipes). The previous PIPE+readline
        approach silently dropped all ffmpeg output on Windows for
        fast-failing invocations — every transcode failure looked empty,
        and we only learned the real error by reproducing the command in a
        terminal. Direct file redirect is dumb but reliable: whatever
        ffmpeg writes to either stream lands in ffmpeg.log.

        Live progress parsing is preserved via a tail thread that reads
        the same file as ffmpeg writes, so the dashboard's REGISTRY
        keeps updating in real time.
        """
        log_dir = self.config.log_dir / f"job_{job.id}"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / "ffmpeg.log"
        self._last_ffmpeg_log = log_file

        try:
            with open(log_file, 'w', encoding='utf-8', errors='replace') as log_f:
                # Pre-pend the actual command line so post-mortem readers can
                # see exactly what was launched.
                log_f.write("# command: " + " ".join(repr(a) for a in cmd.args) + "\n\n")
                log_f.flush()
                self._ffmpeg_process = subprocess.Popen(
                    cmd.args,
                    stdout=log_f,
                    stderr=subprocess.STDOUT,
                    **SUBPROCESS_FLAGS,
                )

            # Spawn a tail thread that reads the log file as it grows and
            # parses ffmpeg's progress lines. Stops when the main loop
            # signals via `tail_stop`.
            tail_stop = threading.Event()
            tail_thread = threading.Thread(
                target=self._tail_progress,
                args=(log_file, cmd.expected_duration_sec or 0.0, tail_stop),
                name=f"{self.name}-progress",
                daemon=True,
            )
            tail_thread.start()

            try:
                # Poll stop_event every second so daemon shutdown is responsive.
                while True:
                    if self.should_stop():
                        self._kill_ffmpeg()
                        raise WorkerStop("Worker stopping")
                    # If the pipeline was paused (night mode yielding the GPU,
                    # or a manual dashboard pause), stop encoding NOW — don't
                    # let the retry logic relaunch ffmpeg and keep the GPU busy.
                    if self.dispatcher.is_paused():
                        self._kill_ffmpeg()
                        raise TranscodePaused()
                    try:
                        return_code = self._ffmpeg_process.wait(timeout=1.0)
                        break
                    except subprocess.TimeoutExpired:
                        continue
            finally:
                tail_stop.set()
                tail_thread.join(timeout=3)

            self._last_run_silent = (
                return_code != 0 and not _ffmpeg_wrote_anything(log_file)
            )
            if return_code != 0:
                # If we're paused, the non-zero code is because the availability
                # gate killed ffmpeg — treat it as a pause, not a real failure.
                if self.dispatcher.is_paused():
                    raise TranscodePaused()
                # Surface the actual ffmpeg stderr so the operator can see
                # why it bailed (codec init error, missing nvcuda.dll, bad
                # input dimension for the HW encoder, etc). Code on its
                # own is opaque — 4294967274 is just unsigned -22.
                tail = self._tail_ffmpeg_log(log_file, lines=20)
                logger.error(
                    f"[{self.name}] FFmpeg failed with code {return_code} "
                    f"(unsigned form of {(return_code - 0x100000000) if return_code > 0x7fffffff else return_code}). "
                    f"Last lines of ffmpeg stderr:\n{tail}"
                )
                return False

            return True

        except (WorkerStop, TranscodePaused):
            raise
        except Exception as e:
            logger.error(f"[{self.name}] FFmpeg error: {e}")
            self._last_run_silent = not _ffmpeg_wrote_anything(log_file)
            self._kill_ffmpeg()
            return False

    def _tail_progress(
        self,
        log_file: Path,
        expected_duration_sec: float,
        stop: threading.Event,
    ) -> None:
        """Read log_file as ffmpeg writes to it; parse progress lines and
        update REGISTRY. Polls every 2 seconds. Cheap on cold cache because
        ffmpeg writes ~1KB/s of progress data."""
        last_pos = 0
        last_logged = time.time()
        while not stop.is_set():
            try:
                with open(log_file, 'r', encoding='utf-8', errors='replace') as f:
                    f.seek(last_pos)
                    chunk = f.read()
                    last_pos = f.tell()
                for line in chunk.splitlines():
                    progress = parse_ffmpeg_progress(line)
                    if not progress or 'time_sec' not in progress:
                        continue
                    REGISTRY.update(
                        self.name,
                        time_sec=progress.get('time_sec', 0.0),
                        duration_sec=expected_duration_sec,
                        fps=progress.get('fps', 0.0),
                        speed=progress.get('speed', 0.0),
                        bitrate_kbps=progress.get('bitrate_kbps', 0.0),
                    )
                    now = time.time()
                    if now - last_logged > 30:
                        pct = (progress['time_sec'] / expected_duration_sec * 100
                               if expected_duration_sec else 0)
                        speed = progress.get('speed', 0)
                        logger.info(
                            f"[{self.name}] Progress: {pct:.1f}% "
                            f"({format_duration(progress['time_sec'])}/"
                            f"{format_duration(expected_duration_sec)}) "
                            f"speed={speed:.2f}x"
                        )
                        last_logged = now
            except OSError:
                pass
            stop.wait(2.0)

    def _tail_ffmpeg_log(self, log_file: Path, lines: int = 15) -> str:
        """Read the last `lines` lines of the per-job ffmpeg log (or as many
        as exist). Returns a printable indented string, or '<empty>' if the
        file is empty / missing."""
        try:
            with open(log_file, 'r', encoding='utf-8', errors='replace') as f:
                content = f.read()
            if not content.strip():
                return "  <empty>"
            tail = content.splitlines()[-lines:]
            return "\n".join("  | " + ln for ln in tail)
        except OSError as e:
            return f"  <could not read {log_file}: {e}>"

    def _kill_ffmpeg(self) -> None:
        """Kill running FFmpeg process."""
        if self._ffmpeg_process:
            try:
                self._ffmpeg_process.terminate()
                try:
                    self._ffmpeg_process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self._ffmpeg_process.kill()
            except Exception as e:
                logger.warning(f"Error killing FFmpeg: {e}")

    def _abort_current(self) -> bool:
        """Watchdog kill hook: terminate the in-flight ffmpeg. The blocked
        _run_ffmpeg wait sees the process exit, the job takes the normal
        failure path (retry increment, RETRY_WAIT/FAILED, disk release)."""
        proc = self._ffmpeg_process
        if proc is None or proc.poll() is not None:
            return False
        self._kill_ffmpeg()
        return True

    def _cleanup_staging(self, job: Job) -> None:
        """Clean up staging directory for job."""
        if job.local_input_path:
            job_dir = Path(job.local_input_path).parent
            if job_dir.exists() and job_dir.name.startswith('job_'):
                try:
                    shutil.rmtree(job_dir)
                except Exception as e:
                    logger.warning(f"Failed to clean staging: {e}")
        if self.disk_budget is not None:
            self.disk_budget.release(job.id)

    def _handle_failure(self, job: Job, error: str) -> None:
        """Handle job failure with retry logic."""
        # Terminal corrupt-source shapes — retrying re-reads the same broken
        # bytes, so send straight to SKIPPED_CORRUPT instead of letting the
        # auto-revive (v6.7.8) churn them every 10 minutes:
        #  - "Probe failed:": ffprobe can't read the local file at all. The
        #    downloader already verified local_size == dropbox_size, so the
        #    bytes on Dropbox are themselves unreadable.
        #  - TRUNCATED_DESPITE_SW_DECODE: ffmpeg exited 0 but the output is
        #    shorter than the source even with software decode — the
        #    bitstream breaks at that timestamp on every attempt.
        terminal_corrupt = error.startswith("Probe failed:") or error.startswith(
            TRUNCATED_DESPITE_SW_DECODE
        )
        if terminal_corrupt:
            logger.warning(
                f"[{self.name}] Marking job {job.id} as SKIPPED_CORRUPT "
                f"(source is unreadable/broken, retrying can't help): {error}"
            )
            if (
                self.incident_reporter is not None
                and error.startswith(TRUNCATED_DESPITE_SW_DECODE)
            ):
                # GPU-hours were burned to discover this — surface it.
                tail = ""
                if self._last_ffmpeg_log:
                    tail = self._tail_ffmpeg_log(self._last_ffmpeg_log, lines=30)
                self.incident_reporter.report(
                    kind="corrupt-skip",
                    summary=f"Output truncated even with software decode — "
                            f"skipping {Path(job.dropbox_path).name} as corrupt",
                    log_tail=tail,
                    context={
                        "job_id": job.id,
                        "dropbox_path": job.dropbox_path,
                        "error": error,
                        "worker": self.name,
                    },
                )
            self.db.update_job_state(
                job.id,
                JobState.SKIPPED_CORRUPT,
                error_message=error,
            )
            if self.disk_budget is not None:
                self.disk_budget.release(job.id)
            try:
                self._cleanup_staging(job)
            except Exception as cleanup_err:
                logger.debug(
                    f"[{self.name}] staging cleanup after SKIPPED_CORRUPT "
                    f"failed (non-fatal): {cleanup_err}"
                )
            return

        retry_count, should_fail = self.db.increment_retry(
            job.id,
            self.config.watchdog.max_retries,
        )

        if should_fail:
            self.db.update_job_state(
                job.id,
                JobState.FAILED,
                error_message=f"Max retries exceeded: {error}",
            )
            try:
                self._cleanup_staging(job)
            except Exception as cleanup_err:
                logger.debug(
                    f"[{self.name}] staging cleanup after FAILED "
                    f"failed (non-fatal): {cleanup_err}"
                )
        else:
            self.db.update_job_state(
                job.id,
                JobState.RETRY_WAIT,
                error_message=f"Retry {retry_count}: {error}",
            )


class AudioTranscoder(BaseWorker):
    """CPU-only WAV → MP3 worker (libmp3lame).

    Lives on its own dispatcher queue so it never competes with QSV/NVENC
    for the GPU encoder. Output goes to the same /<parent>/<output_subdir>/
    layout as video so the per-folder reorganize gate (audio_layout) finds
    it via find_unreorganized_pairs_in_folder.
    """

    stage = "audio_transcode"

    def __init__(
        self,
        worker_id: int,
        config: Config,
        db: Database,
        stop_event: threading.Event,
        dispatcher: JobDispatcher,
        disk_budget: DiskBudget | None = None,
    ):
        super().__init__(f"audio-{worker_id}", config, db, stop_event, dispatcher)
        self._ffmpeg_process: subprocess.Popen | None = None
        self.disk_budget = disk_budget

    def _abort_current(self) -> bool:
        """Watchdog kill hook — same semantics as TranscodeWorker's."""
        proc = self._ffmpeg_process
        if proc is None or proc.poll() is not None:
            return False
        try:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        except Exception as e:
            logger.warning(f"[{self.name}] Error killing FFmpeg: {e}")
        return True

    def process_job(self, job: Job) -> None:
        logger.info(f"[{self.name}] Audio transcoding: {job.dropbox_path}")
        REGISTRY.begin(self.name, "audio_transcode", job.id, job.dropbox_path)
        try:
            self._audio_job(job)
        except Exception as e:
            logger.error(f"[{self.name}] Audio transcode failed: {e}")
            self._handle_failure(job, str(e))
        finally:
            self._ffmpeg_process = None

    def _audio_job(self, job: Job) -> None:
        if not job.local_input_path:
            raise ValueError("Job has no local input path")
        input_path = Path(job.local_input_path)
        if not input_path.exists():
            raise ValueError(f"Input WAV not found: {input_path}")

        job_dir = input_path.parent
        # Output extension is fixed .mp3 regardless of input extension casing.
        output_path = job_dir / "output.mp3"
        temp_output_path = job_dir / "output.tmp.mp3"

        bitrate = self.config.audio.bitrate_kbps
        cmd = [
            self.config.ffmpeg_path or "ffmpeg",
            "-hide_banner", "-y",
            "-i", str(input_path),
            "-c:a", "libmp3lame",
            "-b:a", f"{bitrate}k",
            "-f", "mp3",
            str(temp_output_path),
        ]
        logger.info(f"[{self.name}] libmp3lame {bitrate}k: wav -> mp3 ({input_path.name})")
        logger.info(f"[{self.name}] ffmpeg cmd: " + " ".join(repr(a) for a in cmd))

        self.db.update_job_state(
            job.id,
            JobState.TRANSCODING,
            input_codec="pcm",
            transcode_start=datetime.now(timezone.utc),
        )

        log_dir = self.config.log_dir / f"job_{job.id}"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / "ffmpeg.log"
        with open(log_file, "w", encoding="utf-8", errors="replace") as log_f:
            log_f.write("# command: " + " ".join(repr(a) for a in cmd) + "\n\n")
            log_f.flush()
            self._ffmpeg_process = subprocess.Popen(
                cmd, stdout=log_f, stderr=subprocess.STDOUT, **SUBPROCESS_FLAGS,
            )
            try:
                while True:
                    if self.should_stop():
                        try:
                            self._ffmpeg_process.terminate()
                        except Exception:
                            pass
                        raise WorkerStop("Worker stopping")
                    try:
                        return_code = self._ffmpeg_process.wait(timeout=1.0)
                        break
                    except subprocess.TimeoutExpired:
                        continue
            finally:
                self._ffmpeg_process = None

        if return_code != 0:
            tail = ""
            try:
                tail = log_file.read_text(encoding="utf-8", errors="replace")[-2000:]
            except Exception:
                pass
            raise ValueError(f"ffmpeg returned {return_code}; tail: {tail}")

        # Same Path.replace pattern as the video worker — overwrite any stale
        # output.mp3 left from a previous attempt whose later step failed.
        if temp_output_path.exists():
            temp_output_path.replace(output_path)
        if not output_path.exists() or output_path.stat().st_size == 0:
            raise ValueError("MP3 output missing or empty after ffmpeg")

        self.db.update_job_state(
            job.id,
            JobState.UPLOADING,
            local_output_path=str(output_path),
            output_codec="mp3",
            output_bitrate_kbps=bitrate,
            transcode_end=datetime.now(timezone.utc),
        )
        logger.info(
            f"[{self.name}] Audio transcode complete: {job.dropbox_path} "
            f"({format_bytes(input_path.stat().st_size)} -> "
            f"{format_bytes(output_path.stat().st_size)})"
        )

    def _handle_failure(self, job: Job, error: str) -> None:
        # increment_retry returns (count, should_fail). It was read here as
        # (count, will_retry), so one hiccup failed the job for good and a job
        # that had used up its retries was retried again.
        retry_count, should_fail = self.db.increment_retry(
            job.id, self.config.watchdog.max_retries,
        )
        if not should_fail:
            self.db.update_job_state(
                job.id, JobState.RETRY_WAIT,
                error_message=f"Retry {retry_count}: {error}"[:500],
            )
            logger.info(
                f"[{self.name}] Will retry job {job.id} "
                f"({retry_count}/{self.config.watchdog.max_retries})"
            )
            return
        self.db.update_job_state(
            job.id, JobState.FAILED,
            error_message=f"Max retries exceeded: {error}"[:500],
        )
        logger.error(
            f"[{self.name}] Job {job.id} permanently failed after {retry_count} retries"
        )
        if self.disk_budget is not None:
            self.disk_budget.release(job.id)


class UploadWorker(BaseWorker):
    """Worker that uploads transcoded files to Dropbox."""

    stage = "upload"

    def __init__(
        self,
        worker_id: int,
        config: Config,
        db: Database,
        dropbox: DropboxClient,
        stop_event: threading.Event,
        dispatcher: JobDispatcher,
        disk_budget: DiskBudget | None = None,
    ):
        super().__init__(f"uploader-{worker_id}", config, db, stop_event, dispatcher)
        self.dropbox = dropbox
        self.disk_budget = disk_budget

    def process_job(self, job: Job) -> None:
        """Upload the transcoded file for the given job."""
        logger.info(f"[{self.name}] Uploading: {job.output_path}")
        upload_size = 0
        if job.local_output_path:
            try:
                upload_size = Path(job.local_output_path).stat().st_size
            except OSError:
                upload_size = 0
        REGISTRY.begin(
            self.name, "upload", job.id, job.output_path or job.dropbox_path,
            bytes_total=upload_size,
        )

        try:
            self._upload_job(job)
        except Exception as e:
            logger.error(f"[{self.name}] Upload failed: {e}")
            self._handle_failure(job, str(e))

    def _upload_job(self, job: Job) -> None:
        """Upload transcoded file to Dropbox."""
        if not job.local_output_path:
            raise ValueError("Job has no local output path")

        output_path = Path(job.local_output_path)
        if not output_path.exists():
            raise ValueError(f"Output file not found: {output_path}")

        if not self.config.upload_to_dropbox:
            logger.info(f"[{self.name}] Upload disabled, marking done: {job.output_path}")
            self.db.update_job_state(job.id, JobState.DONE)
            return

        # The editors may have exported a new version while this one was being
        # encoded. An old H.265 with today's date would later pass for the
        # current one and replace it.
        now = self.dropbox.get_metadata(job.dropbox_path)
        now_rev = getattr(now, "rev", None)
        if isinstance(now_rev, str) and now_rev != job.dropbox_rev:
            logger.warning(
                f"[{self.name}] Not uploading job {job.id}: the original changed "
                f"on Dropbox meanwhile; the new version goes back in line"
            )
            self.db.update_job_state(
                job.id, JobState.STABLE_WAIT,
                error_message="original changed during processing",
            )
            self._cleanup_staging(job)
            return

        # Create h265 folder if needed. job.output_path is a Dropbox path
        # (POSIX, forward-slash separated) — never wrap it in Path() on
        # Windows because that produces backslashes and Dropbox rejects the
        # request with malformed_path.
        output_dir = str(PurePosixPath(job.output_path).parent)
        self.dropbox.create_folder(output_dir)

        # Upload to /<parent>/h265/<name>.MP4 — the temporary location
        # before the optional reorganization swap.
        local_size = output_path.stat().st_size
        uploaded = self.dropbox.upload_file(
            output_path,
            job.output_path,
            overwrite=True,
            progress_callback=self._make_progress_callback(job, local_size),
        )

        self._verify_upload(output_path, job.output_path, uploaded)

        logger.info(f"[{self.name}] Upload complete: {job.output_path}")

        # Mark DONE with the upload location BEFORE attempting reorganize, so
        # the per-folder gate sees this job as terminal when it counts pending
        # work. The output_path will be updated again per-job inside the batch
        # reorganize if the swap succeeds.
        self.db.update_job_state(
            job.id,
            JobState.DONE,
            output_path=job.output_path,
            output_size=int(local_size),
        )

        proxy_only = (
            self.config.priority.proxy_only
            and self.config.is_priority_path(job.dropbox_path)
        )
        if proxy_only:
            # Fast lane delivers an editing proxy: the H.265 stays in h265/
            # and the original is left exactly where the editors put it —
            # not moved to h264/, not replaced, not scheduled for deletion.
            logger.info(
                f"[{self.name}] Proxy-only (priority folder): H.265 kept at "
                f"{job.output_path}; original H.264 untouched"
            )
        elif self.config.legacy_reorganize:
            try:
                self._try_reorganize_folder(job)
            except Exception as reorg_err:
                # Never let a reorganize failure tip the upload back into FAILED.
                # The H.265 is safely uploaded; the swap can be retried later.
                logger.error(
                    f"[{self.name}] Folder reorganize failed for job {job.id} "
                    f"({job.dropbox_path}): {reorg_err}. "
                    f"H.265 left at {job.output_path}; originals untouched."
                )

        # Clean up staging if configured
        if self.config.delete_staging_after_upload:
            self._cleanup_staging(job)

    def _verify_upload(self, output_path: Path, remote_path: str, uploaded) -> None:
        """Make sure Dropbox holds exactly the bytes we encoded.

        This file is what replaces the original, so a mismatch removes the bad
        copy (the reorganize pass pairs files by name) and fails the upload.
        """
        remote_hash = getattr(uploaded, "content_hash", None)
        if not isinstance(remote_hash, str) or not remote_hash:
            return

        def progress(_hashed: int) -> None:
            if self.should_stop():
                raise WorkerStop("Worker stopping")
            REGISTRY.touch(self.name)

        if self.dropbox.compute_content_hash(output_path, progress=progress) == remote_hash:
            return
        try:
            self.dropbox.delete_file(remote_path)
        except Exception as e:
            logger.warning(f"[{self.name}] Could not remove bad upload: {e}")
        raise ValueError("Uploaded file does not match the local one (content hash differs)")

    def _try_reorganize_folder(self, just_finished_job: Job) -> None:
        """
        Per-folder reorganize trigger.

        Triggered after every successful upload. Only proceeds when:
          (1) the folder passed the user-activity gate (`is_folder_settled`),
              AND
          (2) every job whose dropbox_path lives directly in this parent is
              in a TERMINAL state (DONE or any SKIPPED_*) — no in-flight or
              FAILED work left.

        When both gates pass, batches the swap for every still-pending pair
        in the folder. After a fully-successful batch, optionally schedules
        deletion of the /h264 backup folder (Dropbox keeps history so this
        is recoverable).

        Does nothing on a no-op (e.g. nothing to reorganize, or folder
        already cleaned up by a parallel uploader). Per-folder concurrency is
        controlled by setting concurrency.upload_workers = 1 — keeping the
        worker count at 1 is the user-chosen alternative to fine-grained
        per-folder locks.
        """
        from .reorganize import (
            AUDIO_LAYOUT,
            VIDEO_LAYOUT,
            cleanup_dot_underscore_files,
            find_unreorganized_pairs_in_folder,
            is_folder_complete,
            is_folder_settled,
            reorganize_pair,
            schedule_h264_delete,
        )

        # Pick the layout that matches the just-finished job — every job in a
        # given parent folder is either all-video or all-audio (audio jobs
        # only land inside "Audio Source Files" folders, which never contain
        # video files). If we ever mix them, this check still picks the right
        # subdir scheme for the file that triggered the call.
        if just_finished_job.kind == "audio":
            layout = AUDIO_LAYOUT
            delete_delay = self.config.legacy_reorganize_delete_wav_after_seconds
        else:
            layout = VIDEO_LAYOUT
            delete_delay = self.config.legacy_reorganize_delete_h264_after_seconds

        parent = str(PurePosixPath(just_finished_job.dropbox_path).parent)

        # Gate 1: is the edit still active? Driven by the Premiere project's
        # real save time (.prproj), falling back to the footage's real date.
        activity = is_folder_settled(
            self.dropbox, parent, self.config.legacy_reorganize_min_age_days,
            dropbox_root=self.config.dropbox_root,
        )
        if not activity.settled:
            days = (f"{activity.days_since_newest:.1f}"
                    if activity.days_since_newest is not None else "?")
            what = (".prproj saved" if getattr(activity, "source", "") == "prproj"
                    else "footage")
            logger.info(
                f"[{self.name}] Reorganize deferred ({parent}): {what} "
                f"{days}d ago (< threshold {activity.threshold_days}d — project "
                f"still active). Will retry after the next upload in this folder."
            )
            return

        # Gate 2: every job in this folder must be terminal
        completion = is_folder_complete(self.db, parent)
        if not completion.complete:
            logger.info(
                f"[{self.name}] Reorganize deferred ({parent}): "
                f"{completion.reason}. "
                f"Will retry after the next upload in this folder."
            )
            return

        # Both gates passed — reorganize all pending pairs in this folder.
        pairs = without_alpha(
            self.dropbox, self.config.ffprobe_path,
            find_unreorganized_pairs_in_folder(self.dropbox, parent, layout),
        )
        if not pairs:
            logger.info(
                f"[{self.name}] Reorganize: nothing to do in {parent} "
                f"(folder already reorganized by an earlier batch)."
            )
            return

        logger.info(
            f"[{self.name}] Reorganize batch starting: {len(pairs)} pair(s) "
            f"in {parent} (layout={layout.backup_subdir}->{layout.output_subdir})"
        )
        succeeded = 0
        for pair in pairs:
            try:
                new_path = reorganize_pair(
                    self.dropbox,
                    pair.parent,
                    pair.name,
                    int(pair.original.size),
                    int(pair.h265.size),
                    layout=layout,
                )
                # Bring the corresponding job's output_path in line with the
                # new canonical location. Best-effort: if no DB row matches
                # (e.g. the file was reorganized retroactively by `hd
                # reorganize-existing` from outside the daemon), continue.
                original_path = (pair.parent.rstrip('/') + '/' + pair.name) if pair.parent else '/' + pair.name
                related = self.db.get_job_by_path(original_path)
                if related is not None:
                    self.db.update_job_state(
                        related.id, JobState.DONE, output_path=new_path,
                    )
                succeeded += 1
            except Exception as e:
                logger.error(
                    f"[{self.name}] reorganize_pair failed for {pair.name} "
                    f"in {parent}: {e}. Continuing with the rest of the batch."
                )

        logger.info(
            f"[{self.name}] Reorganize batch complete: {succeeded}/{len(pairs)} "
            f"swapped in {parent}"
        )

        # Schedule backup-folder deletion only when the WHOLE batch landed.
        # A partial batch would mean some originals were already swapped while
        # others stayed in the parent — deleting the backup then would lose
        # data. The delay knob is layout-specific (h264 vs wav).
        if delete_delay > 0 and succeeded == len(pairs):
            backup_dir = (parent.rstrip('/') + '/' + layout.backup_subdir) if parent else '/' + layout.backup_subdir
            # Pick the successor name resolver matching this layout. The
            # cleanup will skip any backup whose corresponding output is
            # missing from the parent — guards against stray files that
            # weren't part of this batch.
            from .reorganize import _audio_successor_name, _video_successor_name
            resolver = _audio_successor_name if layout is AUDIO_LAYOUT else _video_successor_name
            logger.info(
                f"[{self.name}] Scheduling deletion of {backup_dir} in {delete_delay}s "
                f"(Dropbox version history preserves the backups; "
                f"each replacement is opened and checked first)"
            )
            schedule_h264_delete(
                self.dropbox, backup_dir, delete_delay,
                successor_resolver=resolver,
                successor_check=make_successor_check(
                    self.dropbox, self.config.ffprobe_path,
                ),
            )

        # Sweep `._*` resource forks out of the same parent. Best-effort
        # housekeeping; only runs on a fully-successful batch so we don't
        # touch a folder that's still mid-pipeline.
        if self.config.cleanup_dot_underscore and succeeded == len(pairs):
            try:
                cleaned = cleanup_dot_underscore_files(
                    self.dropbox,
                    parent,
                    self.config.cleanup_dot_underscore_delete_after_seconds,
                    target_folder_names=self.config.dot_underscore_target_folder_names,
                    max_size_bytes=self.config.dot_underscore_max_size_bytes,
                )
                if cleaned > 0:
                    logger.info(
                        f"[{self.name}] Cleanup: quarantined {cleaned} ._ file(s) "
                        f"in {parent} (will delete in "
                        f"{self.config.cleanup_dot_underscore_delete_after_seconds}s)"
                    )
            except Exception as e:
                logger.warning(f"[{self.name}] Cleanup ._ sweep failed: {e}")

    def _make_progress_callback(
        self,
        job: Job,
        total_size: int,
    ) -> Callable[[int, int], None]:
        """Create progress callback for upload."""
        last_log = [0.0]

        def callback(uploaded: int, total: int) -> None:
            if self.should_stop():
                raise WorkerStop("Worker stopping")

            REGISTRY.update(self.name, bytes_done=uploaded, bytes_total=total)

            now = time.time()
            if now - last_log[0] > 30:
                pct = (uploaded / total * 100) if total else 0
                logger.info(
                    f"[{self.name}] Upload progress: {pct:.1f}% "
                    f"({format_bytes(uploaded)}/{format_bytes(total)})"
                )
                last_log[0] = now

        return callback

    def _cleanup_staging(self, job: Job) -> None:
        """Clean up staging directory."""
        if job.local_input_path:
            job_dir = Path(job.local_input_path).parent
            if job_dir.exists() and job_dir.name.startswith('job_'):
                try:
                    shutil.rmtree(job_dir)
                    logger.debug(f"[{self.name}] Cleaned staging: {job_dir}")
                except Exception as e:
                    logger.warning(f"Failed to clean staging: {e}")
        if self.disk_budget is not None:
            self.disk_budget.release(job.id)

    def _handle_failure(self, job: Job, error: str) -> None:
        """Handle upload failure."""
        retry_count, should_fail = self.db.increment_retry(
            job.id,
            self.config.watchdog.max_retries,
        )

        if should_fail:
            self.db.update_job_state(
                job.id,
                JobState.FAILED,
                error_message=f"Upload failed after retries: {error}",
            )
            try:
                self._cleanup_staging(job)
            except Exception as cleanup_err:
                logger.debug(
                    f"[{self.name}] staging cleanup after FAILED "
                    f"failed (non-fatal): {cleanup_err}"
                )
        else:
            # Stay in UPLOADING state for retry
            self.db.update_job_state(
                job.id,
                JobState.UPLOADING,  # Keep state, will be retried
                error_message=f"Upload retry {retry_count}: {error}",
            )
